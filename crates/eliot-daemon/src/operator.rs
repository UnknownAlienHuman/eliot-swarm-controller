//! Local process and directory custody used by the operator CLI.

use crate::platform::data_dir::{DataDir, sync_directory, validate_private_file};
use eliot_core::ErrorCode;
use eliot_core::api::{
    AgentListRequest, AgentListResponse, AgentListRow, ArtifactKind, SWARM_STAND_ARTIFACT_PURPOSE,
};
use eliot_core::{Error, Result};
use eliot_store::{AgentListFilter, Store};
use std::fs;
use std::path::{Path, PathBuf};

pub use crate::daemon::{require_local_store_owner, run_for_update_with_agent_mcp_url};
pub use crate::platform::binary_sha256;
pub use crate::platform::data_dir::{DaemonLock, OperatorLock};
pub use crate::stand_cleanup::{
    LocatedRegistration, PinnedStandRoot, STAND_MARKER, StandBranchOutcome, StandEntry,
    StandExternalCleanupReport, StandMarker, StandRegistration, StandRegistryScan,
    StandWorktreeOutcome, UnusableStandRegistration, add_former_registrations,
    bind_stand_owner_token, check_directory_chain, check_nested_roots, cleanup_stand_chats,
    cleanup_stand_external_git, ensure_registry_is_external, list_stand_registrations,
    locate_stand_registration, parse_stand_ttl_ms, read_stand_registration, registry_name,
    remove_offline_stand_root, remove_stand_registration, settle_former_registration, stand_base,
    stand_key_root, stand_now_ms, stand_registry, verify_stand_marker, verify_stand_owner_binding,
    write_stand_registration,
};
pub use crate::update_backup::{
    ACL_ROLLBACK_UNREADABLE, ADOPT_CONTROL_SCHEMA_VERSION, CONTROL_READER_VERSION,
    LEGACY_WORKTREE_ACL_READER_BYTES, RollbackReaderCheck, RollbackReaders,
    STORE_REPLACEMENT_PROTOCOL, StoreReplacementReplay, check_rollback_readers,
    check_update_store_copy, complete_legacy_update_backup, copy_rollback_store_for_update_check,
    copy_store_for_update_check, discard_update_backup, lock_update_publication,
    restore_update_backup, update_backup_path, verify_update_backup, verify_update_unpublished,
};
use eliot_client::data_dir::{READ_ONLY_STAND_STORE, read_only_stand_exists};
#[cfg(windows)]
use eliot_client::process::birth_time;
use eliot_client::{DaemonInfo, daemon_alive, daemon_info};
pub use eliot_store::MAX_WORKTREE_ACL_JOURNAL_BYTES;
pub const STORE_SCHEMA_VERSION: i64 = Store::SCHEMA_VERSION;
pub const RESTART_CONTINUATION_BRIEF_SCHEMA: i64 = Store::RESTART_CONTINUATION_BRIEF_SCHEMA;

pub fn continue_after_restart(path: &Path) -> Result<bool> {
    Ok(crate::config::load_daemon_config(path)?.on_restart == crate::config::OnRestart::Continue)
}

/// Returns the issuing parent daemon data directory when running inside a
/// managed Agent session with complete inherited credentials.
pub fn inherited_agent_parent_data_dir() -> Option<PathBuf> {
    let has_agent_creds = [
        "ELIOT_AGENT_ID",
        "ELIOT_AGENT_GENERATION",
        "ELIOT_AGENT_TOKEN",
    ]
    .into_iter()
    .all(|name| std::env::var_os(name).is_some_and(|val| !val.is_empty()));
    if !has_agent_creds {
        return None;
    }
    let resolved = if let Some(dir) = std::env::var_os(eliot_client::AGENT_DATA_DIR_ENV)
        .filter(|val| !val.is_empty())
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
    {
        dir
    } else {
        eliot_client::data_dir::resolve_data_dir(None).ok()?
    };
    if let Some(scope) = std::env::var_os(eliot_client::AGENT_DATA_SCOPE_ENV)
        && scope != std::ffi::OsStr::new(&eliot_client::identity_data_scope(&resolved))
    {
        return None;
    }
    if let Some(issuing) = std::env::var_os(eliot_client::AGENT_DATA_DIR_ENV)
        && !eliot_client::identity_data_dirs_equal(&resolved, Path::new(&issuing))
    {
        return None;
    }
    Some(resolved)
}

pub fn stand_removal_parent() -> Result<Option<PathBuf>> {
    if eliot_client::inherited_local_owner_context() {
        return Ok(None);
    }
    if let Some(parent) = inherited_agent_parent_data_dir() {
        return Ok(Some(parent));
    }
    Err(Error::new(
        ErrorCode::NotAllowed,
        "stand removal requires the local Owner or a bound Agent principal",
    ))
}

pub fn verify_stand_registrant(
    registration: &StandRegistration,
    parent: &Path,
    agent: &str,
    generation: i64,
) -> Result<()> {
    let missing = || {
        Error::new(
            ErrorCode::StandOwnerUnknown,
            "stand lacks a matching artifact ownership record",
        )
    };
    let artifact_id = registration.artifact_id.as_deref().ok_or_else(missing)?;
    let issuing = registration
        .parent_data_dir
        .as_deref()
        .ok_or_else(missing)?;
    let identity = registration.root_identity.as_deref().ok_or_else(missing)?;
    let not_owned = || {
        Error::new(
            ErrorCode::StandNotOwned,
            "stand was registered by another principal",
        )
    };
    if !data_dirs_match(issuing, parent) {
        return Err(not_owned());
    }
    let store = Store::open_read_only(&parent.join("eliot.db"))?;
    let path = registration.marker.root.to_str().ok_or_else(missing)?;
    let artifact = store
        .known_artifact_path(path)?
        .filter(|artifact| {
            artifact.id == artifact_id
                && artifact.identity == identity
                && artifact.kind == ArtifactKind::DataDir
                && artifact.purpose == SWARM_STAND_ARTIFACT_PURPOSE
                && artifact.state == "registered"
        })
        .ok_or_else(missing)?;
    if artifact.agent != agent || artifact.generation != generation {
        return Err(not_owned());
    }
    Ok(())
}

/// Checks whether `candidate` matches `expected` data directory identity.
pub fn data_dirs_match(left: &Path, right: &Path) -> bool {
    eliot_client::identity_data_dirs_equal(left, right)
}

fn same_root(target: &Path, candidate: &Path) -> bool {
    let canonical = std::fs::canonicalize(target).unwrap_or_else(|_| target.to_path_buf());
    data_dirs_match(target, candidate)
        || data_dirs_match(&canonical, candidate)
        || std::fs::canonicalize(candidate)
            .is_ok_and(|canon_candidate| data_dirs_match(&canonical, &canon_candidate))
}

/// Returns whether `target` is a daemon root this process could resolve as
/// its own (`--data-dir`-less resolution, `ELIOT_HOME`, the durable selection
/// and the default, from the environment and the account profile alike).
/// The issuing parent comes only from the stand registration
/// ([`refuse_issuing_root`]); live daemons need a full stand binding
/// ([`verify_stand_target`]).
pub fn target_is_protected_from_stand_owner_auth(target: &Path) -> bool {
    crate::platform::data_dir::protected_daemon_roots()
        .iter()
        .any(|dir| same_root(target, dir))
}

/// Refuse a target that is the daemon `stand up` recorded as the stand's
/// issuing parent. The persisted root is used, never inherited environment.
pub fn refuse_issuing_root(
    target: &Path,
    registration: &crate::stand_cleanup::StandRegistration,
) -> Result<()> {
    if registration
        .parent_data_dir
        .as_deref()
        .is_some_and(|parent| same_root(target, parent))
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "a stand operation cannot target the stand's issuing daemon",
        ));
    }
    Ok(())
}

/// Refuse any target that is not a stand bound by `stand up`: a protected
/// daemon root, the recorded issuing daemon, or a root that is not the
/// handle-identified directory `stand up` created with its marker and owner
/// token. A root with a live (or undeterminable) daemon never qualifies
/// without that full binding. Returns the owner token. During an interrupted
/// removal (`removing_pid` recorded, no live daemon, no owner token left)
/// only the root protections apply and no token is returned. A read-only
/// Store copy likewise carries no owner token: it starts no daemon, so there
/// is no credential to bind or return, and only the root protections apply.
pub fn verify_stand_target(
    root: &Path,
    registration: &StandRegistration,
) -> Result<Option<String>> {
    verify_stand_root_protection(root, registration)?;
    let live = match daemon_info(root) {
        Ok(None) => false,
        Ok(Some(info)) => daemon_alive(&info).unwrap_or(true),
        Err(_) => true,
    };
    if !live
        && registration.removing_pid.is_some()
        && std::fs::symlink_metadata(root.join("owner.token"))
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    {
        return Ok(None);
    }
    if !live && read_only_stand_exists(root)? {
        return Ok(None);
    }
    match crate::stand_cleanup::verify_stand_owner_binding(root, registration) {
        Ok(token) => Ok(Some(token)),
        Err(error) if live => Err(Error::new(
            ErrorCode::NotAllowed,
            format!(
                "target runs a live daemon that is not a stand created by this registry: {}",
                error.message
            ),
        )),
        Err(error) => Err(error),
    }
}

/// Prove a registered stand never bound an owner token or published a daemon
/// endpoint. This is teardown evidence only. The caller must also hold the
/// offline daemon lock before removing the stand.
pub fn verify_unpublished_stand(root: &Path, registration: &StandRegistration) -> Result<bool> {
    if registration.owner_token_sha256.is_some()
        || registration.removing_pid.is_some_and(|pid| pid != 0)
    {
        return Ok(false);
    }
    verify_stand_root_protection(root, registration)?;
    if daemon_info(root)?.is_some() {
        return Ok(false);
    }
    crate::stand_cleanup::verify_registered_stand(root, registration)?;
    Ok(true)
}

fn verify_stand_root_protection(root: &Path, registration: &StandRegistration) -> Result<()> {
    if target_is_protected_from_stand_owner_auth(root) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "a stand operation cannot target a daemon root this process resolves as its own",
        ));
    }
    refuse_issuing_root(root, registration)
}

pub fn lock_offline(path: &Path) -> Result<DaemonLock> {
    DataDir::open_existing(path)?.acquire_offline_daemon_lock()
}

pub fn lock_transition(path: &Path) -> Result<OperatorLock> {
    DataDir::open_existing(path)?.acquire_operator_lock(true)
}

/// Hold the Windows fence across removal even after daemon.lock is closed.
pub struct StandRemovalLock {
    path: PathBuf,
    #[cfg(windows)]
    _start_removal: OperatorLock,
}

impl StandRemovalLock {
    pub fn lock_offline(&self) -> Result<DaemonLock> {
        DataDir::open_existing(&self.path)?.acquire_daemon_lock()
    }
}

pub fn lock_stand_removal(path: &Path) -> Result<StandRemovalLock> {
    Ok(StandRemovalLock {
        path: path.to_owned(),
        #[cfg(windows)]
        _start_removal: crate::platform::windows::acquire_start_removal_event(path)?,
    })
}

#[cfg(windows)]
pub use crate::stand_cleanup::resume_empty_stand_removal;

pub fn create_stand_root(path: &Path) -> Result<()> {
    eliot_client::data_dir::refuse_unverified_write(path)?;
    #[cfg(windows)]
    {
        if !crate::platform::windows::create_private_directory(path)? {
            return Err(Error::new(
                ErrorCode::StandExists,
                "stand root must be a fresh directory",
            ));
        }
        Ok(())
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .map_err(|error| {
                Error::new(
                    ErrorCode::PlatformIo,
                    format!("create private stand: {error}"),
                )
            })
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(Error::new(
            ErrorCode::PlatformUnsupported,
            "private stands are unsupported on this platform",
        ))
    }
}

pub fn validate_stand_profiles(source: &[u8]) -> Result<()> {
    let format_error = || {
        Error::new(
            ErrorCode::Invalid,
            "stand profile file must contain a TOML [profiles] table and at most [proxies] and [routing] tables",
        )
    };
    let text = std::str::from_utf8(source).map_err(|_| format_error())?;
    let table = text.parse::<toml::Table>().map_err(|_| format_error())?;
    let only_known = table.iter().all(|(name, value)| {
        matches!(name.as_str(), "profiles" | "proxies" | "routing") && value.is_table()
    });
    if !only_known || !table.contains_key("profiles") {
        return Err(format_error());
    }
    Ok(())
}

pub fn select_stand_profiles(source: &[u8], names: &[String]) -> Result<Vec<u8>> {
    let invalid = || {
        Error::new(
            ErrorCode::Invalid,
            "stand settings must be a UTF-8 TOML file with a [profiles] table",
        )
    };
    let text = std::str::from_utf8(source).map_err(|_| invalid())?;
    let mut settings: toml::Table = text.parse().map_err(|_| invalid())?;
    let Some(toml::Value::Table(mut profiles)) = settings.remove("profiles") else {
        return Err(invalid());
    };
    // Adopted proxy tables carry only endpoints and the client-key environment
    // name, never secret values, so referenced tables travel verbatim.
    let proxies = match settings.remove("proxies") {
        None => toml::Table::new(),
        Some(toml::Value::Table(proxies)) => proxies,
        Some(_) => return Err(invalid()),
    };
    let mut selected = toml::Table::new();
    let mut selected_proxies = toml::Table::new();
    for name in names {
        if selected.contains_key(name) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("duplicate stand profile {name:?}"),
            ));
        }
        let profile = profiles.remove(name).ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                format!("settings profile {name:?} was not found"),
            )
        })?;
        if let Some(proxy) = profile.get("proxy").and_then(toml::Value::as_str)
            && !selected_proxies.contains_key(proxy)
        {
            let entry = proxies.get(proxy).ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    format!("settings proxy {proxy:?} was not found"),
                )
            })?;
            selected_proxies.insert(proxy.to_owned(), entry.clone());
        }
        selected.insert(name.clone(), profile);
    }
    let mut output =
        toml::Table::from_iter([("profiles".to_owned(), toml::Value::Table(selected))]);
    if !selected_proxies.is_empty() {
        output.insert("proxies".to_owned(), toml::Value::Table(selected_proxies));
    }
    toml::to_string(&output)
        .map(String::into_bytes)
        .map_err(|_| invalid())
}

pub fn copy_stand_read_only(source: &Path, stand: &Path) -> Result<()> {
    require_local_store_owner("stand copy")?;
    let target = stand.join(READ_ONLY_STAND_STORE);
    if read_only_stand_exists(stand)? {
        return Err(Error::new(
            ErrorCode::Invalid,
            "read-only stand copy already exists",
        ));
    }
    // An offline copy keeps the external registry of a live stand but mints
    // no owner credential: it starts no daemon, so nothing authenticates to
    // it, and a diagnostic copy must not carry an Owner token.
    DataDir::open_existing(stand)?;
    let id = ulid::Ulid::generate().to_string();
    let copy = crate::update_backup::copy_store_to_private_root(source, stand, &id)?;
    fs::rename(copy, target).map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("install read-only Store copy: {error}"),
        )
    })?;
    sync_directory(stand)
}

fn open_stand_copy(stand: &Path) -> Result<Store> {
    require_local_store_owner("stand read")?;
    let data = DataDir::open_existing(stand)?;
    let path = data.path().join(READ_ONLY_STAND_STORE);
    validate_private_file(&path)?;
    Store::open_read_only(&path)
}

/// Inspect a Store without taking the daemon lock, starting it, or saving windows.
pub fn preview_store_retention(
    root: &Path,
    request: &eliot_core::api::RetentionPreviewRequest,
) -> Result<eliot_core::api::RetentionPreviewResponse> {
    request.validate()?;
    let store = if read_only_stand_exists(root)? {
        open_stand_copy(root)?
    } else {
        crate::daemon::require_local_store_owner("preview")?;
        let data = DataDir::open_existing(root)?;
        crate::platform::data_dir::validate_store_files(data.path())?;
        Store::open_read_only(&data.path().join("eliot.db"))?
    };
    store.preview_retention(request, crate::common::now_ms())
}

pub fn stand_copy_event_high_water(stand: &Path) -> Result<i64> {
    open_stand_copy(stand)?.high_water()
}

pub fn stand_copy_agents(stand: &Path, request: &AgentListRequest) -> Result<AgentListResponse> {
    request.validate()?;
    let filter = AgentListFilter {
        archived: request.archived,
        order: request.order,
        state: request.state,
        states: request.states.clone(),
        project: request.project.clone(),
        project_scope: request.project_scope.clone(),
        harness: request.harness.clone(),
        parent: request.parent.clone(),
        root: request.root.clone(),
        query: request.query.clone(),
    };
    let page = open_stand_copy(stand)?.list_agent_summaries(
        &filter,
        request.after.as_deref(),
        request.limit,
        crate::common::now_ms(),
    )?;
    let result = AgentListResponse {
        state_totals: page.state_totals,
        agents: page
            .summaries
            .into_iter()
            .map(crate::router::display_agent_summary)
            .map(|summary| AgentListRow {
                summary,
                observation: None,
            })
            .collect(),
        next: page.next,
        total: page.total,
        truncated: page.truncated,
    };
    request.validate_response(&result)?;
    Ok(result)
}

pub fn validate_stand_directory(path: &Path) -> Result<()> {
    DataDir::open_existing(path)?;
    Ok(())
}

pub fn write_stand_record(path: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    DataDir::open_existing(path)?;
    crate::platform::data_dir::replace_file_atomically(path, name, bytes, true)
}

pub fn write_stand_config(root: &Path, bytes: &[u8]) -> Result<()> {
    let config = [
        bytes,
        b"\n",
        crate::config::NEW_STORE_RETENTION_CONFIG.as_bytes(),
    ]
    .concat();
    crate::platform::data_dir::replace_private_file(root, "config.toml", &config)
}

pub fn running_binary(info: &DaemonInfo) -> Result<PathBuf> {
    #[cfg(windows)]
    return crate::platform::windows::recorded_process_image(
        info.pid,
        birth_time(info, "windows-creation-filetime:")?,
    )?
    .canonicalize()
    .map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("resolve previous release: {error}"),
        )
    });
    #[cfg(target_os = "linux")]
    {
        let path = std::fs::read_link(format!("/proc/{}/exe", info.pid)).map_err(|error| {
            Error::new(
                ErrorCode::PlatformIo,
                format!("resolve previous release: {error}"),
            )
        })?;
        if !daemon_alive(info)? || !path.is_file() {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                "previous release is unavailable",
            ));
        }
        Ok(path)
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = info;
        Err(Error::new(
            ErrorCode::PlatformUnsupported,
            "cannot identify the previous release",
        ))
    }
}

#[cfg(windows)]
pub fn candidate_birth(pid: u32) -> Result<u64> {
    crate::platform::windows::process_start_time(pid)
}

#[cfg(windows)]
pub fn stop_candidate(pid: u32, birth: u64) -> Result<()> {
    crate::platform::windows::terminate_recorded_process(pid, birth)
}

#[cfg(windows)]
pub fn stop_published_candidate(info: &DaemonInfo) -> Result<()> {
    stop_candidate(info.pid, birth_time(info, "windows-creation-filetime:")?)
}

/// Preserve the directory spelling given to the old process. On Windows a
/// verbatim path can be the same directory while retaining a different native
/// session scope in a legacy adapter.
pub fn replacement_data_dir(path: &Path, info: &DaemonInfo) -> Result<PathBuf> {
    #[cfg(windows)]
    {
        let argv = crate::platform::windows::recorded_process_argv(
            info.pid,
            birth_time(info, "windows-creation-filetime:")?,
        )?;
        let mut args = argv.iter().skip(1);
        while let Some(arg) = args.next() {
            let value = if arg == "--data-dir" {
                args.next().map(String::as_str)
            } else {
                arg.strip_prefix("--data-dir=")
            };
            let Some(reported) = value.map(Path::new).filter(|path| path.is_absolute()) else {
                continue;
            };
            let canonical = |path: &Path| {
                path.canonicalize().map_err(|error| {
                    Error::new(
                        ErrorCode::PlatformIo,
                        format!("resolve daemon data directory: {error}"),
                    )
                })
            };
            if !eliot_client::identity_data_dirs_equal(&canonical(path)?, &canonical(reported)?) {
                return Err(Error::new(
                    ErrorCode::ProcessIdentity,
                    "running daemon names another data directory",
                ));
            }
            return Ok(reported.to_owned());
        }
    }
    #[cfg(not(windows))]
    let _ = info;
    Ok(path.to_owned())
}

/// Private updater staging and deletion within the selected data directory.
pub struct UpdateImagesDirectory(crate::platform::script_file::Directory);

impl UpdateImagesDirectory {
    pub fn path(&self) -> &Path {
        &self.0.path
    }

    pub fn remove_image(&self, path: &Path, expected_digest: Option<&str>) -> Result<bool> {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|_| path.parent() == Some(self.path()))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "update image is outside its owned directory",
                )
            })?;
        self.0.remove_update_image(name, expected_digest)
    }
}

/// The CLI holds the updater transition lock and the opened directory
/// retains its no-follow ancestry through staging and pruning.
pub fn update_images_directory(path: &Path) -> Result<UpdateImagesDirectory> {
    let directory = DataDir::open_existing(path)?.update_images_directory()?;
    Ok(UpdateImagesDirectory(
        crate::platform::script_file::Directory::open(&directory)?,
    ))
}

/// Refuse updater image paths that are not regular files or traverse a
/// platform reparse point.
pub fn validate_update_image(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("inspect staged image: {error}"),
        )
    })?;
    if !metadata.is_file()
        || metadata.file_type().is_symlink()
        || crate::platform::is_reparse_point(&metadata)
    {
        return Err(Error::new(
            ErrorCode::UnsafePrivateFile,
            "staged image must be a regular file without a reparse point",
        ));
    }
    Ok(())
}

#[cfg(windows)]
const DESKTOP_RECORD: &str = "operator-desktop.json";

#[cfg(windows)]
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum DesktopRecord {
    Starting,
    Started(DesktopProcess),
}

#[cfg(windows)]
#[derive(serde::Deserialize, serde::Serialize)]
struct DesktopProcess {
    pid: u32,
    start_time: u64,
    sha256: String,
}

#[cfg(windows)]
fn desktop_record(path: &Path) -> Result<Option<DesktopRecord>> {
    let root = DataDir::open_existing(path)?;
    let file = root.path().join(DESKTOP_RECORD);
    match std::fs::symlink_metadata(&file) {
        Ok(_) => crate::platform::data_dir::validate_private_file(&file)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(Error::new(
                ErrorCode::PlatformIo,
                format!("inspect desktop ownership: {error}"),
            ));
        }
    }
    let bytes = std::fs::read(file).map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("read desktop ownership: {error}"),
        )
    })?;
    let record = serde_json::from_slice(&bytes).map_err(|_| {
        Error::new(
            ErrorCode::ProcessIdentity,
            "desktop ownership record is invalid",
        )
    })?;
    Ok(Some(record))
}

/// Stop only a desktop previously started by this operator for this data root.
#[cfg(windows)]
pub fn stop_desktop(path: &Path) -> Result<()> {
    match desktop_record(path)? {
        Some(DesktopRecord::Starting) => Err(Error::new(
            ErrorCode::ProcessIdentity,
            "previous desktop startup has unresolved process custody",
        )),
        Some(DesktopRecord::Started(process)) => close_desktop(&process),
        None => Ok(()),
    }
}

/// Return the exact companion image digest in the private desktop record.
/// Missing or unresolved startup custody is represented as `None`.
#[cfg(windows)]
pub fn recorded_desktop_sha256(path: &Path) -> Result<Option<String>> {
    match desktop_record(path)? {
        Some(DesktopRecord::Started(record))
            if record.sha256.len() == 64
                && record.sha256.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            Ok(Some(record.sha256))
        }
        Some(DesktopRecord::Started(_)) => Err(Error::new(
            ErrorCode::ProcessIdentity,
            "desktop ownership record has an invalid image digest",
        )),
        Some(DesktopRecord::Starting) | None => Ok(None),
    }
}

#[cfg(windows)]
fn close_desktop(record: &DesktopProcess) -> Result<()> {
    if !eliot_client::platform::windows::recorded_process_alive(record.pid, record.start_time)? {
        return Ok(());
    }
    const CLOSE: &str = r#"
$ErrorActionPreference = 'Stop'
$request = [Console]::In.ReadToEnd() | ConvertFrom-Json
$process = Get-Process -Id ([int]$request.pid) -ErrorAction SilentlyContinue
if ($null -eq $process) { exit 0 }
$null = $process.Handle
if ($process.StartTime.ToFileTimeUtc() -ne [long]$request.start_time) { exit 0 }
if ($process.HasExited) { exit 0 }
if (!$process.CloseMainWindow() -or !$process.WaitForExit(5000)) { exit 1 }
"#;
    powershell(CLOSE, record)?;
    if eliot_client::platform::windows::recorded_process_alive(record.pid, record.start_time)? {
        return Err(Error::new(
            ErrorCode::DesktopBusy,
            format!(
                "desktop PID {} did not close; finish its pending interaction and retry",
                record.pid
            ),
        ));
    }
    Ok(())
}

#[cfg(windows)]
pub fn start_desktop_in_directory(
    path: &Path,
    executable: &Path,
    directory: &Path,
    sha256: String,
) -> Result<u32> {
    if let Some(DesktopRecord::Started(record)) = desktop_record(path)?
        && record.sha256 == sha256
        && eliot_client::platform::windows::recorded_process_alive(record.pid, record.start_time)?
    {
        return Ok(record.pid);
    }
    stop_desktop(path)?;
    // If launch or the later write is interrupted, teardown must retain the
    // directory until the companion's exit can be established.
    write_desktop_record(path, &DesktopRecord::Starting)?;
    let pid = start_detached_in_directory(executable, directory, &[], false, Some(path))?;
    let start_time = crate::platform::windows::process_start_time(pid)?;
    let record = DesktopRecord::Started(DesktopProcess {
        pid,
        start_time,
        sha256,
    });
    if let Err(error) = write_desktop_record(path, &record) {
        if let DesktopRecord::Started(process) = record {
            close_desktop(&process)?;
        }
        std::fs::remove_file(path.join(DESKTOP_RECORD)).map_err(|error| {
            Error::new(
                ErrorCode::PlatformIo,
                format!("clear desktop startup marker: {error}"),
            )
        })?;
        return Err(error);
    }
    Ok(pid)
}

#[cfg(windows)]
fn write_desktop_record(path: &Path, record: &DesktopRecord) -> Result<()> {
    let bytes = serde_json::to_vec(record).map_err(|_| {
        Error::new(
            ErrorCode::ProcessIdentity,
            "desktop ownership record cannot be encoded",
        )
    })?;
    crate::platform::data_dir::replace_file_atomically(path, DESKTOP_RECORD, &bytes, true)
}

#[cfg(windows)]
pub fn start_detached_in_directory(
    executable: &Path,
    directory: &Path,
    args: &[&std::ffi::OsStr],
    hidden: bool,
    home: Option<&Path>,
) -> Result<u32> {
    const WMI_START: &str = r#"
$ErrorActionPreference = 'Stop'
[Console]::InputEncoding = [System.Text.Encoding]::UTF8
$request = [Console]::In.ReadToEnd() | ConvertFrom-Json
$startup = New-CimInstance -ClassName Win32_ProcessStartup -ClientOnly -Property @{
    ShowWindow = [uint16]$request.show_window
    EnvironmentVariables = [string[]]$request.environment
}
$created = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -OperationTimeoutSec 15 -Arguments @{
    CommandLine = [string]$request.command_line
    CurrentDirectory = [string]$request.directory
    ProcessStartupInformation = $startup
}
if ($created.ReturnValue -ne 0) {
    [Console]::Error.WriteLine([string]$created.ReturnValue)
    exit 1
}
[Console]::Out.WriteLine([string]$created.ProcessId)
"#;
    let executable = eliot_core::display_path(executable.to_str().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "release binary path contains invalid Unicode",
        )
    })?);
    let executable = Path::new(&executable);
    let mut argv = vec![executable.as_os_str()];
    argv.extend_from_slice(args);
    let mut line = eliot_client::platform::windows::windows_command_line(&argv)?;
    line.pop();
    let line = String::from_utf16(&line).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "release command contains invalid Unicode",
        )
    })?;
    let mut environment: Vec<_> = std::env::vars_os()
        .filter_map(|(name, value)| {
            let name = name.into_string().ok()?;
            // A managed Agent's Swarm environment belongs to its issuing daemon.
            (!name.to_ascii_uppercase().starts_with("ELIOT_"))
                .then(|| format!("{name}={}", value.to_string_lossy()))
        })
        .collect();
    if let Some(home) = home {
        environment.push(format!("ELIOT_HOME={}", home.display()));
    }
    let request = serde_json::json!({
        "command_line": line,
        "directory": directory,
        "show_window": if hidden { 0 } else { 7 },
        "environment": environment,
    });
    let output = powershell(WMI_START, &request)?;
    if !output.status.success() {
        let code = String::from_utf8_lossy(&output.stderr)
            .trim()
            .parse::<u32>();
        let detail = code.map_or_else(|_| String::new(), |code| format!(" (WMI result {code})"));
        return Err(Error::new(
            ErrorCode::PlatformIo,
            format!("WMI could not start the release process{detail}"),
        ));
    }
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse::<u32>()
        .ok()
        .filter(|pid| *pid != 0)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessIdentity,
                "WMI did not return a process ID",
            )
        })
}

#[cfg(windows)]
#[expect(
    clippy::disallowed_types,
    reason = "This Windows operator helper owns the PowerShell child command."
)]
fn powershell(script: &str, request: &impl serde::Serialize) -> Result<std::process::Output> {
    use std::io::Write;
    use std::os::windows::process::CommandExt;
    use std::process::{Command, Stdio};

    let request = serde_json::to_vec(request).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "operator process request could not be encoded",
        )
    })?;
    let system_root = std::env::var_os("SystemRoot").ok_or_else(|| {
        Error::new(
            ErrorCode::PlatformIo,
            "Windows system directory is unavailable",
        )
    })?;
    let powershell =
        Path::new(&system_root).join(r"System32\WindowsPowerShell\v1.0\powershell.exe");
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement constructs a process owned by this module."
    )]
    let mut helper = Command::new(powershell)
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| Error::new(ErrorCode::PlatformIo, format!("start WMI helper: {error}")))?;
    let sent = helper
        .stdin
        .take()
        .expect("WMI helper has piped stdin")
        .write_all(&request);
    let output = helper.wait_with_output().map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("wait for WMI launch: {error}"),
        )
    })?;
    sent.map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("write WMI launch request: {error}"),
        )
    })?;
    Ok(output)
}

fn update_health_decision_name(restart_id: &str) -> Result<String> {
    let id: ulid::Ulid = restart_id
        .parse()
        .map_err(|_| Error::new(ErrorCode::Invalid, "restart id must be a ULID"))?;
    if id.to_string() != restart_id {
        return Err(Error::new(
            ErrorCode::Invalid,
            "restart id must be a canonical ULID",
        ));
    }
    Ok(format!("update-health-{id}.json"))
}

/// One health decision file per `daemon update`; only the newest few are
/// retained so repeated updates cannot pile evidence on the data root.
const UPDATE_HEALTH_RETAINED: usize = 3;
const UPDATE_HEALTH_PREFIX: &str = "update-health-";
const UPDATE_HEALTH_SUFFIX: &str = ".json";

/// Persist one update decision independently of the replaceable Store.
pub fn record_update_health_decision(
    path: &Path,
    restart_id: &str,
    decision: &serde_json::Value,
) -> Result<()> {
    crate::daemon::require_local_store_owner("record update health decision")?;
    let name = update_health_decision_name(restart_id)?;
    let dir = DataDir::open_existing(path)?;
    let bytes = serde_json::to_vec(decision)
        .map_err(|_| Error::new(ErrorCode::Internal, "encode update health decision"))?;
    if bytes.len() > eliot_client::MAX_RPC_FRAME_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "update health decision exceeds its read limit",
        ));
    }
    crate::platform::data_dir::replace_file_atomically(dir.path(), &name, &bytes, true)?;
    prune_update_health_decisions(&dir);
    Ok(())
}

/// Drop older health decisions beyond the retained newest few. Canonical ULID
/// names sort in creation order. Best effort: the new decision is already
/// recorded, so a stale file that cannot be removed must not fail the update.
fn prune_update_health_decisions(dir: &DataDir) {
    let Ok(entries) = fs::read_dir(dir.path()) else {
        return;
    };
    let mut decisions: Vec<String> = Vec::new();
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Some(rest) = name
            .strip_prefix(UPDATE_HEALTH_PREFIX)
            .and_then(|rest| rest.strip_suffix(UPDATE_HEALTH_SUFFIX))
        else {
            continue;
        };
        if rest
            .parse::<ulid::Ulid>()
            .is_ok_and(|id| id.to_string() == rest)
        {
            decisions.push(name);
        }
    }
    decisions.sort();
    while decisions.len() > UPDATE_HEALTH_RETAINED {
        let oldest = decisions.remove(0);
        let _ = fs::remove_file(dir.path().join(&oldest));
    }
}

pub fn read_update_health_decision(path: &Path, restart_id: &str) -> Result<serde_json::Value> {
    crate::daemon::require_local_store_owner("read update health decision")?;
    let dir = DataDir::open_existing(path)?;
    let name = update_health_decision_name(restart_id)?;
    let bytes = crate::platform::data_dir::read_private_bytes(
        &dir.path().join(name),
        eliot_client::MAX_RPC_FRAME_BYTES,
    )?;
    serde_json::from_slice(&bytes)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid update health decision"))
}
