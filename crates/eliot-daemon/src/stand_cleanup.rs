//! Shared stand registration, expiry, external-repo Git proof, and offline cleanup.

use crate::common::now_ms;
use crate::git_monitor::{GitProbe, canonical_root, reject_links};
use crate::platform::data_dir::{
    DaemonLock, create_stand_root, lock_stand_removal, lock_transition, validate_stand_directory,
    write_stand_record,
};
use crate::platform::script_file::{CleanupPath, Directory, directory_identity};
#[cfg(windows)]
use crate::platform::script_file::{CleanupTree, remove_cleanup_file, remove_guarded_cleanup_file};
use crate::platform::{OwnedChild, is_reparse_point, worktree_guard::WorktreeWriteGuard};
use crate::workspace_git::{RemovalBranch, WorkspaceGit, containment::branch_rev_parse};
use eliot_client::data_dir::{path_comparison_key, read_only_stand_exists};
use eliot_client::{daemon_alive, daemon_info, identity_data_dirs_equal as data_dirs_match};
use eliot_core::ErrorCode;
use eliot_core::api::{CleanupGitBinding, MAX_ARTIFACT_TTL_MS};
use eliot_core::{
    Error, Result, WorkspacePreparation, WorkspaceRemovalOutcome, workspace_path_key,
};
use eliot_store::{StandWorkspaceRecord, Store};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt};
#[expect(
    clippy::disallowed_types,
    reason = "Stand cleanup executes prepared non-force Git worktree removal commands under OwnedChild custody."
)]
use tokio::process::Command;
use tokio::time::{Instant, timeout_at};

pub use crate::platform::script_file::STAND_MARKER;
const MAX_RECORD_BYTES: u64 = 32 * 1024;
const MAX_STAND_ENTRIES: usize = 200_000;
const MAX_STAND_DEPTH: usize = 64;
const STAND_OUTPUT_BYTES: usize = 128 * 1024;
const STAND_GIT_TIME: Duration = Duration::from_secs(60);
const STAND_CUSTODY_CLEANUP_TIME: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandMarker {
    pub format: u32,
    pub root: PathBuf,
    pub token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandWriteGuardJournal {
    pub worktree_path: String,
    pub journal: serde_json::Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandChatCleanupJournal {
    path: PathBuf,
    parent_identity: String,
    stage_identity: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    empty_root_identity: Option<String>,
}

const STAND_CHAT_OWNERSHIP_DIR: &str = "stand-chat-ownership";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StandChatOwnership {
    stand_identity: String,
    path: PathBuf,
    identity: String,
    // A root record is written only when the stand exclusively creates it.
    parent_identity: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    publication: Option<StandChatPublication>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StandChatPublication {
    parent_identity: String,
    stage: String,
}

#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn prepare_stand_chat_directory(
    stand_root: &Path,
    parent: &Directory,
    name: &str,
    chat_parent_identity: Option<&str>,
) -> Result<Option<Directory>> {
    // The daemon owns the stand's Store lease. Serialize its concurrent root
    // admissions and retries through the write-ahead publication record.
    static PUBLICATION: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _publication = PUBLICATION
        .lock()
        .map_err(|_| Error::new(ErrorCode::Internal, "stand chat publication lock poisoned"))?;
    let path = parent.path.join(name);
    let parent_identity = parent.identity()?;
    let stand_identity = directory_identity(stand_root)?;
    let public = parent.open_chat_child(name)?;
    let records = stand_root.join(STAND_CHAT_OWNERSHIP_DIR);
    let record_name = format!(
        "{}.json",
        eliot_core::api::inference::sha256_hex(
            path_comparison_key(&path).as_os_str().as_encoded_bytes()
        )
    );
    let record_path = records.join(&record_name);
    let retained: Option<StandChatOwnership> = match read_record(&record_path) {
        Ok(record) => Some(record),
        Err(RecordFailure::Missing) => None,
        Err(RecordFailure::Unusable(detail)) => {
            return Err(unusable_record(
                "stand chat ownership",
                &record_path,
                &detail,
            ));
        }
    };
    if let Some(record) = retained
        && record.stand_identity == stand_identity
        && path_comparison_key(&record.path) == path_comparison_key(&path)
        && record.parent_identity.as_deref() == chat_parent_identity
        && let Some(publication) = record.publication
        && publication.parent_identity == parent_identity
    {
        if let Some(public) = public {
            let matches =
                public.stand_chat_identity()?.as_deref() == Some(record.identity.as_str());
            if matches {
                // A process killed just after rename may leave the empty
                // Linux stage container. Opening the slot settles that case.
                let _ = parent.chat_stage(&publication.stage, false);
            }
            return Ok(matches.then_some(public));
        }
        if let Some(staged) = parent.chat_stage(&publication.stage, false)? {
            if staged.identity()?.as_deref() != Some(record.identity.as_str()) {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "stand chat publication stage changed",
                ));
            }
            return staged.publish(parent, name);
        }
    } else if public.is_some() {
        return Ok(None);
    }

    let stage_name = format!(".{}.chat-stage", ulid::Ulid::generate());
    let staged = parent.chat_stage(&stage_name, true)?.ok_or_else(|| {
        Error::new(
            ErrorCode::Unavailable,
            "stand chat publication stage unavailable",
        )
    })?;
    let Some(identity) = staged.identity()? else {
        staged.discard(parent)?;
        return Err(Error::new(
            ErrorCode::Unsupported,
            "stand chat filesystem cannot identify directory incarnations",
        ));
    };
    if !records.exists()
        && let Err(error) = create_stand_root(&records)
        && !records.is_dir()
    {
        return Err(error);
    }
    let record = StandChatOwnership {
        stand_identity,
        path,
        identity,
        parent_identity: chat_parent_identity.map(str::to_owned),
        publication: Some(StandChatPublication {
            parent_identity,
            stage: stage_name,
        }),
    };
    let bytes = serde_json::to_vec(&record)
        .map_err(|_| Error::new(ErrorCode::Internal, "encode stand chat ownership"))?;
    write_stand_record(&records, &record_name, &bytes)?;
    crate::platform::data_dir::sync_directory(stand_root)?;
    // Once this may expose the public name, every outcome already has durable
    // ownership and a retry can finish the Store artifact registration.
    staged.publish(parent, name)
}

#[cfg(not(any(windows, target_os = "linux")))]
pub(crate) fn prepare_stand_chat_directory(
    _stand_root: &Path,
    _parent: &Directory,
    _name: &str,
    _chat_parent_identity: Option<&str>,
) -> Result<Option<Directory>> {
    Err(Error::new(
        ErrorCode::UnsupportedPlatform,
        "stand chat publication is unsupported",
    ))
}

/// One stand-created managed worktree, recorded in the external registration
/// by the stand daemon before Git creates it. Cleanup trusts repository,
/// branch and creation OID only when the stand Store agrees with this record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandWorktreeRecord {
    pub repo_common_dir: String,
    pub branch: String,
    pub base_oid: String,
    pub worktree_path: String,
}

impl StandWorktreeRecord {
    fn of(preparation: &WorkspacePreparation) -> Self {
        Self {
            repo_common_dir: workspace_path_key(&preparation.repo_common_dir).into_owned(),
            branch: preparation.requested_branch.clone(),
            base_oid: preparation.base_oid.clone(),
            worktree_path: workspace_path_key(&preparation.worktree_path).into_owned(),
        }
    }

    fn file_name(&self) -> String {
        format!(
            "{}.json",
            eliot_core::api::inference::sha256_hex(self.worktree_path.as_bytes())
        )
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandRegistration {
    pub marker: StandMarker,
    pub removing_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_data_dir: Option<PathBuf>,
    /// SHA-256 of the owner token the stand's own daemon minted at creation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_token_sha256: Option<String>,
    /// Handle identity (volume serial and file index) of the directory
    /// `stand up` created as this stand's root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_identity: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_write_guard: Option<StandWriteGuardJournal>,
    /// Older teardown binaries refuse this registration while a chat may be staged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_chat_cleanup: Option<StandChatCleanupJournal>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub settled_external_worktrees: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub settled_external_branches: Vec<String>,
}

impl StandRegistration {
    pub fn require_chat_cleanup_settled(&self) -> Result<()> {
        if self.pending_chat_cleanup.is_some() {
            return Err(Error::new(
                ErrorCode::Busy,
                "stand has interrupted chat cleanup; finish recovery before removing its records",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandWorktreeOutcome {
    pub worktree_path: String,
    pub repo_path: String,
    pub branch: String,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The refusal text when a record or location check kept this item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandBranchOutcome {
    pub repo_common_dir: String,
    pub branch: String,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The refusal text when a record check kept this item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandExternalCleanupReport {
    pub worktrees: Vec<StandWorktreeOutcome>,
    pub branches: Vec<StandBranchOutcome>,
    pub skipped_foreign_workspaces: usize,
    /// Unusable creation records not already reported on a worktree or branch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unusable_records: Vec<String>,
}

impl StandExternalCleanupReport {
    pub fn has_retained_or_unknown(&self) -> bool {
        self.worktrees.iter().any(|item| item.outcome != "removed")
            || self.branches.iter().any(|item| item.outcome != "removed")
            || !self.unusable_records.is_empty()
    }

    pub fn first_blocker_reason(&self) -> (ErrorCode, &str) {
        if let Some(reason) = self
            .worktrees
            .iter()
            .filter(|item| item.outcome == "unknown")
            .filter_map(|item| item.reason.as_deref())
            .chain(
                self.branches
                    .iter()
                    .filter(|item| item.outcome == "unknown")
                    .filter_map(|item| item.reason.as_deref()),
            )
            .next()
        {
            return (ErrorCode::Unknown, reason);
        }
        for item in &self.worktrees {
            if item.outcome != "removed" {
                let code = stand_cleanup_reason(item.reason.as_deref());
                let detail = item
                    .detail
                    .as_deref()
                    .unwrap_or("stand external worktree could not be safely removed");
                return (code, detail);
            }
        }
        for item in &self.branches {
            if item.outcome != "removed" {
                let code = stand_cleanup_reason(item.reason.as_deref());
                let detail = item
                    .detail
                    .as_deref()
                    .unwrap_or("stand external branch could not be safely removed");
                return (code, detail);
            }
        }
        if let Some(message) = self.unusable_records.first() {
            return (ErrorCode::NotAllowed, message);
        }
        (
            ErrorCode::StandExternalRetained,
            "stand external Git resource retained",
        )
    }
}

fn stand_cleanup_reason(reason: Option<&str>) -> ErrorCode {
    match reason {
        Some("dirty") => ErrorCode::Dirty,
        Some("unmerged") => ErrorCode::Unmerged,
        Some("ahead") => ErrorCode::Ahead,
        Some("content_not_at_tip") => ErrorCode::ContentNotAtTip,
        Some("worktree_attached") => ErrorCode::WorktreeAttached,
        Some("unregistered_worktree") => ErrorCode::UnregisteredWorktree,
        Some("branch_checked_out") => ErrorCode::BranchCheckedOut,
        Some("no_upstream_remote") => ErrorCode::NoUpstreamRemote,
        Some("no_default_branch") => ErrorCode::NoDefaultBranch,
        Some("fetch_failed") => ErrorCode::FetchFailed,
        Some("remote_check_failed") => ErrorCode::RemoteCheckFailed,
        Some("remote_transport_unsupported") => ErrorCode::RemoteTransportUnsupported,
        Some("invalid_remote") => ErrorCode::InvalidRemote,
        Some("merge_check_failed") => ErrorCode::MergeCheckFailed,
        Some("merge_scan_limit") => ErrorCode::MergeScanLimit,
        Some("merge_scan_deadline") => ErrorCode::MergeScanDeadline,
        Some("pending_write_guard") => ErrorCode::PendingWriteGuard,
        Some("source_integrity") => ErrorCode::SourceIntegrity,
        Some("identity_changed") => ErrorCode::IdentityChanged,
        Some("not_allowed") => ErrorCode::NotAllowed,
        Some("unavailable") => ErrorCode::Unavailable,
        Some("busy") => ErrorCode::Busy,
        Some("unsupported") => ErrorCode::Unsupported,
        Some("unknown") => ErrorCode::Unknown,
        _ => ErrorCode::StandExternalRetained,
    }
}

#[derive(Clone, Debug)]
pub struct StandEntry {
    pub registry_file: String,
    pub registration: StandRegistration,
    /// The record's path while it is still at the former AppData location.
    pub former_path: Option<String>,
}

/// A registry file that exists but cannot be used as a stand registration.
#[derive(Clone, Debug, Serialize)]
pub struct UnusableStandRegistration {
    pub registry_path: String,
    pub detail: String,
}

/// Every registry file, either usable or reported with its failure.
#[derive(Clone, Debug, Default)]
pub struct StandRegistryScan {
    pub entries: Vec<StandEntry>,
    pub unusable: Vec<UnusableStandRegistration>,
}

impl StandRegistryScan {
    fn sort(&mut self) {
        self.unusable
            .sort_by(|left, right| left.registry_path.cmp(&right.registry_path));
        self.entries.sort_by(|left, right| {
            left.registration
                .marker
                .created_at
                .cmp(&right.registration.marker.created_at)
                .then_with(|| {
                    left.registration
                        .marker
                        .root
                        .cmp(&right.registration.marker.root)
                })
        });
    }
}

/// One stand's registration and the directory that holds it now.
#[derive(Clone, Debug)]
pub struct LocatedRegistration {
    pub registry: PathBuf,
    pub record: StandRegistration,
    /// The record is still at the former AppData location.
    pub former: bool,
}

/// A stand's registry after any former-location record was handled.
#[derive(Clone, Debug)]
pub struct SettledRegistration {
    pub registry: PathBuf,
    /// What happened at the former location and its path, when reportable.
    pub former: Option<(String, String)>,
}

pub fn parse_stand_ttl_ms(value: &str) -> Result<i64> {
    let ms = crate::automation::parse_positive_duration_ms(value).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "TTL must be a positive duration (e.g. 30m, 24h, 7d)",
        )
    })?;
    if !(1_000..=MAX_ARTIFACT_TTL_MS).contains(&ms) {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!("TTL must be between 1s and 30d ({MAX_ARTIFACT_TTL_MS} ms)"),
        ));
    }
    Ok(ms)
}

/// The per-user stand home from the account profile (Known Folder on Windows,
/// the password database on Unix). The process environment cannot move it. On
/// Windows it stays outside AppData, so a CLI inside an MSIX package and the
/// out-of-package stand daemon see the same files.
#[cfg(windows)]
fn fixed_stand_home() -> Result<PathBuf> {
    eliot_client::platform::windows::account_profile().map(|path| path.join(".eliot-stands"))
}

#[cfg(unix)]
fn fixed_stand_home() -> Result<PathBuf> {
    eliot_client::platform::unix::account_home()
        .map(|path| path.join(".local").join("state").join("eliot-stands"))
}

#[cfg(not(any(windows, unix)))]
fn fixed_stand_home() -> Result<PathBuf> {
    Err(Error::new(
        ErrorCode::PlatformUnsupported,
        "private stands are unsupported on this platform",
    ))
}

/// Designated parent for new stands without `--root`: `SWARM_STANDS_ROOT`,
/// or the fixed stand home. It never selects the registry.
pub fn stand_base(create: bool) -> Result<PathBuf> {
    let base = match std::env::var_os("SWARM_STANDS_ROOT") {
        Some(path) if !path.is_empty() => PathBuf::from(path),
        _ => fixed_stand_home()?,
    };
    checked_stand_dir(base, create)
}

/// The stand registry, always under the fixed stand home and never selected
/// by the environment.
pub fn stand_registry(create: bool) -> Result<PathBuf> {
    let base = checked_stand_dir(fixed_stand_home()?, create)?;
    let registry = base.join(".registry");
    if create
        && !registry.exists()
        && let Err(error) = create_stand_root(&registry)
        && !registry.exists()
    {
        return Err(error);
    }
    if !registry.exists() {
        return Err(Error::new(
            ErrorCode::NotFound,
            "stand registry directory does not exist",
        ));
    }
    check_directory_chain(&registry)?;
    validate_stand_directory(&registry)?;
    Ok(registry)
}

fn checked_stand_dir(base: PathBuf, create: bool) -> Result<PathBuf> {
    let base = std::path::absolute(base).map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("resolve designated stand root: {error}"),
        )
    })?;
    if create {
        eliot_client::data_dir::refuse_unverified_write(&base)?;
    } else {
        eliot_client::data_dir::refuse_package_redirected(&base)?;
    }
    if base.components().any(|part| part == Component::ParentDir) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "stand root must not contain parent-directory traversal",
        ));
    }
    if base.starts_with(std::env::temp_dir()) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "the designated stand root must be outside the temporary directory",
        ));
    }
    if base
        .ancestors()
        .any(|path| path.join("daemon.lock").exists() || path.join(STAND_MARKER).exists())
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "the designated stand root cannot be inside daemon data",
        ));
    }
    if create {
        if let Some(existing) = base
            .ancestors()
            .filter(|path| !path.as_os_str().is_empty())
            .find(|path| fs::symlink_metadata(path).is_ok())
        {
            check_directory_chain(existing)?;
        }
        fs::create_dir_all(&base).map_err(|error| {
            Error::new(
                ErrorCode::PlatformIo,
                format!("create designated stand root: {error}"),
            )
        })?;
    } else if fs::symlink_metadata(&base).is_err() {
        return Err(Error::new(
            ErrorCode::NotFound,
            "designated stand root does not exist",
        ));
    }
    check_directory_chain(&base)?;
    let base = base.canonicalize().map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("resolve designated stand root: {error}"),
        )
    })?;
    if std::env::temp_dir()
        .canonicalize()
        .is_ok_and(|temp| base.starts_with(temp))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "the designated stand root must be outside the temporary directory",
        ));
    }
    Ok(base)
}

pub fn ensure_registry_is_external(root: &Path, registry: &Path) -> Result<()> {
    if registry.starts_with(root) || root.starts_with(registry) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "a stand and its registry must be in separate directories",
        ));
    }
    Ok(())
}

pub fn registry_name(root: &Path) -> String {
    let identity = root.to_string_lossy();
    let identity = if cfg!(windows) {
        identity.to_lowercase()
    } else {
        identity.into_owned()
    };
    format!(
        "{}.json",
        eliot_core::api::inference::sha256_hex(identity.as_bytes())
    )
}

pub fn write_stand_registration(
    registry: &Path,
    name: &str,
    registration: &StandRegistration,
) -> Result<()> {
    let bytes = serde_json::to_vec(registration)
        .map_err(|_| Error::new(ErrorCode::Internal, "encode stand registration"))?;
    if bytes.len() as u64 > MAX_RECORD_BYTES {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "stand registration exceeds its read limit",
        ));
    }
    write_stand_record(registry, name, &bytes)
}

pub fn read_stand_registration(
    registry: &Path,
    name: &str,
    root: &Path,
) -> Result<StandRegistration> {
    let path = registry.join(name);
    let record: StandRegistration = read_record(&path).map_err(|failure| match failure {
        RecordFailure::Missing => Error::new(
            ErrorCode::NotFound,
            format!(
                "directory is not registered by swarm stand up: no registration at {}",
                path.display()
            ),
        ),
        RecordFailure::Unusable(detail) => unusable_record("stand registration", &path, &detail),
    })?;
    if record.marker.format != 2 || registry_name(&record.marker.root) != registry_name(root) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "stand registration does not bind this directory",
        ));
    }
    Ok(record)
}

pub fn list_stand_registrations(registry: &Path) -> Result<StandRegistryScan> {
    let mut scan = StandRegistryScan::default();
    for item in fs::read_dir(registry).map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("list stand registry: {error}"),
        )
    })? {
        let item = match item {
            Ok(item) => item,
            Err(error) => {
                scan.unusable.push(UnusableStandRegistration {
                    registry_path: registry.display().to_string(),
                    detail: format!("stand registry entry cannot be read: {error}"),
                });
                continue;
            }
        };
        let file_name = item.file_name();
        let Some(name) = file_name.to_str() else {
            scan.unusable.push(UnusableStandRegistration {
                registry_path: item.path().display().to_string(),
                detail: "file name is not valid UTF-8".to_owned(),
            });
            continue;
        };
        if !name.ends_with(".json") || name.starts_with('.') {
            continue;
        }
        let path = item.path();
        let detail = match read_record::<StandRegistration>(&path) {
            Ok(reg) if reg.marker.format == 2 && registry_name(&reg.marker.root) == name => {
                scan.entries.push(StandEntry {
                    registry_file: name.to_owned(),
                    registration: reg,
                    former_path: None,
                });
                continue;
            }
            Ok(_) => "binding check failed: marker format or root does not match this file name"
                .to_owned(),
            // Removed while the registry was being listed.
            Err(RecordFailure::Missing) => continue,
            Err(RecordFailure::Unusable(detail)) => detail,
        };
        scan.unusable.push(UnusableStandRegistration {
            registry_path: path.display().to_string(),
            detail,
        });
    }
    scan.sort();
    Ok(scan)
}

/// How output names the former registry when its path cannot be resolved.
const FORMER_REGISTRY_LABEL: &str = r"%LOCALAPPDATA%\EliotStands\.registry";

/// The AppData registry used before the stand home moved out of MSIX
/// redirection. `Ok(None)` on platforms that never had it.
fn former_registry() -> Result<Option<PathBuf>> {
    #[cfg(windows)]
    {
        eliot_client::platform::windows::account_local_app_data()
            .map(|local| Some(local.join("EliotStands").join(".registry")))
    }
    #[cfg(not(windows))]
    {
        Ok(None)
    }
}

/// One wording for a former registry whose location cannot be resolved.
fn former_unavailable(error: &Error) -> String {
    format!("cannot be located: {}", error.message)
}

/// Add the stands an earlier build registered at the former location, each
/// with that path, and report every former file that cannot be used.
pub fn add_former_registrations(scan: &mut StandRegistryScan) {
    let dir = match former_registry() {
        Ok(Some(dir)) => dir,
        Ok(None) => return,
        Err(error) => {
            scan.unusable.push(UnusableStandRegistration {
                registry_path: FORMER_REGISTRY_LABEL.to_owned(),
                detail: format!("former stand registry {}", former_unavailable(&error)),
            });
            return;
        }
    };
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => {
            scan.unusable.push(UnusableStandRegistration {
                registry_path: dir.display().to_string(),
                detail: format!("former stand registry cannot be listed: {error}"),
            });
            return;
        }
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                scan.unusable.push(UnusableStandRegistration {
                    registry_path: dir.display().to_string(),
                    detail: format!("former stand registry entry cannot be read: {error}"),
                });
                continue;
            }
        };
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            scan.unusable.push(UnusableStandRegistration {
                registry_path: entry.path().display().to_string(),
                detail: "former registry location: file name is not valid UTF-8".to_owned(),
            });
            continue;
        };
        if !name.ends_with(".json") || name.starts_with('.') {
            continue;
        }
        let path = entry.path();
        let detail = match read_record::<StandRegistration>(&path) {
            Ok(reg) if reg.marker.format == 2 && registry_name(&reg.marker.root) == name => {
                match scan
                    .entries
                    .iter()
                    .find(|current| current.registry_file == name)
                {
                    None => {
                        scan.entries.push(StandEntry {
                            registry_file: name.to_owned(),
                            registration: reg,
                            former_path: Some(path.display().to_string()),
                        });
                        continue;
                    }
                    // A move interrupted before the former file was removed.
                    Some(current) if current.registration.marker.token == reg.marker.token => {
                        continue;
                    }
                    Some(_) => "this directory now has a different current registration".to_owned(),
                }
            }
            Ok(_) => "binding check failed: marker format or root does not match this file name"
                .to_owned(),
            Err(RecordFailure::Missing) => continue,
            Err(RecordFailure::Unusable(detail)) => detail,
        };
        scan.unusable.push(UnusableStandRegistration {
            registry_path: path.display().to_string(),
            detail: format!("former registry location: {detail}"),
        });
    }
    scan.sort();
}

/// Find one stand's registration: the current registry first, then the former
/// location. Every caller applies the same marker, identity and owner checks.
pub fn locate_stand_registration(root: &Path) -> Result<LocatedRegistration> {
    let name = registry_name(root);
    match stand_registry(false) {
        Ok(registry) => match read_stand_registration(&registry, &name, root) {
            Ok(record) => {
                return Ok(LocatedRegistration {
                    registry,
                    record,
                    former: false,
                });
            }
            Err(error) if error.code == ErrorCode::NotFound => {}
            Err(error) => return Err(error),
        },
        Err(error) if error.code == ErrorCode::NotFound => {}
        Err(error) => return Err(error),
    }
    let current = fixed_stand_home()?.join(".registry").join(&name);
    let Some(former) = former_registry()? else {
        return Err(Error::new(
            ErrorCode::NotFound,
            format!(
                "directory is not registered by swarm stand up: no registration at {}",
                current.display()
            ),
        ));
    };
    if fs::symlink_metadata(former.join(&name))
        .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    {
        return Err(Error::new(
            ErrorCode::NotFound,
            format!(
                "directory is not registered by swarm stand up: no registration at {} or the former location {}",
                current.display(),
                former.join(&name).display()
            ),
        ));
    }
    check_directory_chain(&former)?;
    crate::platform::data_dir::validate_former_registry(&former)?;
    let record = read_stand_registration(&former, &name, root)?;
    Ok(LocatedRegistration {
        registry: former,
        record,
        former: true,
    })
}

/// Move a former-location registration and its worktree records into the
/// current registry. Call it only after the stand's daemon exit is proven and
/// under its offline lock, so the old daemon cannot add a record. Safe to
/// repeat after a crash. A problem at the former location never blocks a
/// stand already in the current registry; it is returned for the output.
pub fn settle_former_registration(
    root: &Path,
    located: &LocatedRegistration,
    record: &StandRegistration,
) -> Result<SettledRegistration> {
    let name = registry_name(root);
    let keep = |former: Option<(String, String)>| {
        Ok(SettledRegistration {
            registry: located.registry.clone(),
            former,
        })
    };
    let former = match former_registry() {
        Ok(Some(former)) => former,
        Ok(None) => return keep(None),
        Err(error) if located.former => return Err(error),
        Err(error) => {
            return keep(Some((
                former_unavailable(&error),
                FORMER_REGISTRY_LABEL.to_owned(),
            )));
        }
    };
    let former_file = former.join(&name);
    let found = read_record::<StandRegistration>(&former_file);
    let same_stand = matches!(
        &found,
        Ok(found) if found.marker.token == record.marker.token
            && registry_name(&found.marker.root) == name
    );
    if !same_stand {
        if located.former {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                format!(
                    "former stand registration at {} changed before it could be moved",
                    former_file.display()
                ),
            ));
        }
        let note = match found {
            Err(RecordFailure::Missing) => None,
            Err(RecordFailure::Unusable(detail)) => {
                Some(format!("unusable, left in place: {detail}"))
            }
            Ok(_) => Some("belongs to a different creation, left in place".to_owned()),
        };
        return keep(note.map(|action| (action, former_file.display().to_string())));
    }
    match move_former_registration(&former, &name, record, located.former) {
        Ok(registry) => Ok(SettledRegistration {
            registry,
            former: Some((
                "migrated to the current registry".to_owned(),
                former_file.display().to_string(),
            )),
        }),
        Err(error) if located.former => Err(error),
        Err(error) => keep(Some((
            format!("could not be retired, left in place: {}", error.message),
            former_file.display().to_string(),
        ))),
    }
}

/// Copy the former worktree records and, when the stand is not yet in the
/// current registry, its registration, then remove the former files. Every
/// record is checked before the first write.
fn move_former_registration(
    former: &Path,
    name: &str,
    record: &StandRegistration,
    write_registration: bool,
) -> Result<PathBuf> {
    let former_records = read_former_worktree_records(&worktree_records_dir(former, name))?;
    let registry = stand_registry(true)?;
    let dir = worktree_records_dir(&registry, name);
    let mut to_write = Vec::new();
    for (file, moved) in &former_records {
        let path = dir.join(file);
        match read_record::<StandWorktreeRecord>(&path) {
            Ok(existing) if existing == *moved => {}
            Ok(_) => {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    format!(
                        "stand worktree record at {} differs from the former record",
                        path.display()
                    ),
                ));
            }
            Err(RecordFailure::Unusable(detail)) => {
                return Err(unusable_record("stand worktree record", &path, &detail));
            }
            Err(RecordFailure::Missing) => to_write.push((file, moved)),
        }
    }
    if !to_write.is_empty() {
        if !dir.exists()
            && let Err(error) = create_stand_root(&dir)
            && !dir.exists()
        {
            return Err(error);
        }
        check_directory_chain(&dir)?;
        validate_stand_directory(&dir)?;
        for (file, moved) in to_write {
            let bytes = serde_json::to_vec(moved)
                .map_err(|_| Error::new(ErrorCode::Internal, "encode stand worktree record"))?;
            write_stand_record(&dir, file, &bytes)?;
        }
    }
    if write_registration {
        write_stand_registration(&registry, name, record)?;
    }
    remove_stand_registration(former, name)?;
    Ok(registry)
}

/// Every former worktree record, or a refusal naming the first unusable one,
/// before anything is moved.
fn read_former_worktree_records(dir: &Path) -> Result<Vec<(String, StandWorktreeRecord)>> {
    let list_failed = |error: std::io::Error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!(
                "list former stand worktree records at {}: {error}",
                dir.display()
            ),
        )
    };
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(list_failed(error)),
    };
    let mut records = Vec::new();
    for entry in entries {
        let entry = entry.map_err(list_failed)?;
        let file_name = entry.file_name();
        let name = file_name.to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        let path = entry.path();
        match read_record::<StandWorktreeRecord>(&path) {
            Ok(record) if record.file_name() == name => records.push((name, record)),
            Ok(_) => {
                return Err(unusable_record(
                    "former stand worktree record",
                    &path,
                    "binding check failed: record does not match this file name",
                ));
            }
            Err(RecordFailure::Missing) => {}
            Err(RecordFailure::Unusable(detail)) => {
                return Err(unusable_record(
                    "former stand worktree record",
                    &path,
                    &detail,
                ));
            }
        }
    }
    Ok(records)
}

/// A refusal before any effect, so a caller on a write path never reports it
/// as an uncertain outcome. Names the exact path, including any verbatim prefix.
fn unusable_record(kind: &str, path: &Path, detail: &str) -> Error {
    Error::new(
        ErrorCode::NotAllowed,
        format!("{kind} at {} is unusable: {detail}", path.display()),
    )
}

/// Why a bounded stand record could not be used.
enum RecordFailure {
    /// The path has no entry.
    Missing,
    /// An entry exists but cannot be used. The detail never quotes file
    /// content, because a record carries the stand's creation token.
    Unusable(String),
}

fn read_record<T: serde::de::DeserializeOwned>(
    path: &Path,
) -> std::result::Result<T, RecordFailure> {
    let metadata = fs::symlink_metadata(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            RecordFailure::Missing
        } else {
            RecordFailure::Unusable(format!("inspect failed: {error}"))
        }
    })?;
    if !metadata.is_file() || is_reparse_point(&metadata) || metadata.file_type().is_symlink() {
        return Err(RecordFailure::Unusable("not a plain file".to_owned()));
    }
    if metadata.len() > MAX_RECORD_BYTES {
        return Err(RecordFailure::Unusable(format!(
            "{} bytes exceeds the {MAX_RECORD_BYTES}-byte limit",
            metadata.len()
        )));
    }
    let file = File::open(path)
        .map_err(|error| RecordFailure::Unusable(format!("open failed: {error}")))?;
    let mut bytes = Vec::new();
    file.take(MAX_RECORD_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| RecordFailure::Unusable(format!("read failed: {error}")))?;
    if bytes.len() as u64 > MAX_RECORD_BYTES {
        return Err(RecordFailure::Unusable(format!(
            "content exceeds the {MAX_RECORD_BYTES}-byte limit"
        )));
    }
    serde_json::from_slice(&bytes).map_err(|error| {
        RecordFailure::Unusable(format!(
            "parse failed ({:?}) at line {}, column {}",
            error.classify(),
            error.line(),
            error.column()
        ))
    })
}

pub fn check_directory_chain(path: &Path) -> Result<()> {
    if path.components().any(|part| part == Component::ParentDir) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "stand path must not contain a parent-directory component",
        ));
    }
    for ancestor in path
        .ancestors()
        .filter(|ancestor| !ancestor.as_os_str().is_empty())
    {
        let metadata = fs::symlink_metadata(ancestor).map_err(|error| {
            Error::new(
                if error.kind() == std::io::ErrorKind::NotFound {
                    ErrorCode::NotFound
                } else {
                    ErrorCode::PlatformIo
                },
                format!("inspect stand directory: {error}"),
            )
        })?;
        if !metadata.is_dir() || is_reparse_point(&metadata) || metadata.file_type().is_symlink() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "stand path must name a directory without symbolic links or reparse points",
            ));
        }
    }
    Ok(())
}

pub fn verify_stand_marker(root: &Path, registration: &StandRegistration) -> Result<()> {
    let path = root.join(STAND_MARKER);
    match read_record::<StandMarker>(&path) {
        Ok(marker)
            if marker.format == registration.marker.format
                && marker.root == registration.marker.root
                && marker.token == registration.marker.token =>
        {
            return Ok(());
        }
        Err(RecordFailure::Unusable(detail)) => {
            return Err(unusable_record("stand marker", &path, &detail));
        }
        Err(RecordFailure::Missing)
            if registration.removing_pid.is_some()
                && fs::read_dir(root).is_ok_and(|mut entries| entries.next().is_none()) =>
        {
            return Ok(());
        }
        _ => {}
    }
    Err(Error::new(
        ErrorCode::IdentityChanged,
        "stand ownership marker does not match the external registration",
    ))
}

fn owner_token_digest(token: &str) -> String {
    eliot_core::api::inference::sha256_hex(token.as_bytes())
}

/// The registry spelling of a stand root: the canonical parent joined with the
/// root's own name. The root component itself is never resolved, so a link
/// planted at the root cannot redirect the lookup.
pub fn stand_key_root(path: &Path) -> Result<PathBuf> {
    let path = std::path::absolute(path).map_err(|error| {
        Error::new(
            ErrorCode::Unavailable,
            format!("resolve stand root: {error}"),
        )
    })?;
    let name = path
        .file_name()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "stand path has no directory name"))?;
    let parent = path
        .parent()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "stand path has no parent directory"))?
        .canonicalize()
        .map_err(|error| {
            Error::new(
                ErrorCode::Unavailable,
                format!("resolve stand parent: {error}"),
            )
        })?;
    Ok(parent.join(name))
}

/// A stand root opened by handle. Every ancestor stays held without delete
/// sharing, so no component can be renamed or swapped for a junction while
/// held, no component may be a reparse point, and files are read relative to
/// the held root. `stand up` holds one from creation through the owner bind.
pub struct PinnedStandRoot {
    root: PathBuf,
    dir: Directory,
    identity: String,
    #[cfg(windows)]
    marker_identity: Option<eliot_plugin::FileIdentity>,
}

impl PinnedStandRoot {
    pub fn open(root: &Path) -> Result<Self> {
        let dir = Directory::open(root).map_err(|_| {
            Error::new(
                ErrorCode::NotAllowed,
                "stand root must be a plain directory chain without links or reparse points",
            )
        })?;
        let identity = dir.identity()?;
        Ok(Self {
            root: root.to_owned(),
            dir,
            identity,
            #[cfg(windows)]
            marker_identity: None,
        })
    }

    /// Handle identity (volume serial and file index) of the held root.
    pub fn identity(&self) -> &str {
        &self.identity
    }

    /// Dispose of an exclusively created stand before it is ever started.
    pub fn discard_unstarted(self) -> std::io::Result<()> {
        #[cfg(windows)]
        return self.remove_tree(None, None).map_err(std::io::Error::other);
        #[cfg(not(windows))]
        {
            let parent = self.root.parent().ok_or(std::io::ErrorKind::InvalidInput)?;
            let parent = Directory::open(parent).map_err(std::io::Error::other)?;
            let Self { root, dir, .. } = self;
            drop(dir);
            crate::router::remove_dir_all(&parent, &root)
        }
    }

    #[cfg(windows)]
    fn remove_tree(self, scratch_git: Option<&str>, offline: Option<DaemonLock>) -> Result<()> {
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        CleanupTree::open_stand(
            self.dir,
            self.marker_identity,
            scratch_git,
            offline,
            deadline,
        )?
        .remove(|| false)
        .map(|_| ())
    }

    /// Open `name` relative to the held root; `None` when it does not exist.
    fn file(&self, name: &str) -> Result<Option<File>> {
        if fs::symlink_metadata(self.root.join(name))
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        {
            return Ok(None);
        }
        self.dir.file(name).map(Some).map_err(|_| {
            Error::new(
                ErrorCode::NotAllowed,
                "stand file must be a plain single-link file inside the held root",
            )
        })
    }
}

fn registered_stand_root(root: &Path, registration: &StandRegistration) -> Result<PinnedStandRoot> {
    let pinned = PinnedStandRoot::open(root)?;
    let expected = registration.root_identity.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::NotAllowed,
            "stand registration carries no creation identity from stand up",
        )
    })?;
    if pinned.identity != expected {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "stand root is not the directory stand up created",
        ));
    }
    Ok(pinned)
}

/// Prove the held directory and marker are the ones `stand up` registered.
fn pinned_stand_root(root: &Path, registration: &StandRegistration) -> Result<PinnedStandRoot> {
    let pinned = registered_stand_root(root, registration)?;
    let marker_changed = || {
        Error::new(
            ErrorCode::IdentityChanged,
            "stand ownership marker does not match the external registration",
        )
    };
    let mut file = pinned.file(STAND_MARKER)?.ok_or_else(marker_changed)?;
    let bytes = crate::platform::script_file::read(&mut file)?;
    let marker = serde_json::from_slice::<StandMarker>(&bytes).map_err(|_| marker_changed())?;
    if marker.format != registration.marker.format
        || marker.root != registration.marker.root
        || marker.token != registration.marker.token
    {
        return Err(marker_changed());
    }
    #[cfg(windows)]
    let pinned = PinnedStandRoot {
        marker_identity: Some(eliot_plugin::file_identity(&file).map_err(|_| marker_changed())?),
        ..pinned
    };
    Ok(pinned)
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
pub fn refuse_issuing_root(target: &Path, registration: &StandRegistration) -> Result<()> {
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
    match verify_stand_owner_binding(root, registration) {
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
    verify_registered_stand(root, registration)?;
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

pub(crate) fn verify_registered_stand(root: &Path, registration: &StandRegistration) -> Result<()> {
    pinned_stand_root(root, registration).map(drop)
}

/// Finish the last disposition of an interrupted removal. The caller holds
/// the startup and operator guards and has verified the stand target.
#[cfg(windows)]
pub fn resume_empty_stand_removal(root: &Path, registration: &StandRegistration) -> Result<bool> {
    if registration.removing_pid.is_none()
        || !fs::symlink_metadata(root.join(STAND_MARKER))
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    {
        return Ok(false);
    }
    let pinned = registered_stand_root(root, registration)?;
    if pinned
        .dir
        .entries()
        .map_err(registry_remove_io)?
        .next()
        .is_some()
    {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "markerless stand is not empty",
        ));
    }
    pinned.dir.remove_empty()?;
    Ok(true)
}

impl PinnedStandRoot {
    /// The owner token read from the held root, if minted.
    fn owner_token(&self) -> Result<Option<String>> {
        self.file("owner.token")?
            .map(|mut file| {
                let bytes = crate::platform::script_file::read(&mut file)?;
                String::from_utf8(bytes)
                    .map(|token| token.trim().to_owned())
                    .map_err(|_| {
                        Error::new(ErrorCode::NotAllowed, "stand owner token is not UTF-8")
                    })
            })
            .transpose()
    }
}

/// Bind the registration to the owner token the stand's own daemon minted at
/// creation. Only `stand up` calls this while starting the daemon it just
/// created; `Ok(false)` means the daemon has not minted the token yet. The
/// protection check runs first, and the token is read from the same held
/// root whose identity and marker were verified.
pub fn bind_stand_owner_token(root: &Path) -> Result<bool> {
    if target_is_protected_from_stand_owner_auth(root) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "a stand operation cannot target a daemon root this process resolves as its own",
        ));
    }
    let root = stand_key_root(root)?;
    let registry = stand_registry(false)?;
    let name = registry_name(&root);
    let mut registration = read_stand_registration(&registry, &name, &root)?;
    refuse_issuing_root(&root, &registration)?;
    let pinned = pinned_stand_root(&root, &registration)?;
    // A token still being written (or unreadable) is "not minted yet": retry,
    // never bind anything but a complete token from the held root.
    let Ok(Some(token)) = pinned.owner_token() else {
        return Ok(false);
    };
    let digest = owner_token_digest(&token);
    let bound = match registration.owner_token_sha256.as_deref() {
        Some(bound) if bound == digest => true,
        Some(_) => {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "stand owner token differs from its creation binding",
            ));
        }
        None => {
            registration.owner_token_sha256 = Some(digest);
            write_stand_registration(&registry, &name, &registration)?;
            true
        }
    };
    drop(pinned);
    Ok(bound)
}

/// Require the held root to be the directory `stand up` created, its marker
/// to match, and its owner token to be the one its daemon minted at stand
/// creation, so a copied or forged marker cannot qualify without the target's
/// own secret. Returns that token.
pub fn verify_stand_owner_binding(root: &Path, registration: &StandRegistration) -> Result<String> {
    let bound = registration.owner_token_sha256.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::NotAllowed,
            "stand registration carries no owner binding from stand up",
        )
    })?;
    let pinned = pinned_stand_root(root, registration)?;
    let token = pinned
        .owner_token()?
        .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "stand has no owner token"))?;
    if owner_token_digest(&token) != bound {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "stand owner token does not match its creation binding",
        ));
    }
    Ok(token)
}

fn worktree_records_dir(registry: &Path, registry_file: &str) -> PathBuf {
    registry.join(format!(
        "{}.worktrees",
        registry_file.trim_end_matches(".json")
    ))
}

/// Record a stand-created worktree in the external registration before Git
/// creates it. A non-stand daemon records nothing; a stand whose registration
/// cannot be verified refuses the creation.
pub(crate) fn record_stand_worktree(
    data_root: &Path,
    preparation: &WorkspacePreparation,
) -> Result<()> {
    match fs::symlink_metadata(data_root.join(STAND_MARKER)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(Error::new(
                ErrorCode::PlatformIo,
                format!("inspect stand marker: {error}"),
            ));
        }
        Ok(_) => {}
    }
    let root = stand_key_root(data_root)?;
    let name = registry_name(&root);
    // A stand an earlier build registered keeps its records beside that
    // registration until `stand down` moves them together.
    let located = locate_stand_registration(&root)?;
    let registration = located.record;
    verify_stand_marker(&root, &registration)?;
    let dir = worktree_records_dir(&located.registry, &name);
    if !dir.exists()
        && let Err(error) = create_stand_root(&dir)
        && !dir.exists()
    {
        return Err(error);
    }
    check_directory_chain(&dir)?;
    validate_stand_directory(&dir)?;
    let record = StandWorktreeRecord::of(preparation);
    let file = record.file_name();
    let path = dir.join(&file);
    match read_record::<StandWorktreeRecord>(&path) {
        Ok(existing) if existing == record => return Ok(()),
        Ok(_) => {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "stand worktree record differs from this creation",
            ));
        }
        Err(RecordFailure::Unusable(detail)) => {
            return Err(unusable_record("stand worktree record", &path, &detail));
        }
        Err(RecordFailure::Missing) => {}
    }
    let bytes = serde_json::to_vec(&record)
        .map_err(|_| Error::new(ErrorCode::Internal, "encode stand worktree record"))?;
    write_stand_record(&dir, &file, &bytes)
}

/// Require this Store worktree's own external creation record. A missing or
/// different record is `unregistered_worktree`; one that exists but cannot be
/// used is refused with its path and failed step.
fn check_worktree_record(
    registry: &Path,
    registry_file: &str,
    preparation: &WorkspacePreparation,
) -> Result<()> {
    let expected = StandWorktreeRecord::of(preparation);
    let path = worktree_records_dir(registry, registry_file).join(expected.file_name());
    match read_record::<StandWorktreeRecord>(&path) {
        Ok(existing) if existing == expected => Ok(()),
        Ok(_) | Err(RecordFailure::Missing) => Err(unregistered_worktree()),
        Err(RecordFailure::Unusable(detail)) => {
            Err(unusable_record("stand worktree record", &path, &detail))
        }
    }
}

/// Every creation record that exists but cannot be used, including one no
/// Store worktree refers to, because teardown would otherwise delete it
/// unseen. Interrupted-write temporaries (dot-prefixed) are not records.
fn unusable_worktree_records(registry: &Path, registry_file: &str) -> Result<Vec<String>> {
    let dir = worktree_records_dir(registry, registry_file);
    let list_failed = |error: std::io::Error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("list stand worktree records at {}: {error}", dir.display()),
        )
    };
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(list_failed(error)),
    };
    let mut unusable = Vec::new();
    for entry in entries {
        let entry = entry.map_err(list_failed)?;
        let file_name = entry.file_name();
        let name = file_name.to_string_lossy();
        if name.starts_with('.') {
            continue;
        }
        let path = entry.path();
        let detail = match read_record::<StandWorktreeRecord>(&path) {
            Ok(record) if record.file_name() == name => continue,
            Ok(_) => "binding check failed: record does not match this file name".to_owned(),
            // Removed while the sidecar was being listed.
            Err(RecordFailure::Missing) => continue,
            Err(RecordFailure::Unusable(detail)) => detail,
        };
        unusable.push(*unusable_record("stand worktree record", &path, &detail).message);
    }
    unusable.sort();
    Ok(unusable)
}

/// Remove the external registration and its worktree records after the
/// stand root is gone.
#[cfg(windows)]
pub fn remove_stand_registration(registry: &Path, registry_file: &str) -> Result<()> {
    let registry = Directory::open(registry)?;
    let records = worktree_records_dir(&registry.path, registry_file);
    match fs::symlink_metadata(&records) {
        Ok(_) => {
            let directory = Directory::open(&records)?;
            for entry in directory.entries().map_err(registry_remove_io)? {
                let name = entry.map_err(registry_remove_io)?.file_name();
                if let Some(file) = directory.open_cleanup_file(&name)? {
                    remove_cleanup_file(file)?;
                }
            }
            directory.remove_empty()?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(registry_remove_io(error)),
    }
    if let Some(file) = registry.open_cleanup_file(registry_file.as_ref())? {
        remove_cleanup_file(file)?;
    }
    Ok(())
}

fn registry_remove_io(error: std::io::Error) -> Error {
    Error::new(
        ErrorCode::PlatformIo,
        format!("remove stand registration: {error}"),
    )
}

#[cfg(not(windows))]
pub fn remove_stand_registration(registry: &Path, registry_file: &str) -> Result<()> {
    let dir = worktree_records_dir(registry, registry_file);
    if let Ok(entries) = fs::read_dir(&dir) {
        for entry in entries {
            let path = entry.map_err(registry_remove_io)?.path();
            if !fs::symlink_metadata(&path)
                .map_err(registry_remove_io)?
                .is_file()
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "stand worktree records contain an unexpected entry",
                ));
            }
            fs::remove_file(path).map_err(registry_remove_io)?;
        }
        fs::remove_dir(&dir).map_err(registry_remove_io)?;
    }
    match fs::remove_file(registry.join(registry_file)) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(registry_remove_io(error))
        }
        _ => Ok(()),
    }
}

pub fn check_nested_roots(root: &Path) -> Result<()> {
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        if dir != root
            && (dir.join(STAND_MARKER).exists()
                || (dir.join("owner.token").exists() && dir.join("daemon.lock").exists()))
        {
            return Err(Error::new(
                ErrorCode::NestedDaemonLock,
                format!(
                    "stand contains another daemon data directory at {}",
                    eliot_core::display_path(&dir.to_string_lossy())
                ),
            ));
        }
        let contents = match fs::read_dir(&dir) {
            Ok(contents) => contents,
            // A descendant can disappear while the recursive scan is in
            // progress (for example, a task workspace being cleaned up).
            // It cannot contain a nested stand once it is gone. Keep the
            // stand root itself strict so a missing or replaced target still
            // fails closed.
            Err(error) if dir != root && error.kind() == std::io::ErrorKind::NotFound => {
                continue;
            }
            Err(error) => {
                return Err(Error::new(
                    ErrorCode::PlatformIo,
                    format!(
                        "inspect stand files at {}: {error}",
                        eliot_core::display_path(&dir.to_string_lossy())
                    ),
                ));
            }
        };
        for contents in contents {
            let entry = contents.map_err(|error| {
                Error::new(
                    ErrorCode::PlatformIo,
                    format!("inspect stand file: {error}"),
                )
            })?;
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path).map_err(|error| {
                Error::new(
                    ErrorCode::PlatformIo,
                    format!("inspect stand file type: {error}"),
                )
            })?;
            if is_reparse_point(&metadata) || metadata.file_type().is_symlink() {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "stand directory contains a symbolic link or reparse point",
                ));
            }
            if metadata.is_dir() {
                dirs.push(path);
            }
        }
    }
    Ok(())
}

pub fn remove_offline_stand_root(root: &Path, offline: DaemonLock) -> Result<()> {
    let registration = locate_stand_registration(root)?.record;
    registration.require_chat_cleanup_settled()?;
    remove_pinned_offline_stand_root(pinned_stand_root(root, &registration)?, offline, None)
}

#[cfg(windows)]
fn remove_pinned_offline_stand_root(
    pinned: PinnedStandRoot,
    offline: DaemonLock,
    scratch_git: Option<&str>,
) -> Result<()> {
    pinned.remove_tree(scratch_git, Some(offline))
}

#[cfg(not(windows))]
fn remove_pinned_offline_stand_root(
    pinned: PinnedStandRoot,
    offline: DaemonLock,
    _scratch_git: Option<&str>,
) -> Result<()> {
    // This path-based teardown is compiled only outside Windows.
    let root = &pinned.root;
    let io_fail = |error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!(
                "remove stand {}; retry stand down: {error}",
                eliot_core::display_path(&root.to_string_lossy())
            ),
        )
    };
    for entry in fs::read_dir(root).map_err(io_fail)? {
        let entry = entry.map_err(io_fail)?;
        if [STAND_MARKER, "daemon.lock", "operator.lock"]
            .iter()
            .any(|name| entry.file_name() == *name)
        {
            continue;
        }
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path).map_err(io_fail)?;
        if metadata.is_dir() && (is_reparse_point(&metadata) || metadata.file_type().is_symlink()) {
            fs::remove_dir(path).map_err(io_fail)?;
        } else if metadata.is_dir() {
            crate::router::remove_dir_all(&pinned.dir, &path).map_err(io_fail)?;
        } else {
            fs::remove_file(path).map_err(io_fail)?;
        }
    }
    drop(offline);
    for name in ["daemon.lock", "operator.lock", STAND_MARKER] {
        match fs::remove_file(root.join(name)) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io_fail(error)),
        }
    }
    drop(pinned.dir);
    fs::remove_dir(root).map_err(io_fail)
}

/// Bounded offline tree walk for stand size calculation and link/nested-root
/// verification. Allows the stand's own `<root>/repo/.git` scratch directory.
pub(crate) fn stand_tree_bytes(root: &Path) -> Result<u64> {
    let mut stack = vec![(root.to_owned(), 0_usize)];
    let mut visited = 0_usize;
    let mut bytes = 0_u64;
    while let Some((dir, depth)) = stack.pop() {
        if depth >= MAX_STAND_DEPTH {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "stand directory exceeds depth bound",
            ));
        }
        for entry in fs::read_dir(&dir).map_err(|error| {
            Error::new(
                ErrorCode::Unavailable,
                format!("read stand directory: {error}"),
            )
        })? {
            visited += 1;
            if visited > MAX_STAND_ENTRIES {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "stand directory exceeds entry bound",
                ));
            }
            let entry = entry.map_err(|error| {
                Error::new(ErrorCode::Unavailable, format!("read stand entry: {error}"))
            })?;
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path).map_err(|error| {
                Error::new(
                    ErrorCode::Unavailable,
                    format!("inspect stand entry: {error}"),
                )
            })?;
            if is_reparse_point(&metadata) || metadata.file_type().is_symlink() {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "stand contains a symbolic link or reparse point",
                ));
            }
            if metadata.is_dir() {
                if path != root
                    && (path.join(STAND_MARKER).exists()
                        || (path.join("owner.token").exists() && path.join("daemon.lock").exists()))
                {
                    return Err(Error::new(
                        ErrorCode::NestedDaemonLock,
                        "stand contains another daemon data directory",
                    ));
                }
                stack.push((path, depth + 1));
            } else if metadata.is_file() {
                bytes = bytes.checked_add(metadata.len()).ok_or_else(|| {
                    Error::new(ErrorCode::Unavailable, "stand size exceeds byte bound")
                })?;
            }
        }
    }
    Ok(bytes)
}

fn is_external_repo(stand_root: &Path, repo_common_dir: &str) -> Result<bool> {
    let stand_canonical = fs::canonicalize(stand_root).map_err(|error| {
        Error::new(
            ErrorCode::Unavailable,
            format!("resolve stand root: {error}"),
        )
    })?;
    let stand_key = workspace_path_key(&stand_canonical.to_string_lossy()).into_owned();
    let repo_resolved = match fs::canonicalize(repo_common_dir) {
        Ok(path) => path,
        Err(_) => std::path::absolute(repo_common_dir).map_err(|error| {
            Error::new(
                ErrorCode::Unavailable,
                format!("resolve repository path: {error}"),
            )
        })?,
    };
    let repo_key = workspace_path_key(&repo_resolved.to_string_lossy()).into_owned();
    Ok(!Path::new(&repo_key).starts_with(Path::new(&stand_key)))
}

fn load_external_workspaces(stand_root: &Path) -> Result<(Vec<StandWorkspaceRecord>, usize)> {
    let db_path = stand_root.join("eliot.db");
    match fs::symlink_metadata(&db_path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), 0)),
        Err(error) => {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!("inspect stand database: {error}"),
            ));
        }
        Ok(metadata) => {
            if !metadata.is_file()
                || is_reparse_point(&metadata)
                || metadata.file_type().is_symlink()
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "stand database must be a regular file",
                ));
            }
        }
    }
    let (owned, skipped) = load_stand_workspaces(stand_root, &db_path)?;
    let mut external = Vec::new();
    for record in owned {
        if is_external_repo(stand_root, &record.preparation.repo_common_dir)? {
            external.push(record);
        }
    }
    Ok((external, skipped))
}

fn external_worktree_key(path: &str) -> String {
    workspace_path_key(path).into_owned()
}

fn external_branch_key(common_dir: &str, branch: &str) -> String {
    format!("{}::refs/heads/{branch}", workspace_path_key(common_dir))
}

fn canonical_stand_worktrees(stand_root: &Path) -> Result<PathBuf> {
    let worktrees = stand_root
        .canonicalize()
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "stand root is unavailable"))?
        .join("worktrees");
    reject_links(&worktrees)?;
    match worktrees.canonicalize() {
        Ok(root) => Ok(root),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(worktrees),
        Err(_) => Err(Error::new(
            ErrorCode::SourceIntegrity,
            "stand worktree directory is unavailable",
        )),
    }
}

fn stand_owns_worktree(worktrees: &Path, path: &Path) -> bool {
    if !path.is_absolute() {
        return false;
    }
    // The worktree itself may be gone while its Git branch still needs cleanup.
    let resolved = path.ancestors().find_map(|ancestor| {
        let prefix = ancestor.canonicalize().ok()?;
        Some(prefix.join(path.strip_prefix(ancestor).ok()?))
    });
    let path = resolved.as_deref().unwrap_or(path);
    let root = worktrees.to_string_lossy();
    let worktree = path.to_string_lossy();
    let root_key = workspace_path_key(&root);
    let worktree_key = workspace_path_key(&worktree);
    Path::new(worktree_key.as_ref())
        .strip_prefix(root_key.as_ref())
        .is_ok_and(|relative| {
            !relative.as_os_str().is_empty()
                && relative
                    .components()
                    .all(|part| matches!(part, Component::Normal(_)))
        })
}

fn load_stand_workspaces(
    stand_root: &Path,
    db_path: &Path,
) -> Result<(Vec<StandWorkspaceRecord>, usize)> {
    let worktrees = canonical_stand_worktrees(stand_root)?;
    Store::list_stand_workspaces_readonly(db_path, |path| {
        stand_owns_worktree(&worktrees, Path::new(path))
    })
}

fn check_stand_worktree_location(stand_root: &Path, worktree_path: &str) -> Result<()> {
    let path = Path::new(worktree_path);
    reject_links(path)?;
    if !stand_owns_worktree(&canonical_stand_worktrees(stand_root)?, path) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "recorded stand worktree escapes stand worktrees directory",
        ));
    }
    Ok(())
}

async fn branch_exists(
    probe: &GitProbe,
    common: &Path,
    branch: &str,
    deadline: Instant,
) -> Result<bool> {
    let branch_ref = format!("refs/heads/{branch}");
    match branch_rev_parse(
        probe,
        common,
        &branch_ref,
        ErrorCode::BranchAbsent,
        deadline,
    )
    .await
    {
        Ok(_) => Ok(true),
        Err(error) if error.code == ErrorCode::BranchAbsent => Ok(false),
        Err(error) => Err(error),
    }
}

async fn worktree_registry_entries(
    probe: &GitProbe,
    common: &Path,
    deadline: Instant,
) -> Result<(BTreeSet<String>, Vec<(String, Option<String>)>)> {
    let output = probe
        .workspace_command(common, &["worktree", "list", "--porcelain", "-z"], deadline)
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "external worktree registry is unreadable",
            )
        })?;
    if output.code != 0 {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "external worktree registry could not be listed",
        ));
    }
    let text = std::str::from_utf8(&output.stdout).map_err(|_| {
        Error::new(
            ErrorCode::Unavailable,
            "external worktree registry is not UTF-8",
        )
    })?;
    let mut keys = BTreeSet::new();
    let mut attachments = Vec::new();
    for record in text.split("\0\0").filter(|record| !record.is_empty()) {
        let mut fields = record.split('\0');
        let Some(wt_path) = fields
            .next()
            .and_then(|field| field.strip_prefix("worktree "))
        else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "external worktree registry entry omitted its path",
            ));
        };
        let key = external_worktree_key(wt_path);
        let mut branch = None;
        for field in fields {
            if let Some(name) = field.strip_prefix("branch ") {
                branch = Some(name.to_owned());
            }
        }
        keys.insert(key.clone());
        attachments.push((key, branch));
    }
    Ok((keys, attachments))
}

async fn worktree_present_or_registered(
    probe: &GitProbe,
    rec: &StandWorkspaceRecord,
    deadline: Instant,
) -> Result<bool> {
    let on_disk = match fs::symlink_metadata(&rec.preparation.worktree_path) {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!("inspect stand worktree: {error}"),
            ));
        }
    };
    if on_disk {
        return Ok(true);
    }
    let common = canonical_root(&rec.preparation.repo_common_dir)?;
    let (keys, _) = worktree_registry_entries(probe, &common, deadline).await?;
    Ok(keys.contains(&external_worktree_key(&rec.preparation.worktree_path)))
}

#[cfg(windows)]
struct StandScratchFile {
    _parent: Directory,
    file: File,
}

#[cfg(not(windows))]
type StandScratchFile = PathBuf;

fn checked_stand_scratch_file(
    stand_root: &Path,
    preparation: &WorkspacePreparation,
    scratch: &[String],
    candidate: &Path,
    #[cfg(windows)] guard: &WorktreeWriteGuard,
) -> Result<StandScratchFile> {
    let managed = fs::canonicalize(stand_root.join("worktrees"))
        .map_err(|_| Error::new(ErrorCode::NotAllowed, "stand worktree root unavailable"))?;
    let workspace = canonical_root(&preparation.worktree_path)?;
    let source = canonical_root(&preparation.repo_path)?;
    if workspace == managed
        || !workspace.starts_with(&managed)
        || workspace == source
        || !candidate.is_absolute()
        || candidate
            .components()
            .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "scratch file is outside its stand worktree",
        ));
    }
    #[cfg(windows)]
    let (pinned, file) = {
        let parent = Directory::open(
            candidate
                .parent()
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "scratch file has no parent"))?,
        )?;
        let name = candidate
            .file_name()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "scratch file has no name"))?;
        let file = parent
            .open_guarded_cleanup_file(name)?
            .ok_or_else(|| Error::new(ErrorCode::Unknown, "scratch file cannot be inspected"))?;
        let path = eliot_plugin::file_final_path(&file)
            .map_err(|_| Error::new(ErrorCode::Unknown, "scratch file cannot be resolved"))?;
        (
            StandScratchFile {
                _parent: parent,
                file,
            },
            path,
        )
    };
    #[cfg(not(windows))]
    let file = {
        reject_links(candidate)?;
        let metadata = fs::symlink_metadata(candidate)
            .map_err(|_| Error::new(ErrorCode::Unknown, "scratch file cannot be inspected"))?;
        if !metadata.file_type().is_file() || is_reparse_point(&metadata) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "scratch candidate is not a regular file",
            ));
        }
        fs::canonicalize(candidate)
            .map_err(|_| Error::new(ErrorCode::Unknown, "scratch file cannot be resolved"))?
    };
    if !file.starts_with(&workspace) || file == workspace {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "scratch file escaped its worktree",
        ));
    }
    for directory in scratch {
        let path = workspace.join(directory);
        reject_links(&path)?;
        if let Ok(root) = fs::canonicalize(&path)
            && root != workspace
            && root.starts_with(&workspace)
            && file != root
            && file.starts_with(&root)
        {
            #[cfg(windows)]
            {
                let relative = file
                    .strip_prefix(&workspace)
                    .ok()
                    .and_then(Path::to_str)
                    .ok_or_else(|| {
                        Error::new(ErrorCode::NotAllowed, "scratch file escaped its worktree")
                    })?
                    .replace('\\', "/");
                guard.require_entry_identity(&relative, &pinned.file)?;
                return Ok(pinned);
            }
            #[cfg(not(windows))]
            return Ok(file);
        }
    }
    Err(Error::new(
        ErrorCode::NotAllowed,
        "file is outside admitted scratch directories",
    ))
}

#[expect(
    clippy::disallowed_types,
    reason = "This helper runs the prepared non-force Git worktree removal command under OwnedChild custody."
)]
async fn run_prepared_stand_command(mut command: Command, deadline: Instant) -> Result<()> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = OwnedChild::spawn(command).map_err(|error| {
        Error::new(
            ErrorCode::Unknown,
            format!("stand worktree removal command could not start: {error}"),
        )
    })?;
    let stdout = child.take_stdout();
    let stderr = child.take_stderr();
    let quiescent = if let (Some(stdout), Some(stderr)) = (stdout, stderr) {
        let capture = async {
            let (_, _, status) = tokio::try_join!(
                drain_stand_output(stdout),
                drain_stand_output(stderr),
                child.wait(),
            )?;
            Ok::<_, Error>(status)
        };
        match timeout_at(deadline, capture).await {
            Ok(Ok(_status)) => {
                #[cfg(windows)]
                {
                    matches!(
                        child.wait_family_empty(STAND_CUSTODY_CLEANUP_TIME).await,
                        Ok(true)
                    )
                }
                #[cfg(not(windows))]
                {
                    true
                }
            }
            _ => terminate_and_wait_empty(&mut child).await,
        }
    } else {
        terminate_and_wait_empty(&mut child).await
    };
    if !quiescent {
        return Err(Error::new(
            ErrorCode::Unknown,
            "stand worktree removal child custody did not settle",
        ));
    }
    Ok(())
}

async fn terminate_and_wait_empty(child: &mut OwnedChild) -> bool {
    let signalled = child.terminate().is_ok();
    let deadline = Instant::now() + STAND_CUSTODY_CLEANUP_TIME;
    let reaped = matches!(timeout_at(deadline, child.wait()).await, Ok(Ok(_)));
    #[cfg(windows)]
    {
        signalled
            && reaped
            && matches!(
                child.wait_family_empty(STAND_CUSTODY_CLEANUP_TIME).await,
                Ok(true)
            )
    }
    #[cfg(not(windows))]
    {
        let _ = signalled;
        reaped
    }
}

async fn drain_stand_output<R: AsyncRead + Unpin>(mut stream: R) -> Result<()> {
    let mut buffer = vec![0_u8; 4096];
    let mut total = 0_usize;
    loop {
        let count = stream
            .read(&mut buffer)
            .await
            .map_err(|_| Error::new(ErrorCode::Unknown, "stand removal output read failed"))?;
        if count == 0 {
            return Ok(());
        }
        total = total.saturating_add(count);
        if total > STAND_OUTPUT_BYTES {
            return Err(Error::new(
                ErrorCode::Unknown,
                "stand removal output exceeds capture bound",
            ));
        }
    }
}

pub(crate) async fn plan_external_git(
    stand_root: &Path,
    registry: &Path,
    registry_file: &str,
    registration: &StandRegistration,
) -> Result<()> {
    if registration.pending_write_guard.is_some() {
        return Err(Error::new(
            ErrorCode::PendingWriteGuard,
            "prior stand worktree removal requires stand recovery",
        ));
    }
    if let Some(message) = unusable_worktree_records(registry, registry_file)?
        .into_iter()
        .next()
    {
        return Err(Error::new(ErrorCode::NotAllowed, message));
    }
    let (workspaces, _) = load_external_workspaces(stand_root)?;
    require_task_workspace_custody_closed(stand_root, &workspaces)?;
    if workspaces.is_empty() {
        return Ok(());
    }
    let git = WorkspaceGit::new()?;
    let probe = GitProbe::new()?;
    let deadline = Instant::now() + STAND_GIT_TIME;
    let mut planned_worktrees = BTreeSet::new();

    for rec in &workspaces {
        let wt_key = external_worktree_key(&rec.preparation.worktree_path);
        if registration.settled_external_worktrees.contains(&wt_key) {
            continue;
        }
        if !worktree_present_or_registered(&probe, rec, deadline).await? {
            continue;
        }
        check_worktree_record(registry, registry_file, &rec.preparation)?;
        check_stand_worktree_location(stand_root, &rec.preparation.worktree_path)?;
        let (tip, _) =
            Box::pin(git.removal_candidates(&rec.preparation, &[], None, deadline)).await?;
        git.require_automatic_removal_merge(&rec.preparation, &tip, deadline)
            .await?;
        planned_worktrees.insert(wt_key);
    }

    let mut seen_branches = BTreeSet::new();
    for rec in &workspaces {
        let branch_key = external_branch_key(
            &rec.preparation.repo_common_dir,
            &rec.preparation.requested_branch,
        );
        if !seen_branches.insert(branch_key.clone())
            || registration.settled_external_branches.contains(&branch_key)
        {
            continue;
        }
        let common = canonical_root(&rec.preparation.repo_common_dir)?;
        if !branch_exists(&probe, &common, &rec.preparation.requested_branch, deadline).await? {
            continue;
        }
        check_worktree_record(registry, registry_file, &rec.preparation)?;
        let branch_ref = format!("refs/heads/{}", rec.preparation.requested_branch);
        let (_, attachments) = worktree_registry_entries(&probe, &common, deadline).await?;
        if attachments.iter().any(|(wt_key, attached_branch)| {
            attached_branch.as_deref() == Some(branch_ref.as_str())
                && !planned_worktrees.contains(wt_key)
        }) {
            return Err(Error::new(
                ErrorCode::BranchCheckedOut,
                "stand branch is checked out in another worktree",
            ));
        }
        let tip = crate::router::Router::pin_local_branch_tip(
            &rec.preparation.repo_path,
            &common,
            &rec.preparation.requested_branch,
            deadline,
        )
        .await?;
        git.require_automatic_removal_merge(&rec.preparation, &tip, deadline)
            .await?;
    }
    Ok(())
}

/// Remove recorded chat workspaces only after external worktree cleanup permits
/// stand removal. An explicit chats root belongs to the operator.
pub fn cleanup_stand_chats(
    stand_root: &Path,
    registry: &Path,
    reg_name: &str,
    registration: &mut StandRegistration,
) -> Result<()> {
    if let Some(pending) = registration.pending_chat_cleanup.clone() {
        restore_pending_chat_cleanup(&pending, || {
            registration.pending_chat_cleanup = None;
            write_stand_registration(registry, reg_name, registration)
        })?;
    }
    cleanup_derived_stand_chats(
        stand_root,
        &mut |parent, name, stage, empty_root_identity| {
            registration.pending_chat_cleanup = match stage {
                Some(stage) => Some(StandChatCleanupJournal {
                    path: parent.path.join(name),
                    parent_identity: parent.identity()?,
                    stage_identity: stage.identity()?,
                    empty_root_identity: empty_root_identity.map(str::to_owned),
                }),
                None => None,
            };
            write_stand_registration(registry, reg_name, registration)
        },
    )
}

#[cfg(target_os = "linux")]
fn restore_pending_chat_cleanup(
    pending: &StandChatCleanupJournal,
    settle: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let (parent, name) = pending
        .path
        .parent()
        .zip(pending.path.file_name())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "stand chat cleanup path is invalid",
            )
        })?;
    let parent = Directory::open(parent)?;
    if parent.identity()? != pending.parent_identity {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "stand chat cleanup parent changed",
        ));
    }
    // The public name may have been replaced just before it was captured.
    // Recovery restores whatever was moved, even when its identity means
    // cleanup would have refused to delete it.
    parent.restore_staged_cleanup(
        name,
        &pending.stage_identity,
        pending.empty_root_identity.as_deref(),
        settle,
    )
}

#[cfg(not(target_os = "linux"))]
fn restore_pending_chat_cleanup(
    _pending: &StandChatCleanupJournal,
    _settle: impl FnOnce() -> Result<()>,
) -> Result<()> {
    Err(Error::new(
        ErrorCode::Unsupported,
        "stand chat recovery requires Linux",
    ))
}

#[cfg(any(windows, target_os = "linux"))]
fn cleanup_derived_stand_chats(
    stand_root: &Path,
    journal: &mut ChatCleanupJournal<'_>,
) -> Result<()> {
    let records = stand_root.join(STAND_CHAT_OWNERSHIP_DIR);
    match fs::symlink_metadata(&records) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(chat_cleanup_io(error)),
        Ok(_) => {}
    }
    let records = Directory::open(&records)?;
    let stand_identity = directory_identity(stand_root)?;
    let mut owned = Vec::new();
    for entry in records.entries().map_err(chat_cleanup_io)? {
        let entry = entry.map_err(chat_cleanup_io)?;
        let name = entry.file_name();
        let path = records.path.join(&name);
        if path.extension().and_then(|suffix| suffix.to_str()) != Some("json") {
            continue;
        }
        let record: StandChatOwnership = read_record(&path).map_err(|error| match error {
            RecordFailure::Missing => {
                Error::new(ErrorCode::NotFound, "stand chat ownership disappeared")
            }
            RecordFailure::Unusable(detail) => {
                unusable_record("stand chat ownership", &path, &detail)
            }
        })?;
        if record.stand_identity == stand_identity {
            owned.push(record);
        }
    }
    let managed = recorded_managed_paths(stand_root, &owned)?;
    let mut roots = Vec::new();
    for record in owned {
        if let Some(publication) = &record.publication
            && let Some(path) = record.path.parent()
            && let Some(parent) = open_chat_directory(path)?
            && parent.identity()? == publication.parent_identity
            && let Some(stage) = parent.chat_stage(&publication.stage, false)?
            && stage.identity()?.as_deref() == Some(record.identity.as_str())
        {
            stage.discard(&parent)?;
        }
        let Some(parent_identity) = &record.parent_identity else {
            roots.push(record);
            continue;
        };
        let Some((parent, name)) = record.path.parent().zip(record.path.file_name()) else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "invalid recorded stand chat path",
            ));
        };
        if let Some(parent) = open_chat_directory(parent)?
            && parent.identity()? == *parent_identity
        {
            refuse_nested_managed_path(&record.path, &managed)?;
            remove_recorded_stand_chat(parent, name, &record.identity, journal)?;
        }
    }
    for root in roots {
        if let Some(directory) = open_chat_directory(&root.path)?
            && directory.stand_chat_identity()?.as_deref() == Some(root.identity.as_str())
        {
            discard_unrecorded_chat_stages(&directory)?;
            remove_empty_chats_root(directory, &root.identity, journal)?;
        }
    }
    Ok(())
}

/// A path the stand recorded as a managed root, configured root, registered
/// project checkout or chat. `chat` marks a chat record, which at the target's
/// own path describes the target itself.
#[cfg(any(windows, target_os = "linux"))]
struct ManagedPath {
    key: PathBuf,
    path: PathBuf,
    chat: bool,
}

/// Everything recursive chat removal must not delete: the stand's chat
/// ownership records and Store chat directories (chats), its configured chats
/// and artifact roots, the Store's artifact roots and managed worktrees, and
/// every registered project checkout (Store and configuration) with the
/// worktree gitdir and Git common directory it points to. Other
/// artifacts (build, temp, scratch) are content a chat may contain.
#[cfg(any(windows, target_os = "linux"))]
fn recorded_managed_paths(
    stand_root: &Path,
    owned: &[StandChatOwnership],
) -> Result<Vec<ManagedPath>> {
    const CHAT_PURPOSE: &str = "Swarm chat directory";
    const ROOT_PURPOSES: [&str; 3] = [
        "Swarm artifact root",
        "Swarm managed worktree",
        "Project registration",
    ];
    let db = stand_root.join("eliot.db");
    let config = crate::config::load_daemon_config(stand_root)?;
    let mut paths: Vec<(PathBuf, bool)> = owned
        .iter()
        .map(|record| (record.path.clone(), true))
        .collect();
    paths.extend(
        config
            .chats_root
            .iter()
            .chain(&config.artifact_roots)
            .map(|path| (PathBuf::from(path), false)),
    );
    for artifact in Store::list_artifacts_readonly(&db)? {
        let chat = artifact.purpose == CHAT_PURPOSE;
        if chat || ROOT_PURPOSES.contains(&artifact.purpose.as_str()) {
            paths.push((PathBuf::from(artifact.path), chat));
        }
    }
    // A registered checkout's Git data is protected like the checkout: a
    // linked worktree outside the chat may keep its common directory inside.
    let mut checkouts = Vec::new();
    for (checkout, common) in Store::list_project_checkouts_readonly(&db)? {
        checkouts.push(PathBuf::from(checkout));
        paths.push((PathBuf::from(common), false));
    }
    checkouts.extend(
        crate::config::load_project_registration_config(stand_root)?
            .into_iter()
            .map(|project| PathBuf::from(project.path)),
    );
    for checkout in checkouts {
        paths.extend(
            crate::workspace_git::checkout_git_dirs(&checkout)
                .into_iter()
                .map(|git_dir| (git_dir, false)),
        );
        paths.push((checkout, false));
    }
    paths
        .into_iter()
        .map(|(path, chat)| {
            Ok(ManagedPath {
                key: managed_path_key(&path)?,
                path,
                chat,
            })
        })
        .collect()
}

#[cfg(any(windows, target_os = "linux"))]
fn managed_path_key(path: &Path) -> Result<PathBuf> {
    eliot_client::data_dir::resolve_existing_prefix(path)
        .map(|resolved| path_comparison_key(&resolved))
        .map_err(chat_cleanup_io)
}

/// Never recursively remove a directory that is or contains another recorded
/// managed root, configured root or project checkout, or that contains another
/// chat; keep it with an error that names the protected path.
#[cfg(any(windows, target_os = "linux"))]
fn refuse_nested_managed_path(target: &Path, managed: &[ManagedPath]) -> Result<()> {
    let key = managed_path_key(target)?;
    // A recorded path already gone (removed earlier in this teardown, or a
    // stale row) cannot be deleted by the recursive removal.
    if let Some(protected) = managed.iter().find(|managed| {
        managed.key.starts_with(&key)
            && (managed.key != key || !managed.chat)
            && fs::symlink_metadata(&managed.path).is_ok()
    }) {
        return Err(Error::new(
            ErrorCode::ProtectedContent,
            format!(
                "stand chat {} is or contains the recorded managed path {}; teardown kept it",
                target.display(),
                protected.path.display()
            ),
        ));
    }
    Ok(())
}

/// Every stand chat is staged inside its recorded chats root. A crash after a
/// stage was created but before its ownership record leaves it unrecorded;
/// the root is the stand's proven creation, so discard its empty stages too.
/// A stage with contents fails the discard and keeps the root, visibly.
#[cfg(any(windows, target_os = "linux"))]
fn discard_unrecorded_chat_stages(root: &Directory) -> Result<()> {
    let mut stages = Vec::new();
    for entry in root.entries().map_err(chat_cleanup_io)? {
        let Ok(name) = entry.map_err(chat_cleanup_io)?.file_name().into_string() else {
            continue;
        };
        if name
            .strip_prefix('.')
            .and_then(|name| name.strip_suffix(".chat-stage"))
            .is_some_and(|id| id.parse::<ulid::Ulid>().is_ok())
        {
            stages.push(name);
        }
    }
    for name in stages {
        if let Some(stage) = root.chat_stage(&name, false)? {
            stage.discard(root)?;
        }
    }
    Ok(())
}

#[cfg(any(windows, target_os = "linux"))]
fn open_chat_directory(path: &Path) -> Result<Option<Directory>> {
    match fs::symlink_metadata(path) {
        Ok(metadata)
            if !metadata.is_dir()
                || is_reparse_point(&metadata)
                || metadata.file_type().is_symlink() =>
        {
            return Ok(None);
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(chat_cleanup_io(error)),
    }
    Directory::open(path).map(Some)
}

type ChatCleanupJournal<'a> =
    dyn FnMut(&Directory, &std::ffi::OsStr, Option<&Directory>, Option<&str>) -> Result<()> + 'a;

#[cfg(not(any(windows, target_os = "linux")))]
fn cleanup_derived_stand_chats(
    _stand_root: &Path,
    _journal: &mut ChatCleanupJournal<'_>,
) -> Result<()> {
    Ok(())
}

#[cfg(windows)]
fn remove_recorded_stand_chat(
    root: Directory,
    name: &std::ffi::OsStr,
    identity: &str,
    _journal: &mut ChatCleanupJournal<'_>,
) -> Result<()> {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let path = root.path.join(name);
    match CleanupTree::open_recorded_chat(std::sync::Arc::new(root), &path, deadline, identity) {
        Ok(tree) => {
            tree.remove(|| false)?;
        }
        Err(error) if matches!(error.code, ErrorCode::NotFound | ErrorCode::IdentityChanged) => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn remove_recorded_stand_chat(
    root: Directory,
    name: &std::ffi::OsStr,
    identity: &str,
    journal: &mut ChatCleanupJournal<'_>,
) -> Result<()> {
    root.cleanup_staged_directory(
        name,
        identity,
        |parent, name, stage| journal(parent, name, stage, None),
        |stage, path| {
            crate::router::remove_dir_all(stage, path)?;
            Ok(true)
        },
    )
}

#[cfg(windows)]
fn remove_empty_chats_root(
    root: Directory,
    _identity: &str,
    _journal: &mut ChatCleanupJournal<'_>,
) -> Result<()> {
    match root.try_remove_empty() {
        Ok(_) => Ok(()),
        Err(error) if error.code == ErrorCode::IdentityChanged => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(target_os = "linux")]
fn remove_empty_chats_root(
    root: Directory,
    identity: &str,
    journal: &mut ChatCleanupJournal<'_>,
) -> Result<()> {
    if root.entries().map_err(chat_cleanup_io)?.next().is_some() {
        return Ok(());
    }
    let Some((parent, name)) = root.path.parent().zip(root.path.file_name()) else {
        return Ok(());
    };
    let parent = Directory::open(parent)?;
    parent.cleanup_staged_directory(
        name,
        identity,
        |parent, name, stage| journal(parent, name, stage, Some(identity)),
        |stage, path| match fs::remove_dir(stage.direct_child_path(path)?) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty => Ok(false),
            Err(error) => Err(error),
        },
    )
}

#[cfg(any(windows, target_os = "linux"))]
fn chat_cleanup_io(error: std::io::Error) -> Error {
    Error::new(
        ErrorCode::PlatformIo,
        format!("inspect stand chat cleanup records: {error}"),
    )
}

pub async fn cleanup_stand_external_git(
    stand_root: &Path,
    registry: &Path,
    registry_file: &str,
    registration: &mut StandRegistration,
) -> Result<StandExternalCleanupReport> {
    cleanup_stand_external_git_with_policy(stand_root, registry, registry_file, registration, false)
        .await
}

async fn cleanup_stand_external_git_with_policy(
    stand_root: &Path,
    registry: &Path,
    registry_file: &str,
    registration: &mut StandRegistration,
    require_merged: bool,
) -> Result<StandExternalCleanupReport> {
    let (task_workspaces, _) = load_external_workspaces(stand_root)?;
    require_task_workspace_custody_closed(stand_root, &task_workspaces)?;
    if let Some(pending) = registration.pending_write_guard.clone() {
        WorktreeWriteGuard::recover(Path::new(&pending.worktree_path), &pending.journal)?;
        registration.pending_write_guard = None;
        write_stand_registration(registry, registry_file, registration)?;
    }
    let unusable = unusable_worktree_records(registry, registry_file)?;
    let (workspaces, skipped_foreign_workspaces) = load_external_workspaces(stand_root)?;
    require_task_workspace_custody_closed(stand_root, &workspaces)?;
    let mut report = StandExternalCleanupReport {
        skipped_foreign_workspaces,
        ..StandExternalCleanupReport::default()
    };
    if workspaces.is_empty() {
        report.unusable_records = unusable;
        return Ok(report);
    }
    let git = WorkspaceGit::new()?;
    let probe = GitProbe::new()?;
    let deadline = Instant::now() + STAND_GIT_TIME;
    let mut blocked_branches = BTreeSet::new();

    // Pass 1: clean external worktrees.
    for rec in &workspaces {
        let wt_key = external_worktree_key(&rec.preparation.worktree_path);
        let branch_key = external_branch_key(
            &rec.preparation.repo_common_dir,
            &rec.preparation.requested_branch,
        );
        if registration.settled_external_worktrees.contains(&wt_key) {
            continue;
        }
        match worktree_present_or_registered(&probe, rec, deadline).await {
            Ok(false) => {
                registration.settled_external_worktrees.push(wt_key);
                write_stand_registration(registry, registry_file, registration)?;
                continue;
            }
            Err(error) => {
                blocked_branches.insert(branch_key);
                report.worktrees.push(StandWorktreeOutcome {
                    worktree_path: eliot_core::display_path(&rec.preparation.worktree_path),
                    repo_path: rec.preparation.repo_path.clone(),
                    branch: rec.preparation.requested_branch.clone(),
                    outcome: "kept".to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    detail: None,
                });
                continue;
            }
            Ok(true) => {}
        }

        if let Err(error) = check_worktree_record(registry, registry_file, &rec.preparation)
            .and_then(|()| {
                check_stand_worktree_location(stand_root, &rec.preparation.worktree_path)
            })
        {
            blocked_branches.insert(branch_key);
            report.worktrees.push(StandWorktreeOutcome {
                worktree_path: eliot_core::display_path(&rec.preparation.worktree_path),
                repo_path: rec.preparation.repo_path.clone(),
                branch: rec.preparation.requested_branch.clone(),
                outcome: "kept".to_owned(),
                reason: Some(error.code.as_str().to_owned()),
                detail: Some(*error.message),
            });
            continue;
        }

        let mut guard = match WorktreeWriteGuard::prepare(Path::new(&rec.preparation.worktree_path))
        {
            Ok(guard) => guard,
            Err(error) => {
                blocked_branches.insert(branch_key);
                report.worktrees.push(StandWorktreeOutcome {
                    worktree_path: eliot_core::display_path(&rec.preparation.worktree_path),
                    repo_path: rec.preparation.repo_path.clone(),
                    branch: rec.preparation.requested_branch.clone(),
                    outcome: "kept".to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    detail: None,
                });
                continue;
            }
        };
        let journal =
            guard.journal(crate::update_backup::LEGACY_WORKTREE_ACL_READER_BYTES as usize)?;
        registration.pending_write_guard = Some(StandWriteGuardJournal {
            worktree_path: rec.preparation.worktree_path.clone(),
            journal,
        });
        write_stand_registration(registry, registry_file, registration)?;

        if let Err(error) = guard.activate() {
            blocked_branches.insert(branch_key);
            if guard.restore().is_ok() {
                registration.pending_write_guard = None;
                write_stand_registration(registry, registry_file, registration)?;
                report.worktrees.push(StandWorktreeOutcome {
                    worktree_path: eliot_core::display_path(&rec.preparation.worktree_path),
                    repo_path: rec.preparation.repo_path.clone(),
                    branch: rec.preparation.requested_branch.clone(),
                    outcome: if error.code == ErrorCode::Unknown {
                        "unknown"
                    } else {
                        "kept"
                    }
                    .to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    detail: None,
                });
            } else {
                report.worktrees.push(StandWorktreeOutcome {
                    worktree_path: eliot_core::display_path(&rec.preparation.worktree_path),
                    repo_path: rec.preparation.repo_path.clone(),
                    branch: rec.preparation.requested_branch.clone(),
                    outcome: "unknown".to_owned(),
                    reason: Some("workspace_write_guard_readback".to_owned()),
                    detail: None,
                });
            }
            continue;
        }

        let outcome = Box::pin(remove_guarded_stand_worktree(
            stand_root,
            &git,
            rec,
            &guard,
            deadline,
            require_merged,
        ))
        .await;
        match outcome {
            GuardedOutcome::Removed => {
                if guard.restore().is_err() {
                    blocked_branches.insert(branch_key);
                    report.worktrees.push(StandWorktreeOutcome {
                        worktree_path: eliot_core::display_path(&rec.preparation.worktree_path),
                        repo_path: rec.preparation.repo_path.clone(),
                        branch: rec.preparation.requested_branch.clone(),
                        outcome: "unknown".to_owned(),
                        reason: Some("workspace_write_guard_readback".to_owned()),
                        detail: None,
                    });
                    continue;
                }
                registration.pending_write_guard = None;
                registration.settled_external_worktrees.push(wt_key);
                write_stand_registration(registry, registry_file, registration)?;
                report.worktrees.push(StandWorktreeOutcome {
                    worktree_path: eliot_core::display_path(&rec.preparation.worktree_path),
                    repo_path: rec.preparation.repo_path.clone(),
                    branch: rec.preparation.requested_branch.clone(),
                    outcome: "removed".to_owned(),
                    reason: None,
                    detail: None,
                });
            }
            GuardedOutcome::Kept(code) => {
                blocked_branches.insert(branch_key);
                if guard.restore().is_ok() {
                    registration.pending_write_guard = None;
                    write_stand_registration(registry, registry_file, registration)?;
                    report.worktrees.push(StandWorktreeOutcome {
                        worktree_path: eliot_core::display_path(&rec.preparation.worktree_path),
                        repo_path: rec.preparation.repo_path.clone(),
                        branch: rec.preparation.requested_branch.clone(),
                        outcome: "kept".to_owned(),
                        reason: Some(code),
                        detail: None,
                    });
                } else {
                    report.worktrees.push(StandWorktreeOutcome {
                        worktree_path: eliot_core::display_path(&rec.preparation.worktree_path),
                        repo_path: rec.preparation.repo_path.clone(),
                        branch: rec.preparation.requested_branch.clone(),
                        outcome: "unknown".to_owned(),
                        reason: Some("workspace_write_guard_readback".to_owned()),
                        detail: None,
                    });
                }
            }
            GuardedOutcome::Unknown {
                code,
                leave_guard_active,
            } => {
                if leave_guard_active {
                    guard.leave_active();
                } else if guard.restore().is_ok() {
                    registration.pending_write_guard = None;
                    write_stand_registration(registry, registry_file, registration)?;
                }
                blocked_branches.insert(branch_key);
                report.worktrees.push(StandWorktreeOutcome {
                    worktree_path: eliot_core::display_path(&rec.preparation.worktree_path),
                    repo_path: rec.preparation.repo_path.clone(),
                    branch: rec.preparation.requested_branch.clone(),
                    outcome: "unknown".to_owned(),
                    reason: Some(code),
                    detail: None,
                });
            }
        }
    }

    // Pass 2: detached, current-tip-contained external branches.
    let mut seen_branches = BTreeSet::new();
    for rec in &workspaces {
        let branch_key = external_branch_key(
            &rec.preparation.repo_common_dir,
            &rec.preparation.requested_branch,
        );
        if !seen_branches.insert(branch_key.clone())
            || registration.settled_external_branches.contains(&branch_key)
        {
            continue;
        }
        if blocked_branches.contains(&branch_key) {
            report.branches.push(StandBranchOutcome {
                repo_common_dir: eliot_core::display_path(&rec.preparation.repo_common_dir),
                branch: rec.preparation.requested_branch.clone(),
                outcome: "kept".to_owned(),
                reason: Some("worktree_attached".to_owned()),
                detail: None,
            });
            continue;
        }
        let common = match canonical_root(&rec.preparation.repo_common_dir) {
            Ok(common) => common,
            Err(error) => {
                report.branches.push(StandBranchOutcome {
                    repo_common_dir: eliot_core::display_path(&rec.preparation.repo_common_dir),
                    branch: rec.preparation.requested_branch.clone(),
                    outcome: "kept".to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    detail: None,
                });
                continue;
            }
        };
        match branch_exists(&probe, &common, &rec.preparation.requested_branch, deadline).await {
            Ok(false) => {
                registration.settled_external_branches.push(branch_key);
                write_stand_registration(registry, registry_file, registration)?;
                continue;
            }
            Err(error) => {
                report.branches.push(StandBranchOutcome {
                    repo_common_dir: eliot_core::display_path(&rec.preparation.repo_common_dir),
                    branch: rec.preparation.requested_branch.clone(),
                    outcome: "kept".to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    detail: None,
                });
                continue;
            }
            Ok(true) => {}
        }
        if let Err(error) = check_worktree_record(registry, registry_file, &rec.preparation) {
            report.branches.push(StandBranchOutcome {
                repo_common_dir: eliot_core::display_path(&rec.preparation.repo_common_dir),
                branch: rec.preparation.requested_branch.clone(),
                outcome: "kept".to_owned(),
                reason: Some(error.code.as_str().to_owned()),
                detail: Some(*error.message),
            });
            continue;
        }
        let tip = match crate::router::Router::pin_local_branch_tip(
            &rec.preparation.repo_path,
            &common,
            &rec.preparation.requested_branch,
            deadline,
        )
        .await
        {
            Ok(tip) => tip,
            Err(error) => {
                report.branches.push(StandBranchOutcome {
                    repo_common_dir: eliot_core::display_path(&rec.preparation.repo_common_dir),
                    branch: rec.preparation.requested_branch.clone(),
                    outcome: "kept".to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    detail: Some(*error.message),
                });
                continue;
            }
        };
        let binding = CleanupGitBinding {
            repo: rec.preparation.repo_path.clone(),
            common: common.to_string_lossy().into_owned(),
            branch: rec.preparation.requested_branch.clone(),
            worktree: rec.preparation.worktree_path.clone(),
            admin: String::new(),
            admin_identity: String::new(),
            planned_tip: Some(tip.clone()),
        };
        match Box::pin(crate::router::Router::delete_local_branch(&binding, &tip)).await {
            Ok(()) => {
                registration.settled_external_branches.push(branch_key);
                write_stand_registration(registry, registry_file, registration)?;
                report.branches.push(StandBranchOutcome {
                    repo_common_dir: eliot_core::display_path(&rec.preparation.repo_common_dir),
                    branch: rec.preparation.requested_branch.clone(),
                    outcome: "removed".to_owned(),
                    reason: None,
                    detail: None,
                });
            }
            Err(error) => {
                report.branches.push(StandBranchOutcome {
                    repo_common_dir: eliot_core::display_path(&rec.preparation.repo_common_dir),
                    branch: rec.preparation.requested_branch.clone(),
                    outcome: if error.code == ErrorCode::Unknown {
                        "unknown"
                    } else {
                        "kept"
                    }
                    .to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    detail: Some(*error.message),
                });
            }
        }
    }

    report.unusable_records = unusable
        .into_iter()
        .filter(|message| {
            !report
                .worktrees
                .iter()
                .any(|item| item.detail.as_ref() == Some(message))
                && !report
                    .branches
                    .iter()
                    .any(|item| item.detail.as_ref() == Some(message))
        })
        .collect();
    Ok(report)
}

enum GuardedOutcome {
    Removed,
    Kept(String),
    Unknown {
        code: String,
        leave_guard_active: bool,
    },
}

async fn remove_guarded_stand_worktree(
    stand_root: &Path,
    git: &WorkspaceGit,
    rec: &StandWorkspaceRecord,
    guard: &WorktreeWriteGuard,
    deadline: Instant,
    require_merged: bool,
) -> GuardedOutcome {
    #[cfg(not(windows))]
    let _ = guard;
    let task_markdown = match task_workspace_markdown(rec) {
        Ok(markdown) => markdown,
        Err(error) => return GuardedOutcome::Kept(error.code.as_str().to_owned()),
    };
    let task_scratch = [".swarm".to_owned()];
    let scratch = if task_markdown.is_some() {
        &task_scratch[..]
    } else if require_merged {
        &[][..]
    } else {
        rec.scratch.as_slice()
    };
    #[cfg(windows)]
    let scratch_worktree = if scratch.is_empty() {
        None
    } else {
        match Directory::open(Path::new(&rec.preparation.worktree_path)) {
            Ok(directory) => Some(directory),
            Err(error) => return GuardedOutcome::Kept(error.code.as_str().to_owned()),
        }
    };
    let (tip, files) = match timeout_at(
        deadline,
        Box::pin(git.removal_candidates(&rec.preparation, scratch, None, deadline)),
    )
    .await
    {
        Ok(Ok(pair)) => pair,
        Ok(Err(error)) => return GuardedOutcome::Kept(error.code.as_str().to_owned()),
        Err(_) => return GuardedOutcome::Kept("unavailable".to_owned()),
    };
    if require_merged && task_markdown.is_some() && tip != rec.preparation.base_oid {
        return GuardedOutcome::Kept("task_workspace_branch_changed".to_owned());
    }
    if require_merged
        && let Err(error) = git
            .require_automatic_removal_merge(&rec.preparation, &tip, deadline)
            .await
    {
        return GuardedOutcome::Kept(error.code.as_str().to_owned());
    }

    // A Task's one-way metadata file is the only unmerged leaf admitted by
    // stand cleanup. Check every candidate before deleting any one of them so
    // an unexpected sibling cannot leave a partially cleaned worktree.
    if let Some(expected) = task_markdown.as_deref() {
        for candidate in &files {
            if !is_task_metadata_path(&rec.preparation, candidate) {
                return GuardedOutcome::Kept("task_workspace_scratch_retained".to_owned());
            }
            let verified = match checked_stand_scratch_file(
                stand_root,
                &rec.preparation,
                scratch,
                candidate,
                #[cfg(windows)]
                guard,
            ) {
                Ok(file) => file,
                Err(error) => return GuardedOutcome::Kept(error.code.as_str().to_owned()),
            };
            match read_stand_scratch_file(&verified) {
                Ok(actual) if actual == expected => {}
                Ok(_) => return GuardedOutcome::Kept("task_definition_changed".to_owned()),
                Err(error) => return GuardedOutcome::Kept(error.code.as_str().to_owned()),
            }
        }
    }

    let mut mutated = false;
    for candidate in files {
        let verified = match checked_stand_scratch_file(
            stand_root,
            &rec.preparation,
            scratch,
            &candidate,
            #[cfg(windows)]
            guard,
        ) {
            Ok(file) => file,
            Err(error) => {
                return if mutated {
                    GuardedOutcome::Unknown {
                        code: error.code.as_str().to_owned(),
                        leave_guard_active: false,
                    }
                } else {
                    GuardedOutcome::Kept(error.code.as_str().to_owned())
                };
            }
        };
        if let Some(expected) = task_markdown.as_deref() {
            let matches_expected = read_stand_scratch_file(&verified)
                .is_ok_and(|actual| actual.as_slice() == expected);
            if !is_task_metadata_path(&rec.preparation, &candidate) || !matches_expected {
                return GuardedOutcome::Kept("task_definition_changed".to_owned());
            }
            let Some(parent_path) = candidate.parent() else {
                return GuardedOutcome::Kept("task_metadata_parent_changed".to_owned());
            };
            let parent = match Directory::open(parent_path) {
                Ok(parent) => parent,
                Err(error) => return GuardedOutcome::Kept(error.code.as_str().to_owned()),
            };
            mutated = true;
            if parent.remove_file("task.md", expected).is_err() {
                return GuardedOutcome::Unknown {
                    code: "workspace_task_metadata_delete_unknown".to_owned(),
                    leave_guard_active: false,
                };
            }
            continue;
        }
        mutated = true;
        #[cfg(windows)]
        let removed = {
            let StandScratchFile { _parent, file } = verified;
            remove_guarded_cleanup_file(file).is_ok()
        };
        #[cfg(not(windows))]
        let removed = fs::remove_file(&verified).is_ok();
        if !removed {
            return GuardedOutcome::Unknown {
                code: "workspace_scratch_delete_unknown".to_owned(),
                leave_guard_active: false,
            };
        }
    }

    #[cfg(windows)]
    drop(scratch_worktree);
    // Git owns reciprocal worktree metadata. Use its guarded, non-force
    // removal command after disposing of admitted scratch files by handle.
    let command = match timeout_at(
        deadline,
        Box::pin(git.prepare_stand_worktree_remove(&rec.preparation, &tip, deadline)),
    )
    .await
    {
        Ok(Ok(command)) => command,
        Ok(Err(error)) => {
            return if mutated {
                GuardedOutcome::Unknown {
                    code: error.code.as_str().to_owned(),
                    leave_guard_active: false,
                }
            } else {
                GuardedOutcome::Kept(error.code.as_str().to_owned())
            };
        }
        Err(_) => {
            return if mutated {
                GuardedOutcome::Unknown {
                    code: "unavailable".to_owned(),
                    leave_guard_active: false,
                }
            } else {
                GuardedOutcome::Kept("unavailable".to_owned())
            };
        }
    };

    if let Err(error) = Box::pin(run_prepared_stand_command(command, deadline)).await {
        return GuardedOutcome::Unknown {
            code: error.code.as_str().to_owned(),
            leave_guard_active: true,
        };
    }

    match timeout_at(
        deadline,
        Box::pin(git.inspect_removal(&rec.preparation, RemovalBranch::At(&tip))),
    )
    .await
    {
        Ok(WorkspaceRemovalOutcome::Removed { .. }) => GuardedOutcome::Removed,
        Ok(WorkspaceRemovalOutcome::Unknown { code, .. }) => GuardedOutcome::Unknown {
            code,
            leave_guard_active: false,
        },
        Ok(WorkspaceRemovalOutcome::Failed { code, .. }) => GuardedOutcome::Unknown {
            code,
            leave_guard_active: false,
        },
        Err(_) => GuardedOutcome::Unknown {
            code: "workspace_removal_unconfirmed".to_owned(),
            leave_guard_active: false,
        },
    }
}

fn task_workspace_markdown(rec: &StandWorkspaceRecord) -> Result<Option<Vec<u8>>> {
    let Some(custody) = rec.task_custody.as_ref() else {
        return Ok(None);
    };
    custody.scope.validate()?;
    let definition = custody.task_definition.as_ref().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task workspace has no frozen definition for metadata cleanup",
        )
    })?;
    definition.validate()?;
    if definition.project_id != custody.project_id || rec.preparation.project != custody.project_id
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task workspace definition does not match its frozen project",
        ));
    }
    crate::work_truth::render_task_definition(&custody.scope.task, custody.scope.rev, definition)
        .map(|text| Some(text.into_bytes()))
}

fn is_task_metadata_path(preparation: &WorkspacePreparation, candidate: &Path) -> bool {
    let expected = Path::new(&preparation.worktree_path)
        .join(".swarm")
        .join("task.md");
    workspace_path_key(&expected.to_string_lossy())
        == workspace_path_key(&candidate.to_string_lossy())
}

fn read_stand_scratch_file(file: &StandScratchFile) -> Result<Vec<u8>> {
    #[cfg(windows)]
    {
        let mut copy = file.file.try_clone().map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Task metadata file could not be read back",
            )
        })?;
        crate::platform::script_file::read(&mut copy)
    }
    #[cfg(not(windows))]
    {
        fs::read(file).map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Task metadata file could not be read back",
            )
        })
    }
}

fn task_workspace_custody_closed(workspace: &StandWorkspaceRecord) -> bool {
    let Some(custody) = workspace.task_custody.as_ref() else {
        return true;
    };
    !workspace.task_cleanup_pending
        && matches!(
            workspace.task_attempt_status,
            Some(eliot_core::AttemptStatus::Stopped | eliot_core::AttemptStatus::Parked)
        )
        && custody.stop_proof.is_some()
        && match custody.state.as_str() {
            "ready" => custody.ready,
            "removed" => true,
            _ => false,
        }
}

fn require_task_workspace_custody_closed(
    stand_root: &Path,
    workspaces: &[StandWorkspaceRecord],
) -> Result<()> {
    for workspace in workspaces {
        if task_workspace_custody_closed(workspace) {
            continue;
        }
        if offline_custody_process_free(workspace)? {
            continue;
        }
        return Err(unsettled_custody_error(stand_root, workspace));
    }
    Ok(())
}

/// Offline settlement for teardown-only paths, which all run with the stand
/// daemon proven dead. A terminal Attempt whose workspace reached a settled
/// state with no pending cleanup and no live recorded process cannot be
/// written anymore; the missing stop receipt alone must not retain the stand.
fn offline_custody_process_free(workspace: &StandWorkspaceRecord) -> Result<bool> {
    let Some(custody) = workspace.task_custody.as_ref() else {
        return Ok(true);
    };
    if workspace.task_cleanup_pending
        || !matches!(
            workspace.task_attempt_status,
            Some(eliot_core::AttemptStatus::Stopped | eliot_core::AttemptStatus::Parked)
        )
        || !matches!(
            (custody.state.as_str(), custody.ready),
            ("ready", true) | ("removed", _)
        )
    {
        return Ok(false);
    }
    // Missing process records are not proof that no writer exists: settle
    // only on positively dead recorded processes.
    let mut seen_identity = false;
    for identity in [&custody.workspace_process, &workspace.task_process_identity]
        .into_iter()
        .flatten()
    {
        seen_identity = true;
        match recorded_process_live(identity) {
            Ok(false) => {}
            // A live or unreadable process record keeps the fence; the error
            // path below names it precisely.
            Ok(true) | Err(_) => return Ok(false),
        }
    }
    Ok(seen_identity)
}

fn recorded_process_live(identity: &eliot_core::ProcessIdentity) -> Result<bool> {
    #[cfg(windows)]
    {
        eliot_client::platform::windows::recorded_process_alive(identity.pid, identity.start_time)
    }
    #[cfg(not(windows))]
    {
        eliot_client::platform::linux_process::recorded_process_alive(
            identity.pid,
            identity.start_time,
        )
    }
}

fn unsettled_custody_error(stand_root: &Path, workspace: &StandWorkspaceRecord) -> Error {
    let mut reasons = Vec::new();
    let mut live_pid = None;
    if let Some(custody) = workspace.task_custody.as_ref() {
        if workspace.task_cleanup_pending {
            reasons.push("cleanup still pending".to_owned());
        }
        match workspace.task_attempt_status {
            Some(eliot_core::AttemptStatus::Stopped | eliot_core::AttemptStatus::Parked) => {}
            other => reasons.push(format!("attempt status {other:?} is not terminal")),
        }
        match (custody.state.as_str(), custody.ready) {
            ("ready", true) | ("removed", _) => {}
            (state, _) => reasons.push(format!("workspace state {state} is not settled")),
        }
        let mut seen_identity = false;
        for identity in [&custody.workspace_process, &workspace.task_process_identity]
            .into_iter()
            .flatten()
        {
            seen_identity = true;
            match recorded_process_live(identity) {
                Ok(true) => {
                    live_pid = Some(identity.pid);
                    reasons.push(format!("recorded process {} is still alive", identity.pid));
                }
                Ok(false) => {}
                Err(error) => reasons.push(format!(
                    "recorded process {} liveness unknown: {}",
                    identity.pid, error.message
                )),
            }
        }
        if reasons.is_empty() {
            if seen_identity {
                reasons
                    .push("stop receipt missing while a writer may still be recorded".to_owned());
            } else {
                reasons.push("no recorded process identity proves the writer exited".to_owned());
            }
        }
    }
    let root = eliot_core::display_path(&stand_root.display().to_string());
    let recovery = match live_pid {
        Some(pid) => {
            let kill = if cfg!(windows) {
                format!("taskkill /PID {pid} /F")
            } else {
                format!("kill {pid}")
            };
            format!("stop that process with `{kill}`, then retry `swarm stand down \"{root}\"`")
        }
        None => format!(
            "restart the stand daemon to reconcile Task custody, then retry `swarm stand down \"{root}\"`"
        ),
    };
    let scope = workspace
        .task_custody
        .as_ref()
        .map(|custody| {
            format!(
                "task {} attempt {}",
                custody.scope.task, custody.scope.attempt_id
            )
        })
        .unwrap_or_else(|| "unscoped workspace".to_owned());
    Error::new(
        ErrorCode::StandCustodyUnsettled,
        format!(
            "stand workspace custody unsettled for {scope}: {}. {recovery}.",
            reasons.join("; ")
        ),
    )
}

fn unregistered_worktree() -> Error {
    Error::new(
        ErrorCode::UnregisteredWorktree,
        "stand Store worktree has no matching external creation record",
    )
}

fn verify_stand_stopped(
    stand_root: &Path,
    registration: &StandRegistration,
) -> Result<Option<u32>> {
    let daemon = daemon_info(stand_root)?;
    if let Some(info) = &daemon
        && daemon_alive(info)?
    {
        return Err(Error::new(
            ErrorCode::DaemonLockHeld,
            "a live stand daemon holds this directory",
        ));
    }
    if registration.removing_pid.is_some() {
        return Ok(registration.removing_pid.or(daemon.map(|info| info.pid)));
    }
    if daemon.is_none() && eliot_client::data_dir::read_only_stand_exists(stand_root)? {
        return Ok(None);
    }
    let Some(daemon) = daemon else {
        return Err(Error::new(
            ErrorCode::StandUnprovenExit,
            "stand lacks a clean exit record",
        ));
    };
    if eliot_client::last_daemon_phase(stand_root).as_deref() != Some("daemon.stopped") {
        return Err(Error::new(
            ErrorCode::StandUnprovenExit,
            "stand exited without a clean shutdown record",
        ));
    }
    Ok(Some(daemon.pid))
}

/// Recover the artifact metadata only when this daemon issued the registry
/// binding and the same stand still occupies the directory.
pub(crate) fn owned_stand_artifact_times(
    daemon_data_root: &Path,
    stand_root: &Path,
    expected_identity: &str,
) -> Result<Option<(i64, i64)>> {
    if crate::platform::script_file::Directory::open(stand_root)?
        .file(STAND_MARKER)
        .is_err()
    {
        return Ok(None);
    }
    let registry = stand_registry(false)?;
    ensure_registry_is_external(stand_root, &registry)?;
    let reg_name = registry_name(stand_root);
    let registration = read_stand_registration(&registry, &reg_name, stand_root)?;
    if registration.root_identity.as_deref() != Some(expected_identity)
        || registration
            .parent_data_dir
            .as_ref()
            .is_none_or(|parent| !data_dirs_match(parent, daemon_data_root))
    {
        return Ok(None);
    }
    verify_stand_marker(stand_root, &registration)?;
    verify_stand_target(stand_root, &registration)?;
    Ok(registration
        .marker
        .created_at
        .zip(registration.marker.expires_at))
}

fn require_stand_cleanup_custody_closed(stand_root: &Path) -> Result<()> {
    if eliot_client::data_dir::read_only_stand_exists(stand_root)? {
        return Ok(());
    }
    let store_path = stand_root.join("eliot.db");
    reject_links(&store_path)?;
    let store = Store::open_read_only(&store_path)?;
    let unsettled = || {
        Error::new(
            ErrorCode::StandCustodyUnsettled,
            "stand has live custody or unresolved work",
        )
    };
    if store.stand_has_unsettled_cleanup_work()? {
        return Err(unsettled());
    }
    // Foreign workspace rows belong to the source Store. The stand never acts on them.
    let (workspaces, _) = load_stand_workspaces(stand_root, &store_path)?;
    require_task_workspace_custody_closed(stand_root, &workspaces)?;
    if workspaces
        .iter()
        .any(|entry| entry.preparation.phase == eliot_core::WorkspacePhase::Unknown)
    {
        return Err(unsettled());
    }
    for workspace in workspaces {
        if workspace.preparation.phase != eliot_core::WorkspacePhase::Removed
            && !is_external_repo(stand_root, &workspace.preparation.repo_common_dir)?
        {
            return Err(Error::new(
                ErrorCode::StandWorkspaceRetained,
                "stand still owns an internal managed worktree",
            ));
        }
    }
    Ok(())
}

async fn require_empty_stand_scratch(stand_root: &Path) -> Result<Option<Directory>> {
    if eliot_client::data_dir::read_only_stand_exists(stand_root)? {
        return Ok(None);
    }
    let scratch = stand_root.join("repo");
    check_directory_chain(&scratch)?;
    reject_links(&scratch.join(".git"))?;
    let git = Directory::open(&scratch.join(".git"))?;
    let probe = GitProbe::new()?;
    let deadline = Instant::now() + Duration::from_secs(5);
    for (args, expected) in [
        (
            &[
                "status",
                "--porcelain=v1",
                "--untracked-files=all",
                "--ignored=matching",
            ][..],
            "",
        ),
        (
            &["rev-list", "--all", "--reflog", "--count", "HEAD"][..],
            "1",
        ),
        (&["ls-tree", "-r", "HEAD"][..], ""),
    ] {
        let result = probe.workspace_command(&scratch, args, deadline).await?;
        if result.code != 0 || String::from_utf8_lossy(&result.stdout).trim() != expected {
            return Err(Error::new(
                ErrorCode::StandScratchRetained,
                "stand scratch contains changes or retained commits",
            ));
        }
    }
    Ok(Some(git))
}

pub(crate) async fn plan_stand_artifact(
    daemon_data_root: &Path,
    stand_root: &Path,
    expected_identity: &str,
    measure: bool,
) -> Result<u64> {
    if directory_identity(stand_root)? != expected_identity {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "stand directory identity changed",
        ));
    }
    check_directory_chain(stand_root)?;
    check_nested_roots(stand_root)?;
    let registry = stand_registry(false)?;
    ensure_registry_is_external(stand_root, &registry)?;
    let reg_name = registry_name(stand_root);
    let registration = read_stand_registration(&registry, &reg_name, stand_root)?;
    verify_stand_marker(stand_root, &registration)?;
    refuse_parent_root(daemon_data_root, stand_root)?;
    verify_stand_target(stand_root, &registration)?;
    let _ = verify_stand_stopped(stand_root, &registration)?;
    require_stand_cleanup_custody_closed(stand_root)?;
    require_empty_stand_scratch(stand_root).await?;
    Box::pin(plan_external_git(
        stand_root,
        &registry,
        &reg_name,
        &registration,
    ))
    .await?;
    if measure {
        stand_tree_bytes(stand_root)
    } else {
        Ok(0)
    }
}

pub(crate) async fn apply_stand_artifact(
    daemon_data_root: &Path,
    owned_path: CleanupPath,
    expected_identity: &str,
) -> Result<u64> {
    if !cfg!(windows) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "handle deletion is unavailable on this platform",
        ));
    }
    let stand_root = owned_path.path();
    check_directory_chain(stand_root)?;
    check_nested_roots(stand_root)?;
    let registry = stand_registry(false)?;
    ensure_registry_is_external(stand_root, &registry)?;
    let reg_name = registry_name(stand_root);
    let transition = lock_transition(stand_root)?;
    let removal = lock_stand_removal(stand_root)?;
    let mut registration = read_stand_registration(&registry, &reg_name, stand_root)?;
    verify_stand_marker(stand_root, &registration)?;
    refuse_parent_root(daemon_data_root, stand_root)?;
    verify_stand_target(stand_root, &registration)?;
    let pid = verify_stand_stopped(stand_root, &registration)?.unwrap_or_default();
    let offline = removal.lock_offline()?;
    check_directory_chain(stand_root)?;
    owned_path.require_identity(expected_identity)?;
    registration = read_stand_registration(&registry, &reg_name, stand_root)?;
    verify_stand_marker(stand_root, &registration)?;
    verify_stand_target(stand_root, &registration)?;
    check_nested_roots(stand_root)?;
    if let Some(info) = daemon_info(stand_root)?
        && ((registration.removing_pid.is_none() && info.pid != pid) || daemon_alive(&info)?)
    {
        return Err(Error::new(
            ErrorCode::DaemonLockHeld,
            "stand daemon state changed before removal",
        ));
    }
    require_stand_cleanup_custody_closed(stand_root)?;
    let scratch_git = require_empty_stand_scratch(stand_root).await?;
    let bytes = stand_tree_bytes(stand_root)?;
    Box::pin(plan_external_git(
        stand_root,
        &registry,
        &reg_name,
        &registration,
    ))
    .await?;
    let report = Box::pin(cleanup_stand_external_git_with_policy(
        stand_root,
        &registry,
        &reg_name,
        &mut registration,
        true,
    ))
    .await?;
    if report.has_retained_or_unknown() {
        let (code, detail) = report.first_blocker_reason();
        return Err(Error::new(code, detail));
    }
    let pinned = pinned_stand_root(stand_root, &registration)?;
    if pinned.identity() != expected_identity {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "stand directory identity changed",
        ));
    }
    let scratch_identity = scratch_git.as_ref().map(Directory::identity).transpose()?;
    registration.removing_pid = Some(pid);
    write_stand_registration(&registry, &reg_name, &registration)?;
    drop(scratch_git);
    drop(owned_path);
    tokio::task::spawn_blocking(move || {
        let _transition = transition;
        let _removal = removal;
        cleanup_stand_chats(&pinned.root, &registry, &reg_name, &mut registration)?;
        remove_pinned_offline_stand_root(pinned, offline, scratch_identity.as_deref())?;
        remove_stand_registration(&registry, &reg_name)
    })
    .await
    .map_err(|_| Error::new(ErrorCode::Unknown, "stand deletion worker did not settle"))??;
    Ok(bytes)
}

/// Parent cleanup never treats its own data root as a stand.
fn refuse_parent_root(daemon_data_root: &Path, stand_root: &Path) -> Result<()> {
    if data_dirs_match(daemon_data_root, stand_root)
        || fs::canonicalize(daemon_data_root)
            .ok()
            .zip(fs::canonicalize(stand_root).ok())
            .is_some_and(|(left, right)| data_dirs_match(&left, &right))
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "parent cleanup cannot treat its own data root as a stand",
        ));
    }
    Ok(())
}

pub fn stand_now_ms() -> i64 {
    now_ms()
}
