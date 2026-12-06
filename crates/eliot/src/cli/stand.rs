//! Own the directories, expiry, registration, and processes of fresh private stands.

use super::operator::{start_owned_stand, stop_and_drain_stand, verify_stand_daemon_exit};
use super::support::{Failure, print_value};
use eliot_client::{daemon_alive, daemon_info};
use eliot_core::ErrorCode;
use eliot_core::api::discovery::{IdentityRequest, IdentityResponse};
use eliot_core::api::{
    ArtifactKind, ArtifactRegisterRequest, ArtifactView, DEFAULT_STAND_TTL_MS,
    SWARM_STAND_ARTIFACT_PURPOSE,
};
use eliot_daemon::operator::{
    PinnedStandRoot, STAND_MARKER, StandExternalCleanupReport, StandMarker, StandRegistration,
    StandRegistryScan, UnusableStandRegistration, add_former_registrations, check_directory_chain,
    check_nested_roots, cleanup_stand_chats, cleanup_stand_external_git, create_stand_root,
    data_dirs_match, ensure_registry_is_external, inherited_agent_parent_data_dir,
    list_stand_registrations, locate_stand_registration, lock_stand_removal, lock_transition,
    parse_stand_ttl_ms, read_stand_registration, registry_name, remove_offline_stand_root,
    remove_stand_registration, settle_former_registration, stand_base, stand_now_ms,
    stand_registry, verify_stand_marker, verify_stand_target, verify_unpublished_stand,
    write_stand_registration,
};
use serde_json::{Value, json};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

const MAX_PROFILE_BYTES: u64 = 1024 * 1024;
const MAX_SETTINGS_BYTES: u64 = 128 * 1024;

pub(crate) async fn up(
    root: Option<PathBuf>,
    settings: Option<PathBuf>,
    profile: Vec<String>,
    read_only_copy: Option<PathBuf>,
    binary: Option<PathBuf>,
    ttl: Option<String>,
    json_output: bool,
) -> Result<u8, Failure> {
    if read_only_copy.is_some() {
        eliot_daemon::operator::require_local_store_owner("stand copy")
            .map_err(Failure::for_mutation)?;
    }
    if read_only_copy.is_some() && (settings.is_some() || !profile.is_empty() || binary.is_some()) {
        return Err(Failure::new(
            2,
            "--read-only-copy cannot be combined with --settings, --profile or --binary",
        ));
    }
    let profiles = if read_only_copy.is_none() {
        select_profiles(settings.as_deref(), &profile)?
    } else {
        None
    };
    let ttl_ms = match ttl.as_deref() {
        Some(value) => parse_stand_ttl_ms(value).map_err(Failure::for_read)?,
        None => DEFAULT_STAND_TTL_MS,
    };
    let registry = stand_registry(true).map_err(Failure::for_read)?;
    let agent_parent = inherited_agent_parent_data_dir();
    let artifact_root = std::env::var_os("ELIOT_ARTIFACT_ROOT")
        .filter(|val| !val.is_empty())
        .map(PathBuf::from);
    let root = match root {
        Some(path) => path,
        None if agent_parent.is_some()
            && std::env::var_os("SWARM_STANDS_ROOT").is_none_or(|val| val.is_empty())
            && artifact_root.is_some() =>
        {
            artifact_root
                .as_ref()
                .expect("checked is_some")
                .join(format!("swarm-stand-{}", ulid::Ulid::generate()))
        }
        None => stand_base(true)
            .map_err(Failure::for_read)?
            .join(format!("swarm-stand-{}", ulid::Ulid::generate())),
    };
    let root =
        std::path::absolute(root).map_err(|error| io_failure("resolve stand path", error))?;
    let parent = root
        .parent()
        .ok_or_else(|| Failure::new(2, "stand path has no parent directory"))?;
    let name = root
        .file_name()
        .ok_or_else(|| Failure::new(2, "stand path has no directory name"))?;
    check_directory_chain(parent).map_err(Failure::for_read)?;
    let parent = parent
        .canonicalize()
        .map_err(|error| io_failure("resolve stand parent", error))?;
    let allowed_agent_lock_ancestor = check_allowed_agent_parent_ancestor(
        &parent,
        agent_parent.as_deref(),
        artifact_root.as_deref(),
    )?;
    for ancestor in parent.ancestors() {
        if ancestor.join(STAND_MARKER).exists() {
            return Err(Failure::new(
                2,
                "a stand must be outside existing stand directories",
            ));
        }
        if ancestor.join("daemon.lock").exists()
            && allowed_agent_lock_ancestor
                .as_ref()
                .is_none_or(|allowed| !data_dirs_match(ancestor, allowed))
        {
            return Err(Failure::new(
                2,
                "a stand must be outside existing daemon data directories",
            ));
        }
    }
    let root = parent.join(name);
    ensure_registry_is_external(&root, &registry).map_err(Failure::for_read)?;
    let reg_name = registry_name(&root);
    if registry.join(&reg_name).exists() {
        return Err(Failure::new(2, "this path has a prior stand registration"));
    }
    let binary = if read_only_copy.is_none() {
        let binary = match binary {
            Some(binary) => binary,
            None => std::env::current_exe().map_err(|error| io_failure("locate Swarm", error))?,
        }
        .canonicalize()
        .map_err(|error| io_failure("resolve stand binary", error))?;
        if !binary.is_file() {
            return Err(Failure::new(2, "stand binary must be a file"));
        }
        Some(binary)
    } else {
        None
    };
    let read_only_source = read_only_copy
        .map(|source| {
            std::path::absolute(&source)
                .map_err(|error| io_failure("resolve Store copy source", error))?
                .canonicalize()
                .map_err(|error| io_failure("resolve Store copy source", error))
        })
        .transpose()?;

    create_stand_root(&root).map_err(Failure::for_read)?;
    let root = root
        .canonicalize()
        .map_err(|error| io_failure("resolve created stand", error))?;
    // Hold the directory just created and every ancestor by handle until the
    // stand is fully created (for a live stand, until the daemon's owner
    // token is bound): none of them can be renamed or swapped
    // for a junction meanwhile. Every later owner operation requires this
    // exact directory identity.
    let pinned_root = PinnedStandRoot::open(&root).map_err(Failure::for_read)?;
    let root_identity = pinned_root.identity().to_owned();
    let workspace = root.join("repo");
    let preparation = match read_only_source.clone() {
        Some(source) => {
            let destination = root.clone();
            tokio::task::spawn_blocking(move || {
                eliot_daemon::operator::copy_stand_read_only(&source, &destination)
            })
            .await
            .map_err(|error| Failure::new(4, format!("Store copy worker failed: {error}")))
            .and_then(|result| result.map_err(Failure::for_read))
        }
        None => prepare(&root, &workspace, profiles).await,
    };
    if let Err(failure) = preparation {
        pinned_root.discard_unstarted().map_err(|error| {
            io_failure(
                &format!(
                    "{}; remove incomplete stand {}",
                    failure.message,
                    root.display()
                ),
                error,
            )
        })?;
        return Err(failure);
    }
    let _transition = lock_transition(&root).map_err(Failure::for_read)?;
    let created_at = stand_now_ms();
    let expires_at = created_at
        .checked_add(ttl_ms)
        .ok_or_else(|| Failure::new(2, "stand expiry overflows epoch timestamp"))?;
    let mut registration = StandRegistration {
        marker: StandMarker {
            format: 2,
            root: root.clone(),
            token: format!("{}{}", ulid::Ulid::generate(), ulid::Ulid::generate()),
            created_at: Some(created_at),
            expires_at: Some(expires_at),
        },
        removing_pid: None,
        artifact_id: None,
        // The issuing daemon is persisted at creation; later checks never
        // read it from inherited environment.
        parent_data_dir: agent_parent.clone(),
        owner_token_sha256: None,
        root_identity: Some(root_identity),
        pending_write_guard: None,
        pending_chat_cleanup: None,
        settled_external_worktrees: Vec::new(),
        settled_external_branches: Vec::new(),
    };
    let mut marker = File::create_new(root.join(STAND_MARKER))
        .map_err(|error| io_failure("create stand marker", error))?;
    let bytes = serde_json::to_vec(&registration.marker)
        .map_err(|_| Failure::new(1, "encode stand marker"))?;
    marker
        .write_all(&bytes)
        .and_then(|()| marker.sync_all())
        .map_err(|error| io_failure("write stand marker", error))?;
    // Close the marker before later steps read it through the pinned root.
    drop(marker);
    write_stand_registration(&registry, &reg_name, &registration).map_err(Failure::for_read)?;
    // A read-only copy mints no owner token, so there is nothing to bind:
    // `verify_stand_target` accepts the offline copy on its marker, registry
    // and directory identity alone.

    if let Some(parent_dir) = agent_parent.as_ref()
        && artifact_root
            .as_ref()
            .and_then(|path| path.canonicalize().ok())
            .is_some_and(|art_root| root.starts_with(&art_root))
    {
        let request = ArtifactRegisterRequest {
            id: ulid::Ulid::generate().to_string(),
            path: root.to_string_lossy().into_owned(),
            kind: ArtifactKind::DataDir,
            purpose: SWARM_STAND_ARTIFACT_PURPOSE.to_owned(),
            expires_at: Some(expires_at),
        };
        let registered = crate::cli::support::call_typed::<_, ArtifactView>(
            parent_dir,
            "artifact.register",
            &request,
        )
        .await;
        match registered {
            Ok(view) => {
                registration.artifact_id = Some(view.id);
                write_stand_registration(&registry, &reg_name, &registration)
                    .map_err(Failure::for_read)?;
            }
            Err(error) => {
                drop(_transition);
                let _ = remove_stand_registration(&registry, &reg_name);
                let _ = pinned_root.discard_unstarted();
                return Err(Failure::for_mutation(error));
            }
        }
    }

    let pid = if let Some(binary) = binary.as_deref() {
        // Pass the display path (without Windows \\?\ prefix) so stand worktrees can freeze cleanly.
        let daemon_root = PathBuf::from(display(&root));
        Some(
            start_owned_stand(&daemon_root, binary)
                .await
                .map_err(|mut failure| {
                    failure.message =
                        format!("{}; stand retained at {}", failure.message, display(&root));
                    failure
                })?,
        )
    } else {
        None
    };
    // All stand creation work is complete; release the creation pin.
    drop(pinned_root);
    let data_dir = display(&root);
    let workspace = display(&workspace);
    if json_output {
        print_value(
            &json!({
                "state": if read_only_source.is_some() { "read_only_copy" } else { "ready" },
                "data_dir": data_dir,
                "workspace": if read_only_source.is_some() { None } else { Some(workspace) },
                "pid": pid,
                "read_only": read_only_source.is_some(),
                "created_at": created_at,
                "expires_at": expires_at,
                "artifact_id": registration.artifact_id,
            }),
            true,
        );
    } else {
        outln!("{data_dir}");
    }
    Ok(0)
}

fn check_allowed_agent_parent_ancestor(
    canonical_stand_parent: &Path,
    agent_parent: Option<&Path>,
    artifact_root: Option<&Path>,
) -> Result<Option<PathBuf>, Failure> {
    let (Some(agent_parent), Some(artifact_root)) = (agent_parent, artifact_root) else {
        return Ok(None);
    };
    let Ok(canonical_agent_parent) = agent_parent.canonicalize() else {
        return Ok(None);
    };
    let Ok(canonical_artifact_root) = artifact_root.canonicalize() else {
        return Ok(None);
    };
    if !canonical_stand_parent.starts_with(&canonical_artifact_root) {
        return Ok(None);
    }
    // No nested daemon.lock is allowed anywhere inside ELIOT_ARTIFACT_ROOT itself.
    if canonical_stand_parent
        .ancestors()
        .take_while(|ancestor| *ancestor != canonical_artifact_root)
        .any(|ancestor| ancestor.join("daemon.lock").exists())
        || canonical_artifact_root.join("daemon.lock").exists()
    {
        return Err(Failure::new(
            2,
            "a stand inside ELIOT_ARTIFACT_ROOT must not sit inside another daemon lock",
        ));
    }
    Ok(Some(canonical_agent_parent))
}

struct DownOutcome {
    state: &'static str,
    data_dir: String,
    daemon_pid: Option<u32>,
    force_blocker: Option<String>,
    cleanup: StandExternalCleanupReport,
    /// What happened to a former-location registration, and its path.
    former_registration: Option<(String, String)>,
}

fn read_only_copy_store(root: &Path) -> Result<bool, Failure> {
    let path = root.join(eliot_client::data_dir::READ_ONLY_STAND_STORE);
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_file() => Ok(true),
        Ok(_) => Err(Failure::new(
            4,
            "read-only Store copy marker is not a regular file; files retained",
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_failure("inspect read-only Store copy", error)),
    }
}

fn former_value(former: Option<&(String, String)>) -> Value {
    former.map_or(
        Value::Null,
        |(action, path)| json!({ "action": action, "path": path }),
    )
}

fn print_former(former: Option<&(String, String)>) {
    if let Some((action, path)) = former {
        outln!("  former-location registration {path}: {action}");
    }
}

pub(crate) async fn down(path: PathBuf, json_output: bool) -> Result<u8, Failure> {
    let agent = stand_removal_agent().await?;
    let outcome = tokio::spawn(async move { Box::pin(down_inner(&path, agent.as_ref())).await })
        .await
        .map_err(|error| Failure::new(1, format!("stand teardown task failed: {error}")))??;
    let payload = json!({
        "state": outcome.state,
        "data_dir": outcome.data_dir,
        "daemon_pid": outcome.daemon_pid,
        "force_blocker": outcome.force_blocker,
        "external_worktrees": outcome.cleanup.worktrees,
        "external_branches": outcome.cleanup.branches,
        "unusable_records": outcome.cleanup.unusable_records,
        "skipped_foreign_workspaces": outcome.cleanup.skipped_foreign_workspaces,
        "former_registration": former_value(outcome.former_registration.as_ref()),
    });
    if json_output {
        print_value(&payload, true);
    } else if outcome.state == "removed" {
        if let Some(blocker) = &outcome.force_blocker {
            diag!("Forced shutdown after graceful drain failed: {blocker}");
        }
        if let Some(pid) = outcome.daemon_pid {
            outln!(
                "Removed {} after daemon PID {} and its owned processes exited",
                outcome.data_dir,
                pid
            );
        } else {
            outln!("Removed offline stand {}", outcome.data_dir);
        }
        print_former(outcome.former_registration.as_ref());
        print_external_summary(&outcome.cleanup);
    } else {
        if let Some(blocker) = &outcome.force_blocker {
            diag!("Forced shutdown after graceful drain failed: {blocker}");
        }
        match outcome.daemon_pid {
            Some(pid) => diag!(
                "Retained {} (daemon PID {} stopped) because one or more external Git resources or creation records were kept or unknown:",
                outcome.data_dir,
                pid
            ),
            None => diag!(
                "Retained offline stand {} because one or more creation records were kept or unknown:",
                outcome.data_dir
            ),
        }
        print_former(outcome.former_registration.as_ref());
        print_external_summary(&outcome.cleanup);
        for message in &outcome.cleanup.unusable_records {
            outln!("  {message}");
        }
        diag!(
            "Clean, merge or repair kept items, then retry: swarm stand down \"{}\"",
            outcome.data_dir
        );
    }
    Ok(if outcome.state == "removed" { 0 } else { 4 })
}

async fn down_inner(
    path: &Path,
    agent: Option<&StandRemovalAgent>,
) -> Result<DownOutcome, Failure> {
    let path =
        std::path::absolute(path).map_err(|error| io_failure("resolve stand path", error))?;
    let parent = path
        .parent()
        .ok_or_else(|| Failure::new(2, "stand path has no parent"))?;
    check_directory_chain(parent).map_err(Failure::for_read)?;
    let name = path
        .file_name()
        .ok_or_else(|| Failure::new(2, "stand path has no name"))?;
    let root = parent
        .canonicalize()
        .map_err(|error| io_failure("resolve stand parent", error))?
        .join(name);
    let reg_name = registry_name(&root);
    let located = locate_stand_registration(&root).map_err(Failure::for_read)?;
    ensure_registry_is_external(&root, &located.registry).map_err(Failure::for_read)?;
    let removal = lock_stand_removal(&root).map_err(Failure::for_read)?;
    let mut record = located.record.clone();
    require_stand_registrant(agent, &record)?;
    let finish_removed = |record: &StandRegistration| -> Result<DownOutcome, Failure> {
        record
            .require_chat_cleanup_settled()
            .map_err(Failure::for_read)?;
        remove_stand_registration(&located.registry, &reg_name).map_err(Failure::for_read)?;
        Ok(DownOutcome {
            state: "removed",
            data_dir: display(&root),
            daemon_pid: record.removing_pid.filter(|pid| *pid != 0),
            force_blocker: None,
            cleanup: StandExternalCleanupReport::default(),
            former_registration: located.former.then(|| {
                (
                    "removed".to_owned(),
                    located.registry.join(&reg_name).display().to_string(),
                )
            }),
        })
    };
    match fs::symlink_metadata(&root) {
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound && record.removing_pid.is_some() =>
        {
            return finish_removed(&record);
        }
        Err(error) => return Err(io_failure("inspect stand root", error)),
        Ok(_) => {}
    }
    check_directory_chain(&root).map_err(Failure::for_read)?;
    verify_stand_marker(&root, &record).map_err(Failure::for_read)?;
    verify_stand_cleanup_target(&root, &record, agent.is_none())?;
    let _transition = lock_transition(&root).map_err(Failure::for_read)?;
    record =
        read_stand_registration(&located.registry, &reg_name, &root).map_err(Failure::for_read)?;
    require_stand_registrant(agent, &record)?;
    verify_stand_marker(&root, &record).map_err(Failure::for_read)?;
    let unpublished = verify_stand_cleanup_target(&root, &record, agent.is_none())?;
    #[cfg(windows)]
    if eliot_daemon::operator::resume_empty_stand_removal(&root, &record)
        .map_err(Failure::for_read)?
    {
        return finish_removed(&record);
    }
    let read_only_copy = read_only_copy_store(&root)? || record.removing_pid == Some(0);
    if read_only_copy && record.removing_pid.is_some_and(|pid| pid != 0) {
        return Err(Failure::new(
            4,
            "read-only Store copy has an unexpected daemon removal record",
        ));
    }
    check_nested_roots(&root).map_err(Failure::for_read)?;
    let (daemon_pid, force_blocker) = if read_only_copy || unpublished {
        (None, None)
    } else {
        let (pid, blocker) = match record.removing_pid {
            Some(pid) => (pid, None),
            None => prove_stand_exit(&root).await?,
        };
        (Some(pid), blocker)
    };
    let offline = removal.lock_offline().map_err(Failure::for_read)?;
    verify_stand_marker(&root, &record).map_err(Failure::for_read)?;
    verify_stand_cleanup_target(&root, &record, agent.is_none())?;
    let current_daemon = daemon_info(&root).map_err(Failure::for_read)?;
    if read_only_copy || unpublished {
        if current_daemon.is_some() {
            return Err(Failure::new(
                4,
                "offline stand has a daemon process record; files retained",
            ));
        }
    } else if let Some(info) = current_daemon
        && ((record.removing_pid.is_none() && Some(info.pid) != daemon_pid)
            || daemon_alive(&info).map_err(Failure::for_read)?)
    {
        return Err(Failure::new(
            4,
            "stand daemon identity changed; files retained",
        ));
    }
    // The old daemon has exited and the offline lock is held: it can no
    // longer add a record, so a former-location registration moves now.
    let settled =
        settle_former_registration(&root, &located, &record).map_err(Failure::for_read)?;
    let registry = settled.registry;
    let former_registration = settled.former;
    let cleanup = if read_only_copy {
        StandExternalCleanupReport::default()
    } else {
        Box::pin(cleanup_stand_external_git(
            &root,
            &registry,
            &reg_name,
            &mut record,
        ))
        .await
        .map_err(Failure::for_mutation)?
    };
    let state = if cleanup.has_retained_or_unknown() {
        "retained"
    } else {
        record.removing_pid = Some(daemon_pid.unwrap_or_default());
        write_stand_registration(&registry, &reg_name, &record).map_err(Failure::for_read)?;
        if !read_only_copy && !unpublished {
            cleanup_stand_chats(&root, &registry, &reg_name, &mut record)
                .map_err(Failure::for_mutation)?;
        }
        remove_offline_stand_root(&root, offline).map_err(Failure::for_read)?;
        remove_stand_registration(&registry, &reg_name).map_err(Failure::for_read)?;
        "removed"
    };
    Ok(DownOutcome {
        state,
        data_dir: display(&root),
        daemon_pid,
        force_blocker,
        cleanup,
        former_registration,
    })
}

fn verify_stand_cleanup_target(
    root: &Path,
    record: &StandRegistration,
    owner: bool,
) -> Result<bool, Failure> {
    match verify_stand_target(root, record) {
        Ok(_) => Ok(false),
        Err(error) => {
            if verify_unpublished_stand(root, record).map_err(Failure::for_read)? {
                Ok(true)
            } else if owner && verify_dead_unbound_stand(root, record).map_err(Failure::for_read)? {
                // Stands registered before owner bindings carry no secret to
                // compare. The Owner may still tear one down once it is
                // provably dead and file-free; downstream custody checks and
                // removal errors apply unchanged.
                Ok(false)
            } else {
                Err(Failure::for_read(error))
            }
        }
    }
}

/// Prove an unbound stand is dead with no process holding its live files, so
/// Owner teardown can proceed down the normal published path. Returns false
/// for bound stands (the original binding error stands) and fails precisely
/// when the stand is alive or a file is held.
fn verify_dead_unbound_stand(root: &Path, record: &StandRegistration) -> eliot_core::Result<bool> {
    if record.owner_token_sha256.is_some() {
        return Ok(false);
    }
    let Some(info) = eliot_client::daemon_info(root)? else {
        // No daemon record at all is the unpublished case, handled before this.
        return Ok(false);
    };
    if eliot_client::daemon_alive(&info).unwrap_or(true) {
        return Err(eliot_core::Error::new(
            eliot_core::ErrorCode::NotAllowed,
            format!(
                "stand daemon PID {} is still alive; stop it before tearing down this unbound stand",
                info.pid
            ),
        ));
    }
    if eliot_client::daemon_info(root)? != Some(info) {
        return Err(eliot_core::Error::new(
            eliot_core::ErrorCode::NotAllowed,
            "stand daemon record changed during teardown; retry stand down",
        ));
    }
    stand_live_files_free(root)?;
    Ok(true)
}

/// Fail precisely when any process holds one of the stand's live files.
/// Windows sharing enforcement makes this exact; on unix an unreadable
/// /proc entry is skipped and removal errors remain the backstop.
fn stand_live_files_free(root: &Path) -> eliot_core::Result<()> {
    for name in [
        "eliot.db",
        "eliot.db-wal",
        "eliot.db-shm",
        "daemon.log",
        "control.log",
    ] {
        let path = root.join(name);
        if fs::symlink_metadata(&path).is_err() {
            continue;
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            if let Err(error) = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .share_mode(0)
                .open(&path)
            {
                return Err(eliot_core::Error::new(
                    eliot_core::ErrorCode::PlatformIo,
                    format!(
                        "stand file {} is held by another process ({}); stop it and retry stand down",
                        path.display(),
                        error
                    ),
                ));
            }
        }
        #[cfg(unix)]
        {
            match stand_file_holder(&path) {
                HolderScan::NoneFound => {}
                HolderScan::Holder(pid) => {
                    return Err(eliot_core::Error::new(
                        eliot_core::ErrorCode::PlatformIo,
                        format!(
                            "stand file {} is held by PID {pid}; stop it and retry stand down",
                            path.display()
                        ),
                    ));
                }
                HolderScan::Unknown => {
                    return Err(eliot_core::Error::new(
                        eliot_core::ErrorCode::PlatformIo,
                        format!(
                            "stand file {} cannot be proven free (unreadable process); stop holders and retry stand down",
                            path.display()
                        ),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Outcome of the holder scan: a definite holder, a definite absence, or an
/// unscannable process that keeps the fence up.
#[cfg(unix)]
enum HolderScan {
    Holder(u32),
    NoneFound,
    Unknown,
}

#[cfg(unix)]
fn stand_file_holder(path: &Path) -> HolderScan {
    use std::io::ErrorKind;
    use std::os::unix::fs::MetadataExt;
    // Stand writers run as the stand owner, so only same-user processes are
    // in scope: other users' file descriptors are unreadable by design and
    // their owners never write stand files.
    let owner = match fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status.lines().find_map(|line| {
                line.strip_prefix("Uid:")
                    .and_then(|ids| ids.split_whitespace().next()?.parse::<u32>().ok())
            })
        }) {
        Some(owner) => owner,
        None => return HolderScan::Unknown,
    };
    let target = path.to_string_lossy().into_owned();
    let Ok(proc) = fs::read_dir("/proc") else {
        return HolderScan::Unknown;
    };
    for entry in proc.flatten() {
        // Non-PID entries (sys, net, self, ...) are not processes: skip.
        let Ok(pid): Result<u32, _> = entry.file_name().to_string_lossy().parse() else {
            continue;
        };
        match entry.metadata() {
            Ok(meta) if meta.uid() != owner => continue,
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(_) => return HolderScan::Unknown,
            Ok(_) => {}
        }
        let fds = match fs::read_dir(entry.path().join("fd")) {
            Ok(fds) => fds,
            // Vanished mid-walk: the process exited, nothing to check.
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(_) => {
                // Zombies and dead processes keep an unreadable fd dir but
                // hold no files; anything else keeps the fence up.
                if process_reaped(&entry.path()) {
                    continue;
                }
                return HolderScan::Unknown;
            }
        };
        for fd in fds.flatten() {
            if fs::read_link(fd.path())
                .is_ok_and(|link| link.to_string_lossy().starts_with(target.as_str()))
            {
                return HolderScan::Holder(pid);
            }
        }
    }
    HolderScan::NoneFound
}

/// True only when the kernel reports the process reaped (zombie or dead).
/// Any unreadable state fails closed to false.
#[cfg(unix)]
fn process_reaped(proc_pid: &Path) -> bool {
    fs::read_to_string(proc_pid.join("stat"))
        .ok()
        .and_then(|stat| {
            stat.rsplit_once(')')
                .and_then(|(_, rest)| rest.split_whitespace().next())
                .map(|state| state == "Z" || state == "X" || state == "x")
        })
        .unwrap_or(false)
}

fn scan_registry() -> Result<StandRegistryScan, Failure> {
    let mut scan = match stand_registry(false) {
        Ok(registry) => list_stand_registrations(&registry).map_err(Failure::for_read)?,
        Err(error) if error.code == ErrorCode::NotFound => StandRegistryScan::default(),
        Err(error) => return Err(Failure::for_read(error)),
    };
    add_former_registrations(&mut scan);
    Ok(scan)
}

fn print_unusable(unusable: &[UnusableStandRegistration]) {
    for item in unusable {
        outln!("{} | unusable: {}", item.registry_path, item.detail);
    }
}

pub(crate) async fn list(json_output: bool) -> Result<u8, Failure> {
    let StandRegistryScan { entries, unusable } = scan_registry()?;
    let now = stand_now_ms();
    let mut stands = Vec::with_capacity(entries.len());
    for entry in entries {
        let root = &entry.registration.marker.root;
        let exists = fs::symlink_metadata(root).is_ok();
        let (alive, pid) = match daemon_info(root) {
            Ok(Some(info)) => (daemon_alive(&info).unwrap_or(false), Some(info.pid)),
            _ => (false, None),
        };
        let expired = entry
            .registration
            .marker
            .expires_at
            .is_some_and(|exp| now >= exp);
        stands.push(json!({
            "data_dir": display(root),
            "exists": exists,
            "alive": alive,
            "pid": pid,
            "created_at": entry.registration.marker.created_at,
            "expires_at": entry.registration.marker.expires_at,
            "expired": expired,
            "artifact_id": entry.registration.artifact_id,
            "removing_pid": entry.registration.removing_pid,
            "former_registry": entry.former_path,
        }));
    }
    let payload = json!({ "stands": stands, "unusable": unusable });
    if json_output {
        print_value(&payload, true);
    } else if stands.is_empty() && unusable.is_empty() {
        outln!("No registered stands.");
    } else {
        for item in &stands {
            outln!(
                "{} | alive={} | expired={} | expires_at={}{}",
                item["data_dir"].as_str().unwrap_or(""),
                item["alive"].as_bool().unwrap_or(false),
                item["expired"].as_bool().unwrap_or(false),
                item["expires_at"]
                    .as_i64()
                    .map_or_else(|| "none".to_owned(), |v| v.to_string()),
                item["former_registry"]
                    .as_str()
                    .map_or_else(String::new, |path| format!(" | former_registry={path}")),
            );
        }
        print_unusable(&unusable);
    }
    Ok(0)
}

#[derive(Clone)]
struct StandRemovalAgent {
    parent: PathBuf,
    id: String,
    generation: i64,
}

async fn stand_removal_agent() -> Result<Option<StandRemovalAgent>, Failure> {
    let Some(parent) = eliot_daemon::operator::stand_removal_parent().map_err(Failure::for_read)?
    else {
        return Ok(None);
    };
    let identity: IdentityResponse =
        crate::cli::support::call_typed(&parent, "api.identity", &IdentityRequest::default())
            .await
            .map_err(Failure::for_read)?;
    match (
        identity.principal.as_str(),
        identity.agent_id,
        identity.generation,
    ) {
        ("agent", Some(id), Some(generation)) => Ok(Some(StandRemovalAgent {
            parent,
            id,
            generation,
        })),
        _ => Err(Failure::new(
            3,
            "stand removal requires a bound Agent principal",
        )),
    }
}

fn require_stand_registrant(
    agent: Option<&StandRemovalAgent>,
    registration: &StandRegistration,
) -> Result<(), Failure> {
    if let Some(agent) = agent {
        eliot_daemon::operator::verify_stand_registrant(
            registration,
            &agent.parent,
            &agent.id,
            agent.generation,
        )
        .map_err(Failure::for_read)?;
    }
    Ok(())
}

pub(crate) async fn prune(json_output: bool) -> Result<u8, Failure> {
    let pruner = stand_removal_agent().await?;
    let StandRegistryScan { entries, unusable } = scan_registry()?;
    let now = stand_now_ms();
    let mut results: Vec<Value> = Vec::with_capacity(entries.len());
    // An unusable registration cannot prove its expiry or root, so it is
    // reported and never torn down.
    let mut any_blocked = !unusable.is_empty();
    for entry in entries {
        let root = entry.registration.marker.root.clone();
        let data_dir = display(&root);
        if fs::symlink_metadata(&root)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        {
            // The stand directory is already gone, so there is nothing to
            // drain and no expiry to wait for: drop the registration instead
            // of lingering until the TTL (or erroring past it). No registrant
            // proof is needed: nothing exists to steal or break, and older
            // registrations carry no ownership record at all. Absence is
            // re-verified under the removal lock below.
            let reg_name = registry_name(&root);
            match (|| {
                let _removal = lock_stand_removal(&root).map_err(Failure::for_read)?;
                let located = locate_stand_registration(&root).map_err(Failure::for_read)?;
                located
                    .record
                    .require_chat_cleanup_settled()
                    .map_err(Failure::for_read)?;
                if !fs::symlink_metadata(&root)
                    .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                {
                    return Err(Failure::new(4, "stand root changed during prune"));
                }
                remove_stand_registration(&located.registry, &reg_name)
                    .map_err(Failure::for_read)?;
                Ok(located.former.then(|| {
                    (
                        "removed".to_owned(),
                        located.registry.join(&reg_name).display().to_string(),
                    )
                }))
            })() {
                Ok(former) => {
                    results.push(json!({
                        "data_dir": data_dir,
                        "outcome": "removed",
                        "reason": "root_missing",
                        "daemon_pid": Value::Null,
                        "former_registration": former_value(former.as_ref()),
                    }));
                }
                Err(error) => {
                    any_blocked = true;
                    results.push(json!({
                        "data_dir": data_dir,
                        "outcome": "error",
                        "reason": error.code.unwrap_or_else(|| "error".to_owned()),
                        "message": error.message,
                        "former_registry": entry.former_path,
                    }));
                }
            }
            continue;
        }
        if let Err(error) = require_stand_registrant(pruner.as_ref(), &entry.registration) {
            let skipped = matches!(
                error.code.as_deref(),
                Some("stand_owner_unknown" | "stand_not_owned")
            );
            any_blocked |= !skipped;
            results.push(json!({
                "data_dir": data_dir,
                "outcome": if skipped { "skipped" } else { "error" },
                "reason": error.code,
                "message": error.message,
                "former_registry": entry.former_path,
            }));
            continue;
        }
        let expired = entry
            .registration
            .marker
            .expires_at
            .is_some_and(|exp| now >= exp);
        if !expired {
            results.push(json!({
                "data_dir": data_dir,
                "outcome": "skipped",
                "reason": "not_expired",
                "expires_at": entry.registration.marker.expires_at,
                "former_registry": entry.former_path,
            }));
            continue;
        }
        let root_for_down = root.clone();
        let agent = pruner.clone();
        let down_result =
            tokio::spawn(async move { Box::pin(down_inner(&root_for_down, agent.as_ref())).await })
                .await
                .map_err(|error| Failure::new(1, format!("stand prune task failed: {error}")))?;
        match down_result {
            Ok(outcome) if outcome.state == "removed" => {
                results.push(json!({
                    "data_dir": outcome.data_dir,
                    "outcome": "removed",
                    "daemon_pid": outcome.daemon_pid,
                    "external_worktrees": outcome.cleanup.worktrees,
                    "external_branches": outcome.cleanup.branches,
                    "skipped_foreign_workspaces": outcome.cleanup.skipped_foreign_workspaces,
                    "former_registration": former_value(outcome.former_registration.as_ref()),
                }));
            }
            Ok(outcome) => {
                any_blocked = true;
                results.push(json!({
                    "data_dir": outcome.data_dir,
                    "outcome": "retained",
                    "daemon_pid": outcome.daemon_pid,
                    "external_worktrees": outcome.cleanup.worktrees,
                    "external_branches": outcome.cleanup.branches,
                    "unusable_records": outcome.cleanup.unusable_records,
                    "skipped_foreign_workspaces": outcome.cleanup.skipped_foreign_workspaces,
                    "former_registration": former_value(outcome.former_registration.as_ref()),
                }));
            }
            Err(error) => {
                any_blocked = true;
                results.push(json!({
                    "data_dir": data_dir,
                    "outcome": "error",
                    "reason": error.code.unwrap_or_else(|| "error".to_owned()),
                    "message": error.message,
                    "former_registry": entry.former_path,
                }));
            }
        }
    }
    let payload = json!({ "stands": results, "unusable": unusable });
    if json_output {
        print_value(&payload, true);
    } else if results.is_empty() && unusable.is_empty() {
        outln!("No registered stands to prune.");
    } else {
        for item in &results {
            let why = item
                .get("message")
                .and_then(Value::as_str)
                .map(|message| format!(": {message}"))
                .or_else(|| {
                    item.get("reason")
                        .and_then(Value::as_str)
                        .map(|reason| format!(" ({reason})"))
                })
                .unwrap_or_default();
            outln!(
                "{} | outcome={}{why}",
                item["data_dir"].as_str().unwrap_or(""),
                item["outcome"].as_str().unwrap_or(""),
            );
            if let (Some(path), Some(action)) = (
                item["former_registration"]["path"].as_str(),
                item["former_registration"]["action"].as_str(),
            ) {
                outln!("  former-location registration {path}: {action}");
            } else if let Some(path) = item["former_registry"].as_str() {
                outln!("  registered at the former location {path}");
            }
            for key in ["external_worktrees", "external_branches"] {
                for detail in item[key]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|outcome| outcome["detail"].as_str())
                {
                    outln!("  {detail}");
                }
            }
            print_skipped_foreign_workspaces(
                item["skipped_foreign_workspaces"].as_u64().unwrap_or(0),
            );
            for message in item["unusable_records"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                outln!("  {message}");
            }
        }
        print_unusable(&unusable);
    }
    Ok(if any_blocked { 4 } else { 0 })
}

fn print_external_summary(cleanup: &StandExternalCleanupReport) {
    print_skipped_foreign_workspaces(cleanup.skipped_foreign_workspaces as u64);
    for wt in &cleanup.worktrees {
        outln!(
            "  external worktree {} (branch {}): {}{}",
            wt.worktree_path,
            wt.branch,
            wt.outcome,
            outcome_note(wt.reason.as_deref(), wt.detail.as_deref())
        );
    }
    for branch in &cleanup.branches {
        outln!(
            "  external branch {} in {}: {}{}",
            branch.branch,
            branch.repo_common_dir,
            branch.outcome,
            outcome_note(branch.reason.as_deref(), branch.detail.as_deref())
        );
    }
}

fn print_skipped_foreign_workspaces(count: u64) {
    if count != 0 {
        outln!("  Skipped {count} workspace records outside the stand");
    }
}

fn outcome_note(reason: Option<&str>, detail: Option<&str>) -> String {
    let reason = reason.map_or_else(String::new, |reason| format!(" ({reason})"));
    let detail = detail.map_or_else(String::new, |detail| format!(": {detail}"));
    format!("{reason}{detail}")
}

async fn prove_stand_exit(root: &Path) -> Result<(u32, Option<String>), Failure> {
    let daemon = daemon_info(root)
        .map_err(Failure::for_read)?
        .ok_or_else(|| unproven_exit(root))?;
    #[cfg(windows)]
    eliot_daemon::operator::stop_desktop(root).map_err(Failure::for_read)?;
    if daemon_alive(&daemon).map_err(Failure::for_read)? {
        let force_blocker = stop_and_drain_stand(root, &daemon).await?;
        verify_stand_daemon_exit(root, &daemon).map_err(|_| unproven_exit(root))?;
        return Ok((daemon.pid, force_blocker));
    }
    // The recorded PID is verifiably gone: daemon_alive checks the exact
    // PID+start-time identity, so no live process can be this daemon even
    // under PID reuse. Require the published record to still name this exact
    // daemon (no replacement started), then settle without the clean
    // shutdown file a killed daemon never writes.
    let current = daemon_info(root).map_err(Failure::for_read)?;
    if current.as_ref() != Some(&daemon) {
        return Err(unproven_exit(root));
    }
    Ok((daemon.pid, None))
}

fn unproven_exit(root: &Path) -> Failure {
    Failure::new(
        4,
        format!(
            "stand lacks a clean exit record; files retained. Start this registered stand with swarm --data-dir \"{}\" daemon to reconcile custody, then retry stand down",
            display(root)
        ),
    )
}

async fn prepare(root: &Path, workspace: &Path, profile: Option<Vec<u8>>) -> Result<(), Failure> {
    fs::create_dir(workspace).map_err(|error| io_failure("create scratch repository", error))?;
    git(workspace, &["init", "--quiet", "--template="]).await?;
    git(
        workspace,
        &["config", "--local", "user.name", "Swarm Stand"],
    )
    .await?;
    git(
        workspace,
        &["config", "--local", "user.email", "stand@eliot.invalid"],
    )
    .await?;
    git(
        workspace,
        &[
            "-c",
            "commit.gpgSign=false",
            "commit",
            "--quiet",
            "--allow-empty",
            "-m",
            "Initialize scratch repository",
        ],
    )
    .await?;
    if let Some(profile) = profile {
        eliot_daemon::operator::write_stand_config(root, &profile).map_err(Failure::for_read)?;
    }
    Ok(())
}

async fn git(workspace: &Path, args: &[&str]) -> Result<(), Failure> {
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement constructs a process owned by this module."
    )]
    #[expect(
        clippy::disallowed_types,
        reason = "This helper invokes Git while assembling the private QA stand."
    )]
    let mut command = tokio::process::Command::new("git");
    #[cfg(windows)]
    eliot_plugin::native_cli::hide_console(&mut command);
    for (name, _) in std::env::vars_os() {
        if name
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("GIT_")
        {
            command.env_remove(name);
        }
    }
    #[cfg(windows)]
    const NULL_DEVICE: &str = "NUL";
    #[cfg(not(windows))]
    const NULL_DEVICE: &str = "/dev/null";
    command
        .current_dir(eliot_core::display_path(&workspace.to_string_lossy()))
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", NULL_DEVICE)
        .args(args)
        .stdin(Stdio::null())
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(10), command.output())
        .await
        .map_err(|_| Failure::new(5, "scratch Git setup timed out"))?
        .map_err(|error| io_failure("run scratch Git setup", error))?;
    if !output.status.success() {
        return Err(Failure::new(
            1,
            format!(
                "scratch Git setup failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        ));
    }
    Ok(())
}

fn select_profiles(settings: Option<&Path>, names: &[String]) -> Result<Option<Vec<u8>>, Failure> {
    if names.is_empty() {
        if settings.is_some() {
            return Err(Failure::new(
                2,
                "--settings requires at least one --profile name",
            ));
        }
        return Ok(None);
    }

    let legacy_file = if settings.is_none() && names.len() == 1 {
        let path = Path::new(&names[0]);
        path.is_file().then_some(path)
    } else {
        None
    };
    let source_path = match settings {
        Some(path) => path.to_path_buf(),
        None => {
            let root = match eliot_daemon::operator::inherited_agent_parent_data_dir() {
                Some(root) => root,
                None => eliot_client::resolve_data_dir(None).map_err(Failure::for_read)?,
            };
            root.join("config.toml")
        }
    };
    let source = read_settings_source(&source_path, settings.is_none())?;
    if source.is_empty() {
        if let Some(path) = legacy_file {
            return read_profile(path).map(Some);
        }
        return Err(Failure::new(
            2,
            "named profiles require an available settings file; omit --profile to use first-run defaults",
        ));
    }
    match eliot_daemon::operator::select_stand_profiles(&source, names) {
        Ok(profiles) => Ok(Some(profiles)),
        Err(_) if let Some(path) = legacy_file => read_profile(path).map(Some),
        Err(error) => Err(Failure::for_read(error)),
    }
}

fn read_settings_source(path: &Path, allow_missing: bool) -> Result<Vec<u8>, Failure> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if allow_missing && error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Vec::new());
        }
        Err(error) => return Err(io_failure("open settings file for stand profiles", error)),
    };
    if !file
        .metadata()
        .map_err(|error| io_failure("inspect settings file for stand profiles", error))?
        .is_file()
    {
        return Err(Failure::new(
            2,
            "stand settings source must be a regular file",
        ));
    }
    let mut source = Vec::new();
    file.take(MAX_SETTINGS_BYTES + 1)
        .read_to_end(&mut source)
        .map_err(|error| io_failure("read settings file for stand profiles", error))?;
    if source.len() as u64 > MAX_SETTINGS_BYTES {
        return Err(Failure::new(2, "stand settings source exceeds 128 KiB"));
    }
    Ok(source)
}

fn read_profile(path: &Path) -> Result<Vec<u8>, Failure> {
    let file = File::open(path)
        .map_err(|error| io_failure("open private profile configuration", error))?;
    if !file
        .metadata()
        .map_err(|error| io_failure("inspect private profile configuration", error))?
        .is_file()
    {
        return Err(Failure::new(
            2,
            "stand profile configuration must be a regular file",
        ));
    }
    let mut profile = Vec::new();
    file.take(MAX_PROFILE_BYTES + 1)
        .read_to_end(&mut profile)
        .map_err(|error| io_failure("read private profile configuration", error))?;
    if profile.len() as u64 > MAX_PROFILE_BYTES {
        return Err(Failure::new(2, "stand profile configuration exceeds 1 MiB"));
    }
    eliot_daemon::operator::validate_stand_profiles(&profile).map_err(Failure::for_read)?;
    Ok(profile)
}

fn display(path: &Path) -> String {
    eliot_core::display_path(&path.to_string_lossy())
}

fn io_failure(context: &str, error: std::io::Error) -> Failure {
    Failure::new(1, format!("{context}: {error}"))
}
