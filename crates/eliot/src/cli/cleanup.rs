use super::{
    args::*,
    support::{Failure, mutation_id, print_value},
};
use eliot_core::ErrorCode;
#[cfg(windows)]
use eliot_core::api::discovery::MethodHelpRequest;
use eliot_core::api::*;
use std::path::PathBuf;

/// Remove only verified, inactive images owned by the updater in this release
/// directory. Linux can unlink a mapped image while its running process keeps
/// the inode; Windows refuses deletion while a process has the image mapped.
/// Any uncertain or failed removal is retained and reported.
#[cfg(any(windows, target_os = "linux"))]
pub(super) fn prune_update_images(
    data_root: &std::path::Path,
    retained_sha256: &[&str],
    keep_desktop_images: bool,
) -> Result<(), String> {
    let directory = eliot_daemon::operator::update_images_directory(data_root)
        .map_err(|error| error.to_string())?;
    let entries = std::fs::read_dir(directory.path())
        .map_err(|error| format!("inspect staged image directory: {error}"))?;
    prune_update_image_paths(
        &directory,
        entries.map(|entry| entry.map(|entry| entry.path())),
        retained_sha256,
        keep_desktop_images,
    )
}

#[cfg(any(windows, target_os = "linux"))]
fn prune_update_image_paths(
    directory: &eliot_daemon::operator::UpdateImagesDirectory,
    entries: impl IntoIterator<Item = std::io::Result<PathBuf>>,
    retained_sha256: &[&str],
    keep_desktop_images: bool,
) -> Result<(), String> {
    let mut first_error = None;
    for entry in entries {
        let path = match entry {
            Ok(path) => path,
            Err(error) => {
                return Err(
                    first_error.unwrap_or_else(|| format!("read staged image directory: {error}"))
                );
            }
        };
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let Some(digest) = name
            .strip_prefix(".swarm-release-")
            .or_else(|| name.strip_prefix(".swarm-desktop-release-"))
            .and_then(|value| value.strip_suffix(std::env::consts::EXE_SUFFIX))
        else {
            continue;
        };
        if name.starts_with(".swarm-desktop-release-") && keep_desktop_images {
            continue;
        }
        if retained_sha256.contains(&digest) {
            continue;
        }
        if eliot_daemon::operator::validate_update_image(&path).is_err() {
            continue;
        }
        if let Err(error) = directory.remove_image(&path, Some(digest)) {
            first_error.get_or_insert_with(|| {
                format!("remove inactive staged image {}: {error}", path.display())
            });
        }
    }
    first_error.map_or(Ok(()), Err)
}

#[cfg(all(test, windows))]
#[test]
fn busy_staged_image_does_not_block_other_images() {
    use std::os::windows::fs::OpenOptionsExt;

    let root = std::env::temp_dir().join(format!("swarm-staged-images-{}", ulid::Ulid::generate()));
    eliot_daemon::operator::create_stand_root(&root).unwrap();
    let directory = eliot_daemon::operator::update_images_directory(&root).unwrap();
    let image = |bytes: &[u8]| {
        let digest = eliot_core::api::inference::sha256_hex(bytes);
        let path = directory
            .path()
            .join(format!(".swarm-release-{digest}.exe"));
        std::fs::write(&path, bytes).unwrap();
        (path, digest)
    };
    let (blocked, _) = image(b"busy image");
    let (removable, _) = image(b"independent inactive image");
    let (retained, digest) = image(b"retained release");
    // Read and write are shared, deletion is not.
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .share_mode(3)
        .open(&blocked)
        .unwrap();
    let error = prune_update_image_paths(
        &directory,
        [
            Ok(blocked.clone()),
            Ok(removable.clone()),
            Ok(retained.clone()),
        ],
        &[digest.as_str()],
        false,
    )
    .unwrap_err();
    assert!(error.contains(blocked.file_name().unwrap().to_str().unwrap()));
    assert_eq!(std::fs::read(&blocked).unwrap(), b"busy image");
    assert!(!removable.exists());
    assert_eq!(std::fs::read(&retained).unwrap(), b"retained release");
    drop(lock);
    std::fs::remove_file(blocked).unwrap();
    std::fs::remove_file(retained).unwrap();
    let staged = directory.path().to_path_buf();
    drop(directory);
    std::fs::remove_dir(staged).unwrap();
    std::fs::remove_dir(root).unwrap();
}

pub(crate) async fn run_cleanup(
    args: CleanupArgs,
    data: PathBuf,
    json: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    let value = match args.command {
        CleanupCommand::Plan {
            scope,
            project,
            older_than,
            stopped_worktree_holds,
            refresh_inventory,
            stopped_older_than,
            retire_native_store,
            after,
        } => {
            let page = after
                .as_deref()
                .map(PlanContinuation::decode)
                .transpose()
                .map_err(Failure::for_read)?;
            let continuation = page
                .as_ref()
                .map(PlanContinuation::encode)
                .transpose()
                .map_err(Failure::for_read)?;
            let request = CleanupPlanRequest {
                scope: match scope.as_deref() {
                    Some("all") => CleanupScope::All,
                    Some("project") => CleanupScope::Project,
                    Some(_) => CleanupScope::SelfTree,
                    None => CleanupScope::Default,
                },
                project,
                older_than,
                stopped_worktree_holds,
                refresh_inventory,
                stopped_older_than,
                retire_native_store,
                worktree_cache_boot: None,
                continuation,
            };
            request.validate().map_err(Failure::for_read)?;
            #[cfg(windows)]
            let result = read_cleanup_plan(&data, request, page).await;
            #[cfg(not(windows))]
            let result =
                crate::cli::support::call_typed::<_, CleanupPlan>(&data, "cleanup.plan", &request)
                    .await;
            result
                .and_then(|r| {
                    serde_json::to_value(r)
                        .map_err(|_| eliot_core::Error::new(ErrorCode::Unknown, "invalid plan"))
                })
                .map_err(Failure::for_mutation)?
        }
        CleanupCommand::ApplyAll {
            scope,
            project,
            older_than,
        } => {
            let request = CleanupApplyAllRequest {
                id: mutation_id(id)?,
                scope: match scope.as_deref() {
                    Some("all") => CleanupScope::All,
                    Some("project") => CleanupScope::Project,
                    None => CleanupScope::Default,
                    Some(_) => {
                        return Err(Failure::new(2, "--scope must be all or project"));
                    }
                },
                project,
                older_than,
            };
            request.validate().map_err(Failure::for_mutation)?;
            let reply: CleanupJobStatus =
                crate::cli::support::call_typed(&data, "cleanup.apply_all", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            if reply.id != request.id {
                return Err(Failure::invalid_response(eliot_core::Error::new(
                    ErrorCode::SourceIntegrity,
                    "cleanup apply-all returned a different job ID",
                )));
            }
            let value = serde_json::to_value(&reply)
                .map_err(|_| Failure::new(4, "invalid cleanup job result"))?;
            print_cleanup_job(&value, &reply.id, &reply.state, json);
            return Ok(0);
        }
        CleanupCommand::Apply {
            plan_id,
            artifacts,
            delete_remote,
        } => {
            let request = CleanupApplyRequest {
                id: mutation_id(id)?,
                plan_id,
                delete_remote,
                artifacts: (!artifacts.is_empty()).then_some(artifacts),
            };
            request.validate().map_err(Failure::for_mutation)?;
            let reply: CleanupApplyResponse =
                crate::cli::support::call_typed(&data, "cleanup.apply", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            let value = serde_json::to_value(&reply)
                .map_err(|_| Failure::new(4, "invalid cleanup result"))?;
            print_value(&value, json);
            if let Some(state) = reply.state.as_ref() {
                print_cleanup_receipt(&request.id, state, json);
            }
            return Ok(0);
        }
        CleanupCommand::Status { id } => {
            let request = CleanupStatusRequest { id };
            let reply: CleanupJobStatus =
                crate::cli::support::call_typed(&data, "cleanup.status", &request)
                    .await
                    .map_err(Failure::for_read)?;
            if reply.id != request.id {
                return Err(Failure::invalid_response(eliot_core::Error::new(
                    ErrorCode::SourceIntegrity,
                    "cleanup status returned a different job ID",
                )));
            }
            let value = serde_json::to_value(&reply)
                .map_err(|_| Failure::new(4, "invalid cleanup status"))?;
            print_cleanup_job(&value, &reply.id, &reply.state, json);
            return Ok(0);
        }
    };
    print_value(&value, json);
    Ok(0)
}

#[cfg(windows)]
async fn read_cleanup_plan(
    data: &std::path::Path,
    mut request: CleanupPlanRequest,
    page: Option<PlanContinuation>,
) -> eliot_core::Result<CleanupPlan> {
    let saved_boot = page
        .as_ref()
        .and_then(|page| page.worktree_cache_boot.as_ref());
    if saved_boot.is_some()
        || (page.is_none()
            && request.scope != CleanupScope::SelfTree
            && request.older_than.is_none()
            && !request.refresh_inventory
            && !request.stopped_worktree_holds
            && request.stopped_older_than.is_none()
            && request.retire_native_store.is_none())
    {
        request.worktree_cache_boot = advertised_cache_boot(data).await;
        if saved_boot.is_some() && saved_boot != request.worktree_cache_boot.as_ref() {
            request.continuation = None;
        }
    }
    let result = crate::cli::support::call_typed(data, "cleanup.plan", &request).await;
    if result.is_err()
        && let Some(boot) = &request.worktree_cache_boot
        && eliot_client::daemon_info(data)
            .ok()
            .flatten()
            .as_ref()
            .map(eliot_client::DaemonInfo::instance_id)
            .as_ref()
            != Some(boot)
    {
        request.worktree_cache_boot = advertised_cache_boot(data).await;
        request.continuation = None;
        return crate::cli::support::call_typed(data, "cleanup.plan", &request).await;
    }
    result
}

#[cfg(windows)]
async fn advertised_cache_boot(data: &std::path::Path) -> Option<String> {
    let before = eliot_client::daemon_info(data).ok()??;
    let request = MethodHelpRequest {
        method: "cleanup.plan".to_owned(),
        full: Some(true),
    };
    let help: serde_json::Value = crate::cli::support::call_typed(data, "api.help", &request)
        .await
        .ok()?;
    if help["method"] != "cleanup.plan"
        || help["request_schema"]["properties"]
            .get("worktree_cache_boot")
            .is_none()
        || eliot_client::daemon_info(data).ok()?? != before
    {
        return None;
    }
    Some(before.instance_id())
}

fn print_cleanup_job(value: &serde_json::Value, id: &str, state: &CleanupJobState, json: bool) {
    print_value(value, json);
    if !json {
        print_cleanup_receipt(id, state, false);
    }
}

fn print_cleanup_receipt(id: &str, state: &CleanupJobState, json: bool) {
    if json {
        return;
    }
    outln!("Cleanup job {id}: state={}.", cleanup_state_name(state));
    if matches!(state, CleanupJobState::Running) {
        outln!("Follow progress with: swarm cleanup status {id}");
    }
}

fn cleanup_state_name(state: &CleanupJobState) -> &'static str {
    match state {
        CleanupJobState::Running => "running",
        CleanupJobState::Completed => "completed",
        CleanupJobState::Failed => "failed",
        CleanupJobState::Interrupted => "interrupted",
    }
}

pub(crate) async fn run_artifact(
    args: ArtifactArgs,
    data: PathBuf,
    json: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    let result: ArtifactView = match args.command {
        ArtifactCommand::Register {
            path,
            kind,
            purpose,
            ttl,
        } => {
            let expires_at = ttl
                .as_deref()
                .map(|duration| {
                    let ttl_ms = eliot_daemon::operator::parse_stand_ttl_ms(duration)
                        .map_err(Failure::for_mutation)?;
                    eliot_daemon::operator::stand_now_ms()
                        .checked_add(ttl_ms)
                        .ok_or_else(|| Failure::new(2, "TTL overflows epoch timestamp"))
                })
                .transpose()?;
            let request = ArtifactRegisterRequest {
                id: mutation_id(id)?,
                path,
                purpose,
                kind: match kind.as_str() {
                    "build" => ArtifactKind::Build,
                    "data_dir" => ArtifactKind::DataDir,
                    "temp" => ArtifactKind::Temp,
                    _ => ArtifactKind::Other,
                },
                expires_at,
            };
            request.validate().map_err(Failure::for_mutation)?;
            crate::cli::support::call_typed(&data, "artifact.register", &request).await
        }
        ArtifactCommand::Reconcile {
            artifact,
            release_custody,
        } => {
            let request = ArtifactReconcileRequest {
                id: mutation_id(id)?,
                artifact,
                release_custody,
            };
            request.validate().map_err(Failure::for_mutation)?;
            crate::cli::support::call_typed(&data, "artifact.reconcile", &request).await
        }
    }
    .map_err(Failure::for_mutation)?;
    print_value(
        &serde_json::to_value(result).map_err(|_| Failure::new(4, "invalid artifact result"))?,
        json,
    );
    Ok(0)
}
