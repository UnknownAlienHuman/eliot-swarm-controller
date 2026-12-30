use super::{
    args::*,
    support::{Failure, mutation_id, print_value},
};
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
        let digest = eliot_core::api::sha256_hex(bytes);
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
    use super::support::call_typed;
    let scope = |scope: Option<String>, project, older_than| CleanupPlanRequest {
        scope: match scope.as_deref() {
            Some("all") => CleanupScope::All,
            Some("project") => CleanupScope::Project,
            Some(_) => CleanupScope::SelfTree,
            None => CleanupScope::Default,
        },
        project,
        older_than,
    };
    let (plan_id, artifacts) = match args.command {
        CleanupCommand::Plan {
            scope: filter,
            project,
            older_than,
        } => {
            let reply: CleanupPlan =
                call_typed(&data, "cleanup.plan", &scope(filter, project, older_than))
                    .await
                    .map_err(Failure::for_read)?;
            print_value(&serde_json::json!(reply), json);
            return Ok(0);
        }
        CleanupCommand::ApplyAll {
            scope: filter,
            project,
            older_than,
        } => {
            let request = scope(filter.or(Some("all".into())), project, older_than);
            (serde_json::json!(request).to_string(), None)
        }
        CleanupCommand::Apply { plan_id, artifacts } => {
            (plan_id, (!artifacts.is_empty()).then_some(artifacts))
        }
    };
    let request = CleanupApplyRequest {
        id: mutation_id(id)?,
        plan_id,
        artifacts,
    };
    let reply: CleanupApplyResponse = call_typed(&data, "cleanup.apply", &request)
        .await
        .map_err(Failure::for_mutation)?;
    print_value(&serde_json::json!(reply), json);
    Ok(0)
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
                    (eliot_client::startup::daemon_now_ms() as i64)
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
    }
    .map_err(Failure::for_mutation)?;
    print_value(
        &serde_json::to_value(result).map_err(|_| Failure::new(4, "invalid artifact result"))?,
        json,
    );
    Ok(0)
}
