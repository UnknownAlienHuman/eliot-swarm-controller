//! Bounded artifact cleanup through the authenticated Router and Store writer.
use super::*;
use crate::git_monitor::GitBinding;
#[cfg(windows)]
use crate::platform::script_file::CleanupTree;
use crate::platform::script_file::{CleanupPath, Directory, directory_identity};
use crate::workspace_git::containment::{BranchClassification, classify_branch};
use eliot_core::ErrorCode;
use eliot_core::FailureOrigin;
use eliot_core::api::*;
use futures_util::{StreamExt as _, TryStreamExt as _};
use sha2::{Digest, Sha256};
use std::path::{Component, Path, PathBuf};
use tokio::time::timeout;

mod child_completion;
mod delete;
mod discovery;
mod jobs;
mod ownership;
mod projects;
mod reconciliation;
#[cfg(windows)]
mod worktree_cache;

const CLEANUP_BACKFILL_BATCH: usize = 8;
const CLEANUP_BACKFILL_LIMIT: usize = 1_024;
const CLEANUP_BACKFILL_BUDGET: Duration = Duration::from_secs(8);
const CLEANUP_ABSENCE_OBSERVATION_BUDGET: Duration = Duration::from_secs(25);
const CLEANUP_PLAN_MAX_PREFLIGHT: Duration = Duration::from_secs(15);
const MAX_DIRECTORY_MEASUREMENTS: usize = 4;
const DIRECTORY_MEASUREMENT_REFRESH: Duration = Duration::from_secs(5 * 60);
const PREFLIGHT_UNMEASURED: &str = "preflight_unmeasured";
const MAX_REPORTED_CLEANUP_OBSERVATIONS: usize = 4096;
const TRANSIENT_SCRATCH_RETRIES: u32 = 1;
const TRANSIENT_SCRATCH_RETRY_DELAY: Duration = Duration::from_secs(2);

#[derive(Clone, Copy)]
enum CleanupApplyMode<'a> {
    Manual,
    Automatic,
    ChildCompletion(&'a eliot_store::ChildCleanupJob),
    AgentTree,
    Bulk(&'a HashSet<String>),
}

enum CleanupRemoval {
    Removed(u64),
    AlreadyAbsent,
}

impl CleanupRemoval {
    fn outcome(self, artifact_id: &str) -> CleanupItemOutcome {
        let (bytes_reclaimed, reason) = match self {
            Self::Removed(bytes) => (bytes, None),
            Self::AlreadyAbsent => (0, Some("already_absent".to_owned())),
        };
        CleanupItemOutcome {
            artifact_id: artifact_id.to_owned(),
            outcome: "removed".to_owned(),
            reason,
            detail: None,
            bytes_reclaimed,
        }
    }
}

#[cfg(windows)]
async fn open_cleanup_tree(
    path: CleanupPath,
    budget: Duration,
    cargo_links: bool,
) -> Result<CleanupTree> {
    let deadline = std::time::Instant::now() + budget;
    let retry_until = Instant::now() + budget.min(Duration::from_secs(2));
    let (parent, path) = path.into_parent()?;
    let parent = std::sync::Arc::new(parent);
    loop {
        let path = path.clone();
        let parent = parent.clone();
        let result = tokio::task::spawn_blocking(move || {
            CleanupTree::open(parent, &path, deadline, cargo_links)
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "cleanup scan worker did not settle"))?;
        if !result
            .as_ref()
            .is_err_and(|error| error.code == ErrorCode::Busy)
            || Instant::now() >= retry_until
        {
            return result;
        }
        tokio::time::sleep_until((Instant::now() + Duration::from_millis(100)).min(retry_until))
            .await;
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "Recursive directory removal is centralized in daemon cleanup."
)]
pub(crate) fn remove_dir_all(parent: &Directory, path: &Path) -> std::io::Result<()> {
    let path = parent.direct_child_path(path)?;
    let metadata = std::fs::symlink_metadata(&path)?;
    if !metadata.is_dir()
        || metadata.file_type().is_symlink()
        || crate::platform::is_reparse_point(&metadata)
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "recursive cleanup requires a plain directory inside its pinned parent",
        ));
    }
    // The standard recursive remover opens children without following links.
    // Its absolute ancestors are pinned on Windows, and Linux uses the directory fd.
    #[cfg(target_os = "linux")]
    refuse_mount_at_or_under(&path)?;
    std::fs::remove_dir_all(path)
}

/// The standard remover descends into mounted directories and empties them.
/// Refuse a target that is or contains a mount point and leave it in place.
/// A mount made between this read and the removal is outside this check.
#[cfg(target_os = "linux")]
fn refuse_mount_at_or_under(pinned: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStringExt;

    let (Some(parent), Some(name)) = (pinned.parent(), pinned.file_name()) else {
        return Err(std::io::ErrorKind::InvalidInput.into());
    };
    // The pinned parent's current location, in the namespace mountinfo uses.
    let target = std::fs::read_link(parent)?.join(name);
    for line in std::fs::read("/proc/self/mountinfo")?.split(|byte| *byte == b'\n') {
        let Some(field) = line.split(|byte| *byte == b' ').nth(4) else {
            continue;
        };
        let point = PathBuf::from(std::ffi::OsString::from_vec(unescape_mountinfo(field)));
        if point.starts_with(&target) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::ResourceBusy,
                format!(
                    "{} is or contains the mount point {}; recursive removal refused",
                    target.display(),
                    point.display()
                ),
            ));
        }
    }
    Ok(())
}

/// Decode the kernel's octal escapes (`\040` for a space) in a mountinfo path.
#[cfg(target_os = "linux")]
fn unescape_mountinfo(field: &[u8]) -> Vec<u8> {
    let mut decoded = Vec::with_capacity(field.len());
    let mut index = 0;
    while index < field.len() {
        let octal = field
            .get(index + 1..index + 4)
            .filter(|_| field[index] == b'\\')
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        match octal {
            Some(byte) => {
                decoded.push(byte);
                index += 4;
            }
            None => {
                decoded.push(field[index]);
                index += 1;
            }
        }
    }
    decoded
}

/// Called under exclusive cache custody, with no unsettled CheckRun writer.
pub(crate) fn prune_check_cargo_target(parent: Directory, path: &Path, cap: u64) -> Result<()> {
    let path = parent.direct_child_path(path).map_err(|_| {
        Error::new(
            ErrorCode::NotAllowed,
            "Cargo check target is outside its owned root",
        )
    })?;
    let identity = directory_identity(&path)?;
    let deadline = std::time::Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
    let bytes =
        super::disk_usage::disk_directory_bytes(&path, &identity, deadline).map_err(|reason| {
            Error::new(
                ErrorCode::Unavailable,
                format!("Cargo check target size is unavailable: {reason}"),
            )
        })?;
    if bytes <= cap {
        return Ok(());
    }
    #[cfg(windows)]
    {
        let tree = CleanupTree::open(Arc::new(parent), &path, deadline, true)?;
        if tree.identity != identity || tree.contains_daemon_lock {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Cargo check target custody changed before cleanup",
            ));
        }
        tree.remove(|| false)?;
    }
    #[cfg(not(windows))]
    {
        if directory_identity(&path)? != identity {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Cargo check target custody changed before cleanup",
            ));
        }
        remove_dir_all(&parent, &path).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "Over-cap Cargo check target could not be removed",
            )
        })?;
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct AutomaticCleanupState {
    reported_observations: HashMap<String, ([u8; 32], Instant)>,
    directory_measurements: HashMap<String, (ArtifactView, Option<(String, Value)>)>,
    directory_sizes: HashMap<String, (ArtifactView, Option<u64>, Instant)>,
    owner_decision_worktrees: usize,
    first_sweep_complete: bool,
    active_sweep: Option<AutomaticCleanupProgress>,
    last_sweep: Option<eliot_core::api::AutomaticCleanupSweep>,
    owned_scans: HashMap<String, discovery::OwnedRootResume>,
    #[cfg(windows)]
    cache_pass: worktree_cache::CachePass,
    #[cfg(windows)]
    cache_plans: HashMap<String, worktree_cache::ParkedCachePass>,
    #[cfg(windows)]
    cache_pressure: Arc<tokio::sync::Mutex<()>>,
    runtime_retention_after: Option<String>,
    terminal_scratch_after: Option<String>,
    terminal_scratch_done: HashSet<(String, i64)>,
    terminal_scratch_refusals: HashMap<(String, i64), TerminalScratchRefusal>,
}

fn same_measured_directory(left: &ArtifactView, right: &ArtifactView) -> bool {
    left.id == right.id
        && left.identity == right.identity
        && left.path == right.path
        && left.agent == right.agent
        && left.generation == right.generation
}

fn measure_cleanup_directory(artifact: &ArtifactView) -> bool {
    artifact.state == "registered"
        && matches!(
            artifact.kind,
            ArtifactKind::Build
                | ArtifactKind::Temp
                | ArtifactKind::DataDir
                | ArtifactKind::Other
                | ArtifactKind::Worktree
        )
}

impl AutomaticCleanupState {
    fn refresh_observations(&mut self, observed: Vec<(String, Option<[u8; 32]>)>) {
        let now = Instant::now();
        for (id, digest) in observed {
            if let Some(digest) = digest {
                self.reported_observations.insert(id, (digest, now));
            } else {
                self.reported_observations.remove(&id);
            }
        }
        if self.reported_observations.len() > MAX_REPORTED_CLEANUP_OBSERVATIONS {
            // Forget old entries in batches so an overflow never discards the
            // observations just refreshed by the current sweep.
            let keep = MAX_REPORTED_CLEANUP_OBSERVATIONS * 7 / 8;
            let evict = self.reported_observations.len() - keep;
            let mut oldest: Vec<_> = self
                .reported_observations
                .iter()
                .map(|(id, (_, at))| (*at, id.clone()))
                .collect();
            oldest.select_nth_unstable(evict);
            for (_, id) in oldest.into_iter().take(evict) {
                self.reported_observations.remove(&id);
            }
        }
    }
}

#[derive(Default)]
struct AutomaticCleanupProgress {
    summary: eliot_core::api::AutomaticCleanupSweep,
    owner_decision_worktrees: usize,
    owner_decisions: Vec<(String, i64, String)>,
}
const MAX_SWEEP_OWNER_DECISIONS: usize = 256;
const SWARM_PLUGIN_INSTANCE_PURPOSE: &str = "Swarm plugin instance directory";
const SWARM_ARTIFACT_ROOT_PURPOSE: &str = "Swarm artifact root";
const EARLY_RECLAIM: &str = "merged_into_remote_default";

fn is_stand_artifact(artifact: &ArtifactView) -> bool {
    artifact.kind == ArtifactKind::DataDir && artifact.purpose == SWARM_STAND_ARTIFACT_PURPOSE
}

fn is_cargo_target_artifact(artifact: &ArtifactView) -> bool {
    artifact.kind == ArtifactKind::Build && artifact.purpose == SWARM_CARGO_TARGET_ARTIFACT_PURPOSE
}

fn validate_cleanup_path(path: &Path) -> Result<()> {
    if !path.is_absolute()
        || path.components().any(|p| match p {
            Component::ParentDir | Component::CurDir => true,
            Component::Normal(name) => name.to_str().is_none_or(|n| {
                n.contains(':')
                    || n.ends_with(['.', ' '])
                    || crate::platform::script_file::protected_cleanup_name(n)
            }),
            _ => false,
        })
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "artifact path is not an absolute safe local directory",
        ));
    }
    Ok(())
}

fn require_cleanup_outside_native_home(canonical: &Path) -> Result<()> {
    let home_roots = ["USERPROFILE", "HOME"]
        .into_iter()
        .map(|name| (name, false));
    let native_roots = crate::config::profile_environments()
        .flat_map(|profile| profile.cleanup_roots.iter().map(|&name| (name, true)));
    for (env, protect_descendants) in home_roots.chain(native_roots) {
        if let Some(home) = std::env::var_os(env).and_then(|p| std::fs::canonicalize(p).ok())
            && (canonical == home
                || home.starts_with(canonical)
                || (protect_descendants && canonical.starts_with(home)))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "user or native configuration root is protected",
            ));
        }
    }
    Ok(())
}

fn encoded(value: impl serde::Serialize) -> Result<Value> {
    serde_json::to_value(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "cleanup response cannot encode"))
}

fn cleanup_reply<T: serde::Serialize>(value: T) -> Result<RpcReply<T>> {
    RpcReply::encode(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "cleanup response cannot encode"))
}

fn check_worktree_binding<'a>(
    artifact: &'a ArtifactView,
    workspace: &eliot_core::WorkspacePreparation,
) -> Result<&'a CleanupGitBinding> {
    let git = artifact
        .git
        .as_ref()
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "worktree Git binding absent"))?;
    // The workspace row passed in is the live binding loaded by agent, so
    // its paths and branch prove the current tree. Its target generation
    // advances past the artifact's creation-time fence on resume,
    // restart-resume and switch; that drift is stale metadata, not a
    // changed binding.
    if workspace.worktree_path != artifact.path
        || workspace.worktree_path != git.worktree
        || workspace.repo_path != git.repo
        || workspace.repo_common_dir != git.common
        || workspace.requested_branch != git.branch
    {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "worktree binding changed",
        ));
    }
    Ok(git)
}

fn check_worktree_artifact(
    artifact: &ArtifactView,
    workspace: &eliot_core::WorkspacePreparation,
) -> Result<()> {
    let git = check_worktree_binding(artifact, workspace)?;
    if directory_identity(Path::new(&artifact.path))? != artifact.identity
        || directory_identity(Path::new(&git.admin))? != git.admin_identity
    {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "worktree binding changed",
        ));
    }
    Ok(())
}

pub(super) fn prepare_chat_root(
    data_root: &Path,
    path: &Path,
    derived: bool,
) -> Result<(PathBuf, Option<String>)> {
    use eliot_client::data_dir::{path_comparison_key, resolve_existing_prefix};

    if !derived || crate::config::stand_store_root(data_root)?.is_none() {
        return Ok((private_chat_root(path)?, None));
    }
    let owner = resolve_existing_prefix(&crate::config::owner_chats_root()?)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "Owner chat root unavailable"))?;
    if path_comparison_key(path) == path_comparison_key(&owner) {
        return Ok((private_chat_root(path)?, None));
    }
    let (parent, name) = path
        .parent()
        .zip(path.file_name().and_then(|name| name.to_str()))
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "stand chat root parent absent"))?;
    if !parent.exists() {
        private_chat_root(parent)?;
    }
    let parent = Directory::open(parent)?;
    let stand = resolve_existing_prefix(data_root)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "stand root unavailable"))?;
    let stand = path_comparison_key(&stand);
    let chat = path_comparison_key(path);
    if chat.starts_with(&stand) || stand.starts_with(&chat) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "stand chat root overlaps the daemon data directory",
        ));
    }
    let directory =
        match crate::stand_cleanup::prepare_stand_chat_directory(data_root, &parent, name, None)? {
            // A recorded root still passes the same private-directory check.
            Some(directory) => {
                private_chat_root(&directory.path)?;
                directory
            }
            None => Directory::open(&private_chat_root(path)?)?,
        };
    if directory.stand_chat_identity()?.is_none() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "stand chat filesystem cannot identify directory incarnations; configure daemon.chats_root explicitly",
        ));
    }
    Ok((directory.path.clone(), Some(directory.identity()?)))
}

fn create_chat_directory(path: &Path) -> Result<bool> {
    #[cfg(windows)]
    {
        crate::platform::windows::create_private_directory(path)
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        match std::fs::DirBuilder::new().mode(0o700).create(path) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(error) => Err(Error::new(
                ErrorCode::PlatformIo,
                format!("create chat directory: {error}"),
            )),
        }
    }
    #[cfg(not(any(windows, unix)))]
    Err(Error::new(
        ErrorCode::Unsupported,
        "private chat directories are unsupported",
    ))
}

fn private_chat_root(path: &Path) -> Result<PathBuf> {
    #[cfg(windows)]
    crate::platform::windows::ensure_private_root(path)?;
    #[cfg(unix)]
    crate::platform::unix::ensure_private_root(path)?;
    std::fs::canonicalize(path)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "private chat root unavailable"))
}

/// A failure of Swarm's own preparation before any native effect (the chat
/// directory, the Agent artifact root): origin `swarm` at its exact `where`,
/// unless the producer already classified it (for example an environment
/// failure of the platform layer).
pub(super) fn swarm_preparation_failure(mut error: Error, where_: &str, evidence: &str) -> Error {
    if error.failure_where.is_none() {
        error = error.with_where(where_);
    }
    if error.origin.is_none() {
        error = error.with_origin(FailureOrigin::Swarm, evidence);
    }
    error
}

impl Router {
    pub(super) fn automatic_cleanup_view(&self) -> (eliot_core::api::AutomaticCleanupView, usize) {
        let (policy, enabled, after, config_error) =
            match crate::config::load_automation_config(&self.inner.data_root) {
                Ok(config) => {
                    let policy = match config.auto_cleanup {
                        Some(true) => AutomaticCleanupPolicy::Enabled,
                        Some(false) => AutomaticCleanupPolicy::Disabled,
                        None => AutomaticCleanupPolicy::PlanOnly,
                    };
                    (
                        policy,
                        config.auto_cleanup == Some(true),
                        Some(config.auto_cleanup_after),
                        None,
                    )
                }
                Err(error) => (
                    AutomaticCleanupPolicy::Disabled,
                    false,
                    None,
                    Some(error.code.as_str().to_owned()),
                ),
            };
        let state = self.inner.automatic_cleanup.lock_recover();
        let view = eliot_core::api::AutomaticCleanupView {
            policy,
            enabled,
            startup_plan_only_pending: !state.first_sweep_complete,
            after,
            config_error,
            last_sweep: state.last_sweep.clone(),
        };
        (view, state.owner_decision_worktrees)
    }

    fn automatic_cleanup_failed(&self, error: &Error) {
        let policy = self.secret_policy_snapshot();
        crate::logging::record(&policy, "daemon.auto_cleanup_failed", &[], Some(error));
        self.inner.automatic_cleanup.lock_recover().last_sweep =
            Some(eliot_core::api::AutomaticCleanupSweep {
                finished_at: now_ms(),
                error_code: Some(error.code.as_str().to_owned()),
                ..Default::default()
            });
    }

    async fn record_automatic_cleanup(
        &self,
        plan: &CleanupPlan,
        applied: Option<&CleanupApplyResponse>,
        enabled: bool,
        plan_only: bool,
    ) -> Result<AutomaticCleanupSweep> {
        let now = now_ms();
        let mut sweep = eliot_core::api::AutomaticCleanupSweep {
            finished_at: now,
            enabled,
            plan_only,
            ..Default::default()
        };
        let mut disk_usage = CleanupDiskUsage::default();
        let policy = self.secret_policy_snapshot();
        let mut store = self.inner.store.lock().await;
        let mut state = self.inner.automatic_cleanup.lock_recover();
        let mut observations = Vec::new();
        let mut measurement_updates = Vec::new();
        for item in &plan.items {
            if matches!(
                item.artifact.kind,
                ArtifactKind::Branch | ArtifactKind::NativeSession
            ) {
                continue;
            }
            let settled = applied.and_then(|response| {
                response
                    .items
                    .iter()
                    .find(|outcome| outcome.artifact_id == item.artifact.id)
            });
            if item.verdict == "safe" {
                sweep.planned += 1;
            }
            let (outcome, reason, reclaimed) = if item.verdict != "safe" {
                ("kept", item.reason.as_str(), 0)
            } else if plan_only {
                ("would_remove", item.reason.as_str(), 0)
            } else if let Some(settled) = settled {
                match settled.outcome.as_str() {
                    "removed" => ("removed", item.reason.as_str(), settled.bytes_reclaimed),
                    "skipped" | "failed" => {
                        ("kept", settled.reason.as_deref().unwrap_or("skipped"), 0)
                    }
                    _ => ("unknown", settled.reason.as_deref().unwrap_or("unknown"), 0),
                }
            } else {
                ("unknown", "missing_cleanup_outcome", 0)
            };
            let wants_measurement = item.bytes.is_none()
                && outcome != "removed"
                && measure_cleanup_directory(&item.artifact);
            let sample = wants_measurement
                .then(|| state.directory_sizes.get(&item.artifact.id))
                .flatten()
                .filter(|(artifact, _, at)| {
                    same_measured_directory(artifact, &item.artifact)
                        && at.elapsed() < DIRECTORY_MEASUREMENT_REFRESH
                });
            let measured = item
                .bytes
                .or_else(|| sample.and_then(|(_, bytes, _)| *bytes));
            if outcome != "removed" {
                let bytes = measured.unwrap_or(0);
                let unmeasured = usize::from(measured.is_none());
                disk_usage.measured_bytes = disk_usage.measured_bytes.saturating_add(bytes);
                disk_usage.unmeasured_items += unmeasured;
                if outcome == "would_remove" {
                    disk_usage.reclaimable_bytes =
                        disk_usage.reclaimable_bytes.saturating_add(bytes);
                } else {
                    disk_usage.held_bytes = disk_usage.held_bytes.saturating_add(bytes);
                    let held = disk_usage
                        .held_by_reason
                        .entry(reason.to_owned())
                        .or_default();
                    held.items += 1;
                    held.measured_bytes = held.measured_bytes.saturating_add(bytes);
                    held.unmeasured_items += unmeasured;
                }
            }
            let class = sweep
                .bytes_by_class
                .entry(item.artifact.cleanup_byte_class().to_owned())
                .or_default();
            if let Some(size) = measured {
                if item.verdict == "safe" {
                    class.planned = class.planned.saturating_add(size);
                }
                match outcome {
                    "would_remove" => class.would_remove = class.would_remove.saturating_add(size),
                    "kept" => class.kept = class.kept.saturating_add(size),
                    _ => {}
                }
            } else {
                class.unmeasured += 1;
            }
            class.removed = class.removed.saturating_add(reclaimed);
            match outcome {
                "would_remove" => sweep.would_remove += 1,
                "removed" => sweep.removed += 1,
                "kept" => sweep.kept += 1,
                _ => sweep.unknown += 1,
            }
            let mut data = json!({
                "artifact_id": item.artifact.id,
                "agent": item.artifact.agent,
                "generation": item.artifact.generation,
                "kind": item.artifact.kind,
                "path": policy.redact_bounded(&item.artifact.path, 384),
                "outcome": outcome,
                "reason": reason,
                "bytes": measured,
                "bytes_reclaimed": reclaimed,
            });
            if let Some(detail) = &item.detail {
                data["detail"] = json!(detail);
            }
            let needs_measurement = wants_measurement && sample.is_none();
            if needs_measurement || state.directory_measurements.contains_key(&item.artifact.id) {
                let pending = needs_measurement.then(|| (plan.plan_id.clone(), data.clone()));
                measurement_updates.push((item.artifact.clone(), pending));
            }
            let digest = (settled.is_none() && matches!(outcome, "kept" | "would_remove"))
                .then(|| eliot_core::canonical_json_sha256(&data))
                .transpose()
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "automatic cleanup observation could not be hashed",
                    )
                })?;
            observations.push((item.artifact.id.clone(), data, digest));
        }
        sweep.disk_usage = Some(disk_usage);
        if observations.is_empty() {
            return Ok(sweep);
        }
        let mut changed = Vec::new();
        let mut cache_updates = Vec::new();
        for (id, data, digest) in observations {
            if digest.is_none_or(|digest| {
                state
                    .reported_observations
                    .get(&id)
                    .is_none_or(|(previous, _)| *previous != digest)
            }) {
                changed.push(data);
            }
            cache_updates.push((id, digest));
        }
        if !changed.is_empty() {
            let event = store.record_automatic_cleanup(
                json!({"plan_id": plan.plan_id, "items": changed}),
                now,
            )?;
            self.publish_locked(&[event]);
        }
        state.refresh_observations(cache_updates);
        let mut requests = Vec::new();
        for (artifact, pending) in measurement_updates {
            if let Some((running, observation)) = state.directory_measurements.get_mut(&artifact.id)
            {
                *observation = if same_measured_directory(running, &artifact) {
                    pending
                } else {
                    None
                };
            } else if pending.is_some()
                && state.directory_measurements.len() < MAX_DIRECTORY_MEASUREMENTS
            {
                requests.push(artifact.clone());
                state
                    .directory_measurements
                    .insert(artifact.id.clone(), (artifact, pending));
            }
        }
        drop(state);
        drop(store);
        for artifact in requests {
            self.start_directory_measurement(artifact);
        }
        Ok(sweep)
    }

    /// An advisory read may remain blocked in the filesystem. Give it a
    /// reserved slot and a separate thread so it cannot hold up cleanup,
    /// exhaust Tokio's blocking pool, or hold up runtime shutdown.
    fn start_directory_measurement(&self, artifact: ArtifactView) {
        let id = artifact.id.clone();
        let router = self.clone();
        let runtime = tokio::runtime::Handle::current();
        if std::thread::Builder::new()
            .name("cleanup-measurement".to_owned())
            .spawn(move || {
                let bytes = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let path = runtime
                        .block_on(router.cleanup_measurement_path(&artifact))
                        .ok()??;
                    super::disk_usage::advisory_directory_bytes(path.path(), &artifact.identity)
                        .ok()
                }))
                .ok()
                .flatten();
                runtime.spawn(async move {
                    if let Err(error) = router.publish_directory_measurement(artifact, bytes).await
                    {
                        crate::logging::record(
                            &router.secret_policy_snapshot(),
                            "daemon.cleanup_measurement_failed",
                            &[],
                            Some(&error),
                        );
                    }
                });
            })
            .is_err()
        {
            self.inner
                .automatic_cleanup
                .lock_recover()
                .directory_measurements
                .remove(&id);
        }
    }

    async fn publish_directory_measurement(
        &self,
        artifact: ArtifactView,
        bytes: Option<u64>,
    ) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        let mut state = self.inner.automatic_cleanup.lock_recover();
        let Some((_, Some((plan_id, mut observation)))) =
            state.directory_measurements.remove(&artifact.id)
        else {
            return Ok(());
        };
        if !store.cleanup_artifact_matches_registration(&artifact)? {
            return Ok(());
        }
        if state.directory_sizes.len() >= MAX_REPORTED_CLEANUP_OBSERVATIONS
            && let Some(id) = state
                .directory_sizes
                .iter()
                .min_by_key(|(_, (_, _, at))| *at)
                .map(|(id, _)| id.clone())
        {
            state.directory_sizes.remove(&id);
        }
        if let Some(bytes) = bytes {
            observation["bytes"] = json!(bytes);
            let digest = eliot_core::canonical_json_sha256(&observation).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "automatic cleanup observation could not be hashed",
                )
            })?;
            let event = store.record_automatic_cleanup(
                json!({"plan_id": plan_id, "items": [observation]}),
                now_ms(),
            )?;
            self.publish_locked(&[event]);
            state.refresh_observations(vec![(artifact.id.clone(), Some(digest))]);
        }
        state
            .directory_sizes
            .insert(artifact.id.clone(), (artifact, bytes, Instant::now()));
        Ok(())
    }

    fn owner_decision_worktree_page(
        plan: &CleanupPlan,
        applied: Option<&CleanupApplyResponse>,
    ) -> Vec<(String, i64, String)> {
        plan.items
            .iter()
            .filter_map(|item| {
                if item.artifact.kind != ArtifactKind::Worktree {
                    return None;
                }
                let reason = if item.verdict != "safe" {
                    item.reason.as_str()
                } else {
                    applied
                        .and_then(|response| {
                            response.items.iter().find(|outcome| {
                                outcome.artifact_id == item.artifact.id
                                    && outcome.outcome == "skipped"
                            })
                        })?
                        .reason
                        .as_deref()?
                };
                Self::owner_decision_reason(reason).then(|| {
                    (
                        item.artifact.agent.clone(),
                        item.artifact.generation,
                        reason.to_owned(),
                    )
                })
            })
            .collect()
    }

    fn owner_decision_reason(reason: &str) -> bool {
        matches!(reason, "dirty" | "unmerged" | "untracked_or_ignored")
    }

    fn accumulate_automatic_cleanup_page(
        &self,
        page: AutomaticCleanupSweep,
        first_page: bool,
        complete: bool,
        owner_decisions: Vec<(String, i64, String)>,
    ) -> Option<AutomaticCleanupProgress> {
        let mut state = self.inner.automatic_cleanup.lock_recover();
        let new_sweep = || AutomaticCleanupProgress {
            summary: AutomaticCleanupSweep {
                plan_only: true,
                ..Default::default()
            },
            ..Default::default()
        };
        if first_page {
            state.active_sweep = Some(new_sweep());
        }
        let progress = state.active_sweep.get_or_insert_with(new_sweep);
        progress.summary.finished_at = page.finished_at;
        progress.summary.enabled = page.enabled;
        progress.summary.plan_only &= page.plan_only;
        progress.summary.planned += page.planned;
        progress.summary.would_remove += page.would_remove;
        progress.summary.removed += page.removed;
        progress.summary.kept += page.kept;
        progress.summary.unknown += page.unknown;
        for (class, bytes) in page.bytes_by_class {
            progress
                .summary
                .bytes_by_class
                .entry(class)
                .or_default()
                .accumulate(bytes);
        }
        if let Some(page) = page.disk_usage {
            let report = progress
                .summary
                .disk_usage
                .get_or_insert_with(CleanupDiskUsage::default);
            report.measured_bytes = report.measured_bytes.saturating_add(page.measured_bytes);
            report.reclaimable_bytes = report
                .reclaimable_bytes
                .saturating_add(page.reclaimable_bytes);
            report.held_bytes = report.held_bytes.saturating_add(page.held_bytes);
            report.unmeasured_items = report
                .unmeasured_items
                .saturating_add(page.unmeasured_items);
            for (reason, usage) in page.held_by_reason {
                let held = report.held_by_reason.entry(reason).or_default();
                held.items = held.items.saturating_add(usage.items);
                held.measured_bytes = held.measured_bytes.saturating_add(usage.measured_bytes);
                held.unmeasured_items =
                    held.unmeasured_items.saturating_add(usage.unmeasured_items);
            }
        }
        progress.owner_decision_worktrees = progress
            .owner_decision_worktrees
            .saturating_add(owner_decisions.len());
        let remaining = MAX_SWEEP_OWNER_DECISIONS - progress.owner_decisions.len();
        progress
            .owner_decisions
            .extend(owner_decisions.into_iter().take(remaining));
        if !complete {
            return None;
        }
        state.active_sweep.take()
    }

    async fn notify_automatic_cleanup_sweep(&self, sweep: &AutomaticCleanupSweep) -> Result<()> {
        let enablement = match (sweep.enabled, sweep.plan_only) {
            (true, true) => "Automatic cleanup is enabled. This first sweep was plan-only.",
            (true, false) => "Automatic cleanup is enabled.",
            (false, _) => "Set automation.auto_cleanup = true to apply.",
        };
        let message = format!(
            "{} worktrees/artifacts planned for removal. Would remove {}, removed {}, kept {}, unknown {}. {enablement}",
            sweep.planned, sweep.would_remove, sweep.removed, sweep.kept, sweep.unknown
        );
        let id = ulid::Ulid::generate().to_string();
        let mut progress = self.progress_receiver();
        let request = json!({
            "id": id,
            "verb": "notify",
            "args": {
                "title": "Automatic cleanup sweep",
                "message": message,
            },
        });
        self.submit(&request, &Principal::Owner, "daemon.archive")
            .await?;
        timeout(Duration::from_secs(10), async {
            loop {
                let state = self
                    .inner
                    .store
                    .lock()
                    .await
                    .get_command(&id)?
                    .map(|c| c.state);
                match state {
                    Some(CommandState::Applied) => return Ok(()),
                    Some(state) if state.is_terminal() => {
                        return Err(Error::new(
                            ErrorCode::CleanupNoticeFailed,
                            "Owner cleanup notice did not apply",
                        ));
                    }
                    _ => {}
                }
                progress.changed().await.map_err(|_| {
                    Error::new(
                        ErrorCode::Unavailable,
                        "Owner cleanup notice settlement is unavailable",
                    )
                })?;
            }
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "Owner cleanup notice settlement timed out",
            )
        })?
    }

    pub(super) async fn prepare_chat_directory(&self, command: &Command) -> Result<()> {
        self.prepare_chat_directory_once(command)
            .await
            .map_err(|error| {
                swarm_preparation_failure(
                    error,
                    "router.dispatch.prepare_chat",
                    "Swarm's chat directory preparation refused the launch before dispatch",
                )
            })
    }

    async fn prepare_chat_directory_once(&self, command: &Command) -> Result<()> {
        let store = self.inner.store.lock().await;
        let agent = store
            .get_agent(
                command
                    .target
                    .as_deref()
                    .ok_or_else(|| Error::new(ErrorCode::Invalid, "chat Agent absent"))?,
            )?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "chat Agent absent"))?;
        if !agent.chat {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "chat binding absent",
            ));
        }
        let path = agent
            .workspace
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "chat workspace absent"))?;
        if let Some(known) = store.known_artifact_path(path)? {
            if known.agent != agent.id
                || known.identity != directory_identity(Path::new(path))?
                || known.purpose != "Swarm chat directory"
            {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "chat directory ownership changed",
                ));
            }
            return Ok(());
        }
        drop(store);
        let path = Path::new(path);
        let parent = path
            .parent()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "chat parent absent"))?;
        let parent = crate::platform::script_file::Directory::open(parent)?;
        let stand_parent_identity = command
            .args
            .get(eliot_store::STAND_CHAT_PARENT_IDENTITY_ARG)
            .and_then(Value::as_str);
        if let Some(expected) = stand_parent_identity
            && parent.identity()? != expected
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "stand chat parent changed after admission",
            ));
        }
        let already_exists = || Error::new(ErrorCode::Conflict, "chat directory already exists");
        let directory = if let Some(expected) = stand_parent_identity {
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "chat directory name absent"))?;
            let directory = crate::stand_cleanup::prepare_stand_chat_directory(
                &self.inner.data_root,
                &parent,
                name,
                Some(expected),
            )?
            .ok_or_else(already_exists)?;
            private_chat_root(&directory.path)?;
            directory
        } else {
            if !create_chat_directory(path)? {
                return Err(already_exists());
            }
            Directory::open(&private_chat_root(path)?)?
        };
        drop(parent);
        self.inner
            .store
            .lock()
            .await
            .record_created_artifact(ArtifactView {
                reconciliation: None,
                id: ulid::Ulid::generate().to_string(),
                agent: agent.id,
                generation: agent.generation,
                project: String::new(),
                tree: Vec::new(),
                path: directory.path.to_string_lossy().into_owned(),
                kind: ArtifactKind::Other,
                purpose: "Swarm chat directory".to_owned(),
                identity: directory.identity()?,
                created_at: now_ms(),
                expires_at: None,
                state: "registered".to_owned(),
                git: None,
            })
    }

    pub(super) async fn prepare_agent_artifact_root(&self, agent: &Agent) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        if let Some(root) = store.agent_artifact_root(&agent.id, agent.generation)? {
            if directory_identity(Path::new(&root.path))? != root.identity {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "Agent artifact root changed",
                ));
            }
            return Ok(());
        }
        let config = crate::config::load_daemon_config(&self.inner.data_root)?;
        let parent = match config.artifact_roots.first() {
            Some(root) => std::fs::canonicalize(root)
                .map_err(|_| Error::new(ErrorCode::Unavailable, "artifact root unavailable"))?,
            None => {
                let root = self.inner.data_root.join("artifacts");
                std::fs::create_dir_all(&root).map_err(|_| {
                    Error::new(ErrorCode::Unavailable, "artifact parent unavailable")
                })?;
                std::fs::canonicalize(root).map_err(|_| {
                    Error::new(ErrorCode::Unavailable, "artifact parent unavailable")
                })?
            }
        };
        let parent = crate::platform::script_file::Directory::open(&parent)?;
        let directory = parent.create_directory(&format!("{}-{}", agent.id, agent.generation))?;
        let root = ArtifactView {
            reconciliation: None,
            id: ulid::Ulid::generate().to_string(),
            agent: agent.id.clone(),
            generation: agent.generation,
            project: agent.project.clone(),
            tree: Vec::new(),
            path: directory.path.to_string_lossy().into_owned(),
            kind: ArtifactKind::Other,
            purpose: "Swarm artifact root".to_owned(),
            identity: directory.identity()?,
            created_at: now_ms(),
            expires_at: None,
            state: "ownership_root".to_owned(),
            git: None,
        };
        store.record_created_artifact(root.clone())?;
        if store
            .agent_artifact_root(&agent.id, agent.generation)?
            .as_ref()
            .map(|row| (&row.path, &row.identity))
            != Some((&root.path, &root.identity))
        {
            return Err(Error::new(
                ErrorCode::Conflict,
                "artifact root custody could not be committed",
            ));
        }
        Ok(())
    }

    pub(super) async fn record_agent_artifacts(&self, agent: &Agent) -> Result<()> {
        match self.backfill_agent_artifacts(agent, false).await? {
            Some((_, error)) if error.code != ErrorCode::AlreadyAbsent => Err(error),
            _ => Ok(()),
        }
    }

    async fn backfill_agent_artifacts(
        &self,
        agent: &Agent,
        planning: bool,
    ) -> Result<Option<(String, Error)>> {
        let store = self.inner.store.lock().await;
        let workspace = store.get_workspace(&agent.id)?;
        let worktree_recorded = if planning && let Some(workspace) = &workspace {
            let worktree = store.known_artifact_path(&workspace.worktree_path)?;
            if let Some(worktree) = worktree.filter(|row| {
                row.agent == agent.id
                    && row.generation == agent.generation
                    && row.kind == ArtifactKind::Worktree
                    && row.state == "registered"
            }) && let Ok(git) = check_worktree_binding(&worktree, workspace)
            {
                let branch = format!("{}::refs/heads/{}", git.common, git.branch);
                store.known_artifact_path(&branch)?.is_some_and(|row| {
                    row.agent == agent.id
                        && row.generation == agent.generation
                        && row.state == "registered"
                        && row.kind == ArtifactKind::Branch
                })
            } else {
                false
            }
        } else {
            false
        };
        drop(store);
        let mut known = Vec::new();
        let mut issue = None;
        if let Some(workspace) = workspace
            && workspace.target_generation == agent.generation
            && (workspace.phase == WorkspacePhase::Ready
                || workspace.phase == WorkspacePhase::Failed
                    && std::fs::symlink_metadata(&workspace.worktree_path).is_ok())
        {
            let path = workspace.worktree_path.clone();
            if !worktree_recorded
                && let Err(error) = self
                    .collect_worktree_artifacts(agent, workspace, &mut known)
                    .await
            {
                issue = Some((path, error));
            }
        } else if let Some(root) = &agent.workspace
            && self
                .inner
                .store
                .lock()
                .await
                .artifact_workspace_exclusive(root)?
        {
            for relative in agent
                .profile_snapshot
                .get("scratch")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                let path = Path::new(root).join(relative);
                if let Ok(identity) = directory_identity(&path)
                    && let Ok(path) = self
                        .checked_artifact_path(agent, &path.to_string_lossy())
                        .await
                {
                    known.push(ArtifactView {
                        reconciliation: None,
                        id: ulid::Ulid::generate().to_string(),
                        agent: agent.id.clone(),
                        generation: agent.generation,
                        project: agent.project.clone(),
                        tree: Vec::new(),
                        path: path.to_string_lossy().into_owned(),
                        kind: ArtifactKind::Build,
                        purpose: "frozen profile scratch".to_owned(),
                        identity,
                        created_at: agent.created_at,
                        expires_at: None,
                        state: "registered".to_owned(),
                        git: None,
                    });
                }
            }
        }
        // Exactly the Agent's frozen CARGO_TARGET_DIR, and only when it lies
        // outside the agent workspace: inside, worktree deletion already
        // covers it. Admission still requires a configured artifact root or
        // the agent's own temp root; otherwise the value stays frozen but
        // unrecorded, never force-deleted.
        if let Some(target) = agent
            .profile_snapshot
            .get("target_dir")
            .and_then(Value::as_str)
        {
            let target_path = Path::new(target);
            let outside = match &agent.workspace {
                Some(workspace) => match (
                    std::fs::canonicalize(workspace),
                    std::fs::canonicalize(target_path),
                ) {
                    (Ok(root), Ok(target)) => target != root && !target.starts_with(&root),
                    (Err(error), Ok(_)) if error.kind() == std::io::ErrorKind::NotFound => true,
                    _ => false,
                },
                None => true,
            };
            if outside
                && let Ok(identity) = directory_identity(target_path)
                && let Ok(path) = self
                    .checked_artifact_path(agent, &target_path.to_string_lossy())
                    .await
            {
                known.push(ArtifactView {
                    reconciliation: None,
                    id: ulid::Ulid::generate().to_string(),
                    agent: agent.id.clone(),
                    generation: agent.generation,
                    project: agent.project.clone(),
                    tree: Vec::new(),
                    path: path.to_string_lossy().into_owned(),
                    kind: ArtifactKind::Build,
                    purpose: "frozen CARGO_TARGET_DIR".to_owned(),
                    identity,
                    created_at: agent.created_at,
                    expires_at: None,
                    state: "registered".to_owned(),
                    git: None,
                });
            }
        }
        if let Some(session) = native_session_artifact(agent) {
            known.push(session);
        }
        // Branches outlive their worktree: re-resolve every retained tip
        // through its own binding so the ledger tracks the live branch even
        // after cleanup removed the checkout apply verifies against.
        // Undecodable ledger rows come back fenced with a count instead of
        // failing the listing; report the count and reconcile the rest.
        let retained = self
            .inner
            .store
            .lock()
            .await
            .registered_branches(&agent.id, agent.generation)?;
        if retained.unusable > 0 {
            let error = Error::new(
                ErrorCode::SourceIntegrity,
                format!(
                    "branch ledger has {} undecodable row{} for this generation",
                    retained.unusable,
                    if retained.unusable == 1 { "" } else { "s" },
                ),
            );
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.branch_ledger_unusable",
                &[
                    ("agent", agent.id.as_str()),
                    ("generation", &agent.generation.to_string()),
                ],
                Some(&error),
            );
        }
        let mut branch_updates = Vec::new();
        for row in retained.rows {
            let Some(git) = row.git.clone() else { continue };
            if planning
                && !self
                    .inner
                    .store
                    .lock()
                    .await
                    .cleanup_agent_quiescent(&row)?
            {
                continue;
            }
            if self.require_cleanup_ownership(&row).await.is_err() {
                continue;
            }
            let probe = crate::git_monitor::GitProbe::new()?;
            let Ok(tip) = probe
                .workspace_command(
                    Path::new(&git.common),
                    &[
                        "rev-parse",
                        "--verify",
                        &format!("refs/heads/{}", git.branch),
                    ],
                    Instant::now() + Duration::from_secs(5),
                )
                .await
            else {
                continue;
            };
            if tip.code != 0 {
                continue;
            }
            let tip = String::from_utf8_lossy(&tip.stdout).trim().to_owned();
            if tip.is_empty() || tip == row.identity {
                continue;
            }
            branch_updates.push((row, tip));
        }
        let mut store = self.inner.store.lock().await;
        for artifact in known {
            store.record_known_artifact(artifact)?;
        }
        for (branch, tip) in branch_updates {
            if let Err(error) = store.refresh_cleanup_branch_tip(&branch, &tip)
                && error.code != ErrorCode::IdentityChanged
            {
                return Err(error);
            }
        }
        Ok(issue)
    }

    async fn collect_worktree_artifacts(
        &self,
        agent: &Agent,
        workspace: eliot_core::WorkspacePreparation,
        known: &mut Vec<ArtifactView>,
    ) -> Result<()> {
        crate::workspaces::require_managed_cleanup_path(
            &self.inner.data_root,
            Path::new(&workspace.worktree_path),
        )?;
        match std::fs::symlink_metadata(&workspace.worktree_path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(Error::new(
                    ErrorCode::AlreadyAbsent,
                    "managed worktree directory is absent",
                ));
            }
            Err(error) => {
                return Err(Error::new(
                    ErrorCode::PlatformIo,
                    format!("inspect managed worktree: {error}"),
                ));
            }
            Ok(_) => {}
        }
        let probe = crate::git_monitor::GitProbe::new()?;
        let admin = probe
            .workspace_command(
                Path::new(&workspace.worktree_path),
                &["rev-parse", "--path-format=absolute", "--git-dir"],
                Instant::now() + Duration::from_secs(5),
            )
            .await?;
        if admin.code != 0 {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "worktree administration path unavailable",
            ));
        }
        let admin = std::str::from_utf8(&admin.stdout)
            .map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    "worktree administration path is not Unicode",
                )
            })?
            .trim_end_matches(['\r', '\n']);
        let admin = std::fs::canonicalize(admin).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "worktree administration path unavailable",
            )
        })?;
        let common = std::fs::canonicalize(&workspace.repo_common_dir).map_err(|_| {
            Error::new(
                ErrorCode::Unavailable,
                "worktree common directory unavailable",
            )
        })?;
        if admin.parent() != Some(common.join("worktrees").as_path()) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "worktree administration escaped common directory",
            ));
        }
        let git = CleanupGitBinding {
            repo: workspace.repo_path,
            common: common.to_string_lossy().into_owned(),
            branch: workspace.requested_branch,
            worktree: workspace.worktree_path.clone(),
            admin: admin.to_string_lossy().into_owned(),
            admin_identity: directory_identity(&admin)?,
            planned_tip: None,
        };
        known.push(ArtifactView {
            reconciliation: None,
            id: ulid::Ulid::generate().to_string(),
            agent: agent.id.clone(),
            generation: agent.generation,
            project: agent.project.clone(),
            tree: Vec::new(),
            path: workspace.worktree_path.clone(),
            kind: ArtifactKind::Worktree,
            purpose: "Swarm managed worktree".to_owned(),
            identity: directory_identity(Path::new(&workspace.worktree_path))?,
            created_at: agent.created_at,
            expires_at: None,
            state: "registered".to_owned(),
            git: Some(git.clone()),
        });
        let branch_ref = format!("refs/heads/{}", git.branch);
        let oid = probe
            .workspace_command(
                Path::new(&git.repo),
                &["rev-parse", "--verify", &branch_ref],
                Instant::now() + Duration::from_secs(5),
            )
            .await?;
        if oid.code == 0 {
            known.push(ArtifactView {
                reconciliation: None,
                id: ulid::Ulid::generate().to_string(),
                agent: agent.id.clone(),
                generation: agent.generation,
                project: agent.project.clone(),
                tree: Vec::new(),
                path: format!("{}::{branch_ref}", git.common),
                kind: ArtifactKind::Branch,
                purpose: "Swarm managed branch".to_owned(),
                identity: String::from_utf8_lossy(&oid.stdout).trim().to_owned(),
                created_at: agent.created_at,
                expires_at: None,
                state: "registered".to_owned(),
                git: Some(git),
            });
        }
        Ok(())
    }

    async fn checked_artifact_path(&self, agent: &Agent, path: &str) -> Result<PathBuf> {
        let path = Path::new(path);
        validate_cleanup_path(path)?;
        directory_identity(path)?;
        let canonical = std::fs::canonicalize(path)
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "artifact directory unavailable"))?;
        let daemon_root = std::fs::canonicalize(&self.inner.data_root)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "daemon root unavailable"))?;
        let owned = self
            .inner
            .store
            .lock()
            .await
            .agent_artifact_root(&agent.id, agent.generation)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "Agent has no Swarm-created artifact root",
                )
            })?;
        let own_temp = std::fs::canonicalize(&owned.path)
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "Agent artifact root unavailable"))?;
        if directory_identity(&own_temp)? != owned.identity {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Agent artifact root changed",
            ));
        }
        if (canonical == daemon_root || daemon_root.starts_with(&canonical))
            || (canonical.starts_with(&daemon_root) && !canonical.starts_with(&own_temp))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "daemon data and configuration are protected",
            ));
        }
        require_cleanup_outside_native_home(&canonical)?;
        let chat_directory = if agent.chat {
            let identity = directory_identity(&canonical)?;
            if let Some(workspace) = agent.workspace.as_deref() {
                if directory_identity(Path::new(workspace)).ok().as_ref() == Some(&identity) {
                    self.inner
                        .store
                        .lock()
                        .await
                        .known_artifact_path(workspace)?
                        .is_some_and(|artifact| {
                            artifact.agent == agent.id
                                && artifact.generation == agent.generation
                                && artifact.purpose == "Swarm chat directory"
                                && artifact.identity == identity
                        })
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            false
        };
        if !chat_directory && (canonical == own_temp || !canonical.starts_with(&own_temp)) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "artifact is outside the Agent generation's Swarm-created root",
            ));
        }
        Ok(canonical)
    }

    fn selected_agent_artifact_root(&self, agent: &Agent) -> Result<PathBuf> {
        let config = crate::config::load_daemon_config(&self.inner.data_root)?;
        let parent = config
            .artifact_roots
            .first()
            .map(PathBuf::from)
            .unwrap_or_else(|| self.inner.data_root.join("artifacts"));
        let parent = std::fs::canonicalize(parent)
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "selected artifact root unavailable"))?;
        std::fs::canonicalize(parent.join(format!("{}-{}", agent.id, agent.generation)))
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "Agent artifact root unavailable"))
    }

    fn current_managed_worktree_path(&self, path: &str) -> Result<PathBuf> {
        crate::workspaces::require_managed_cleanup_path(&self.inner.data_root, Path::new(path))?;
        std::fs::canonicalize(path)
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "managed worktree unavailable"))
    }

    async fn checked_cleanup_artifact_path(
        &self,
        agent: &Agent,
        artifact: &ArtifactView,
        allow_fenced_root: bool,
    ) -> Result<PathBuf> {
        if artifact.purpose == SWARM_CARGO_TARGET_ARTIFACT_PURPOSE
            || (is_stand_artifact(artifact) && artifact.generation != agent.generation)
        {
            return self.checked_owned_cleanup_child(artifact).await;
        }
        if artifact.kind == ArtifactKind::Other
            && artifact.state == "ownership_root"
            && artifact.purpose == SWARM_ARTIFACT_ROOT_PURPOSE
        {
            return self
                .checked_owned_artifact_root(agent, artifact, allow_fenced_root)
                .await;
        }
        if artifact.kind == ArtifactKind::Other && artifact.purpose == SWARM_PLUGIN_INSTANCE_PURPOSE
        {
            return self.checked_plugin_instance_path(agent, artifact);
        }
        if ownership::is_retired_opencode_store(artifact) {
            // require_cleanup_ownership pins and checks this exact path.
            return Ok(PathBuf::from(&artifact.path));
        }
        self.checked_artifact_path(agent, &artifact.path).await
    }

    async fn checked_owned_artifact_root(
        &self,
        agent: &Agent,
        artifact: &ArtifactView,
        allow_fenced_unknown: bool,
    ) -> Result<PathBuf> {
        if artifact.kind != ArtifactKind::Other
            || artifact.state != "ownership_root"
            || artifact.purpose != SWARM_ARTIFACT_ROOT_PURPOSE
            || artifact.agent != agent.id
            || artifact.generation != agent.generation
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "owned artifact root binding changed",
            ));
        }
        let store = self.inner.store.lock().await;
        let current = store.known_artifact_path(&artifact.path)?.ok_or_else(|| {
            Error::new(ErrorCode::NotAllowed, "Agent artifact root is not retained")
        })?;
        if current.id != artifact.id
            || current.agent != artifact.agent
            || current.generation != artifact.generation
            || current.path != artifact.path
            || current.identity != artifact.identity
            || current.kind != artifact.kind
            || current.purpose != artifact.purpose
            || !(current.state == "ownership_root"
                || (allow_fenced_unknown && current.state == "unknown"))
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "owned artifact root readback changed",
            ));
        }
        if current.state == "ownership_root" {
            let owned = store
                .agent_artifact_root(&agent.id, agent.generation)?
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotAllowed, "Agent artifact root is not owned")
                })?;
            if owned.id != artifact.id
                || owned.path != artifact.path
                || owned.identity != artifact.identity
            {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "owned artifact root binding changed",
                ));
            }
        } else if !allow_fenced_unknown {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "unknown artifact root is not eligible for cleanup",
            ));
        }
        drop(store);
        let source = Path::new(&artifact.path);
        validate_cleanup_path(source)?;
        directory_identity(source)?;
        let path = std::fs::canonicalize(source)
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "Agent artifact root unavailable"))?;
        if path != self.selected_agent_artifact_root(agent)?
            || crate::platform::script_file::directory_identity(&path)? != artifact.identity
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "owned artifact root is outside the selected current root",
            ));
        }
        require_cleanup_outside_native_home(&path)?;
        Ok(path)
    }

    fn checked_plugin_instance_path(
        &self,
        agent: &Agent,
        artifact: &ArtifactView,
    ) -> Result<PathBuf> {
        if artifact.agent != agent.id || artifact.generation != agent.generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "plugin artifact generation changed",
            ));
        }
        let data_root = std::fs::canonicalize(&self.inner.data_root)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "daemon root unavailable"))?;
        let plugin_root = std::fs::canonicalize(data_root.join("plugins"))
            .map_err(|_| Error::new(ErrorCode::NotAllowed, "plugin instance root unavailable"))?;
        if plugin_root.parent() != Some(data_root.as_path())
            || plugin_root.file_name().and_then(|name| name.to_str()) != Some("plugins")
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "plugin instance root is outside this daemon data directory",
            ));
        }
        let path = std::fs::canonicalize(&artifact.path).map_err(|_| {
            Error::new(
                ErrorCode::NotAllowed,
                "plugin instance directory unavailable",
            )
        })?;
        if path.parent() != Some(plugin_root.as_path()) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "plugin instance is outside this daemon's plugin root",
            ));
        }
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "plugin instance name is invalid"))?;
        let prefix = format!("{}-g{}-", agent.id, agent.generation);
        let suffix = name.strip_prefix(&prefix).ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "plugin instance generation is invalid",
            )
        })?;
        let instance_id = ulid::Ulid::from_string(suffix).map_err(|_| {
            Error::new(ErrorCode::NotAllowed, "plugin instance identity is invalid")
        })?;
        if instance_id.to_string() != suffix
            || crate::platform::script_file::directory_identity(&path)? != artifact.identity
        {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "plugin instance directory binding changed",
            ));
        }
        Ok(path)
    }

    async fn automatic_cleanup_path_is_managed(
        &self,
        agent: &Agent,
        artifact: &ArtifactView,
        allow_fenced_root: bool,
    ) -> Result<bool> {
        if artifact.is_owned_cleanup_child() {
            return self
                .checked_owned_cleanup_child(artifact)
                .await
                .map(|_| true);
        }
        match artifact.kind {
            ArtifactKind::Worktree => {
                if artifact.agent != agent.id || artifact.generation != agent.generation {
                    return Ok(false);
                }
                self.current_managed_worktree_path(&artifact.path)
                    .map(|_| true)
            }
            ArtifactKind::Build
            | ArtifactKind::DataDir
            | ArtifactKind::Temp
            | ArtifactKind::Other => {
                if artifact.state == "ownership_root"
                    && artifact.purpose == SWARM_ARTIFACT_ROOT_PURPOSE
                {
                    return self
                        .checked_owned_artifact_root(agent, artifact, allow_fenced_root)
                        .await
                        .map(|_| true);
                }
                if artifact.purpose == SWARM_PLUGIN_INSTANCE_PURPOSE {
                    return self
                        .checked_plugin_instance_path(agent, artifact)
                        .map(|_| true);
                }
                if artifact.agent != agent.id || artifact.generation != agent.generation {
                    return Ok(false);
                }
                let selected_root = self.selected_agent_artifact_root(agent)?;
                let owned = self
                    .inner
                    .store
                    .lock()
                    .await
                    .agent_artifact_root(&agent.id, agent.generation)?;
                let Some(owned) = owned else {
                    return Ok(false);
                };
                let owned_path = std::fs::canonicalize(&owned.path).map_err(|_| {
                    Error::new(ErrorCode::NotAllowed, "Agent artifact root unavailable")
                })?;
                if owned_path != selected_root
                    || crate::platform::script_file::directory_identity(&owned_path)?
                        != owned.identity
                {
                    return Ok(false);
                }
                let path = self.checked_artifact_path(agent, &artifact.path).await?;
                Ok(path != selected_root && path.starts_with(&selected_root))
            }
            ArtifactKind::Branch
            | ArtifactKind::NativeSession
            | ArtifactKind::ProjectRegistration => Ok(false),
        }
    }

    async fn automatic_cleanup_keep_reason(
        &self,
        artifact: &ArtifactView,
        retention_ms: i64,
        now: i64,
        allow_fenced_root: bool,
    ) -> Result<Option<ErrorCode>> {
        if artifact.state == "unknown" {
            return Ok(Some(ErrorCode::OwnerReviewRequired));
        }
        let cargo_cache = is_cargo_target_artifact(artifact);
        let (agent, ended_at) = {
            let store = self.inner.store.lock().await;
            let Some(agent) = store.get_agent(&artifact.agent)? else {
                return Ok(Some(ErrorCode::AgentMissing));
            };
            if agent.generation != artifact.generation && !artifact.is_owned_cleanup_child() {
                return Ok(Some(ErrorCode::StaleGeneration));
            }
            if !(agent.state.is_terminal()
                || (cargo_cache && agent.archived && agent.state == AgentState::Idle))
            {
                return Ok(Some(ErrorCode::AgentNotTerminal));
            }
            if artifact.kind == ArtifactKind::Worktree && agent.parent.is_some() {
                return Ok(Some(ErrorCode::ChildCompletionOnly));
            }
            let ended_at = if cargo_cache {
                None
            } else {
                Some(store.terminal_agent_end_time(&agent)?)
            };
            (agent, ended_at)
        };
        // An explicit expiry only extends retention; it never shortens it.
        if let Some(expires_at) = artifact.expires_at
            && now < expires_at
        {
            return Ok(Some(if is_stand_artifact(artifact) {
                ErrorCode::StandNotExpired
            } else {
                ErrorCode::NotExpired
            }));
        }
        let cutoff = now.saturating_sub(retention_ms);
        let too_young =
            ended_at.is_some_and(|ended_at| artifact.created_at >= cutoff || ended_at >= cutoff);
        if too_young && artifact.kind != ArtifactKind::Worktree {
            return Ok(Some(ErrorCode::RetentionAge));
        }
        if artifact.state == "ownership_root" {
            if artifact.kind != ArtifactKind::Other
                || artifact.purpose != SWARM_ARTIFACT_ROOT_PURPOSE
            {
                return Ok(Some(ErrorCode::OwnershipRootUnverified));
            }
            if self
                .inner
                .store
                .lock()
                .await
                .cleanup_root_has_descendants(artifact)?
            {
                return Ok(Some(ErrorCode::ArtifactRootHasDescendants));
            }
        }
        if matches!(
            artifact.kind,
            ArtifactKind::Branch | ArtifactKind::NativeSession
        ) {
            return Ok(Some(ErrorCode::ManualOnly));
        }
        match self
            .automatic_cleanup_path_is_managed(&agent, artifact, allow_fenced_root)
            .await
        {
            Ok(true) => Ok(too_young.then_some(ErrorCode::RetentionAge)),
            Ok(false) => Ok(Some(ErrorCode::OutsideManagedRoot)),
            Err(error) => Ok(Some(error.code)),
        }
    }

    pub(super) async fn artifact_register(
        &self,
        params: RpcParams<'_, ArtifactRegisterRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ArtifactView>> {
        let request: ArtifactRegisterRequest = params.decode_with(|raw| {
            coordination::decode_coordination_request(
                raw,
                &self.inner.secrets,
                "artifact.register",
                ArtifactRegisterRequest::validate,
            )
        })?;
        let name = principal_name(principal);
        let store = self.inner.store.lock().await;
        // Replay precedes filesystem reads, including after successful cleanup.
        if let Some(value) = store.cleanup_replay::<ArtifactView>(
            &name,
            &request.id,
            "artifact.register",
            params.as_value(),
        )? {
            return cleanup_reply(value);
        }
        let Principal::Agent { id, generation } = principal else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "only Agents register artifacts",
            ));
        };
        let agent = store
            .get_agent(id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent absent"))?;
        if agent.generation != *generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "Agent generation changed",
            ));
        }
        drop(store);
        let path = self.checked_artifact_path(&agent, &request.path).await?;
        let identity = directory_identity(&path)?;
        self.cleanup_check_git(&agent, &path, false).await?;
        let mut store = self.inner.store.lock().await;
        cleanup_reply(
            store.register_artifact(
                &name,
                &request,
                path.to_str().ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "artifact path is not Unicode")
                })?,
                &identity,
                now_ms(),
            )?,
        )
    }

    pub(super) async fn cleanup_plan(
        &self,
        params: RpcParams<'_, CleanupPlanRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<CleanupPlan>> {
        let request = params.decode_with(|raw| {
            coordination::decode_coordination_request(
                raw,
                &self.inner.secrets,
                "cleanup.plan",
                CleanupPlanRequest::validate,
            )
        })?;
        if let Some(cutoff) = request.stopped_older_than {
            require_owner(principal)?;
            return cleanup_reply(self.stopped_retirement_plan(&request, cutoff).await?);
        }
        if request.stopped_worktree_holds {
            if !matches!(principal, Principal::Owner) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "stopped worktree diagnostics require the Owner",
                ));
            }
            #[cfg(windows)]
            return cleanup_reply(self.stopped_worktree_holds_page(&request).await?);
            #[cfg(not(windows))]
            return Err(Error::new(
                ErrorCode::Unsupported,
                "tagged worktree cache diagnostics require Windows",
            ));
        }
        if let Some(agent) = &request.retire_native_store {
            if !matches!(principal, Principal::Owner) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "only the Owner can nominate a retired native store",
                ));
            }
            self.register_retired_opencode_store(agent).await?;
        }
        cleanup_reply(
            self.cleanup_plan_page(request, principal, None, false, None)
                .await?,
        )
    }

    async fn auto_cleanup_plan(
        &self,
        params: &Value,
        retention_ms: i64,
        retain_for_apply: bool,
    ) -> Result<CleanupPlan> {
        let request = coordination::decode_coordination_request(
            params,
            &self.inner.secrets,
            "cleanup.plan",
            CleanupPlanRequest::validate,
        )?;
        self.cleanup_plan_page(
            request,
            &Principal::Owner,
            Some(retention_ms),
            retain_for_apply,
            None,
        )
        .await
    }

    async fn cleanup_plan_page(
        &self,
        mut request: CleanupPlanRequest,
        principal: &Principal,
        auto_cleanup_after_ms: Option<i64>,
        retain_automatic_plan: bool,
        bulk_tally: Option<&mut CleanupTally>,
    ) -> Result<CleanupPlan> {
        let bulk = bulk_tally.is_some();
        let auto_cleanup = auto_cleanup_after_ms.is_some();
        let manual_listing = !auto_cleanup && !bulk;
        let owner = matches!(principal, Principal::Owner);
        let call_deadline = Instant::now() + Duration::from_secs(25);
        request.validate()?;
        if request.scope == CleanupScope::Default {
            request.scope = if owner {
                CleanupScope::All
            } else {
                CleanupScope::SelfTree
            };
        }
        if !cfg!(windows)
            || auto_cleanup
            || bulk
            || !matches!(principal, Principal::Owner)
            || !matches!(request.scope, CleanupScope::All | CleanupScope::Project)
            || request.older_than.is_some()
        {
            request.worktree_cache_boot = None;
        }
        let name = principal_name(principal);
        let mut page = request
            .continuation
            .as_deref()
            .map(PlanContinuation::decode)
            .transpose()?
            .unwrap_or_default();
        let mut plan = CleanupPlan {
            plan_id: ulid::Ulid::generate().to_string(),
            created_at: now_ms(),
            items: Vec::new(),
            worktree_caches: Vec::new(),
            held_worktrees: Vec::new(),
            inventory_issues: Vec::new(),
            truncated: false,
            continuation: None,
        };
        let age_order = manual_listing && request.older_than.is_some();
        let binding = cleanup_plan_request_binding(&name, &request, bulk, age_order)?;
        #[cfg(windows)]
        if let Some(boot) = &request.worktree_cache_boot {
            let current = eliot_client::daemon_info(&self.inner.data_root)?;
            if current
                .as_ref()
                .map(eliot_client::DaemonInfo::instance_id)
                .as_ref()
                != Some(boot)
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "cleanup preview daemon changed",
                ));
            }
        }
        if (age_order && page.snapshot_seq.is_some() && page.request_binding.is_none())
            || (request.continuation.is_some()
                && page.worktree_cache_boot != request.worktree_cache_boot)
            || page
                .request_binding
                .as_deref()
                .is_some_and(|saved| saved != binding.as_str())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "cleanup continuation is stale",
            ));
        }
        let lookup_deadline = call_deadline - CLEANUP_PLAN_MAX_PREFLIGHT;
        let lookup_timeout = || {
            Error::new(
                ErrorCode::InventoryTimeout,
                "cleanup inventory exceeded its lookup budget",
            )
        };
        if !manual_listing
            && page.snapshot_seq.is_none()
            && (page.owned_backfill_after != Some(0) || page.owned_root_scan.is_some())
            && self
                .backfill_owned_cleanup_children(
                    &mut page,
                    &binding,
                    &name,
                    request.project.as_deref(),
                    &mut plan.inventory_issues,
                )
                .await?
        {
            page.request_binding = Some(binding);
            plan.truncated = true;
            plan.continuation = Some(page.encode()?);
            return Ok(plan);
        }
        if bulk && page.snapshot_seq.is_none() {
            // Backfill within one slice, then freeze the inventory on the
            // first candidate page. Large or slow fleets resume the backfill.
            page.backfill_after = match self
                .backfill_cleanup_inventory(
                    &name,
                    &request,
                    page.backfill_after,
                    &mut plan.inventory_issues,
                )
                .await
            {
                Ok(after) => after,
                Err(error) => match bulk_tally {
                    Some(tally) => {
                        jobs::record_page_error(tally, &error);
                        None
                    }
                    None => return Err(error),
                },
            };
            if page.backfill_after.is_some() {
                page.request_binding = Some(binding);
                plan.truncated = true;
                plan.continuation = Some(page.encode()?);
                return Ok(plan);
            }
        }
        if manual_listing && (owner || request.scope == CleanupScope::SelfTree) {
            let (snapshot, issues) = timeout_at(lookup_deadline, self.inner.store.lock())
                .await
                .map_err(|_| lookup_timeout())?
                .cleanup_listing_snapshot(page.snapshot_seq, owner)?;
            page.snapshot_seq = Some(snapshot);
            plan.inventory_issues = issues;
        }
        let (safe_projects, kept_projects, regs_revision): (Vec<_>, Vec<_>, Option<String>) =
            if auto_cleanup || bulk {
                if page.safe_skipped != 0
                    || page.kept_skipped != 0
                    || page.regs_revision.is_some()
                    || page.safe_ids.is_some()
                    || page.kept_ids.is_some()
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "cleanup continuation is stale",
                    ));
                }
                (Vec::new(), Vec::new(), None)
            } else if owner {
                let (registrations, revision) =
                    timeout_at(lookup_deadline, self.plan_project_registrations(&request))
                        .await
                        .map_err(|_| lookup_timeout())??;
                let (safe, kept): (Vec<_>, Vec<_>) = registrations
                    .into_iter()
                    .partition(|item| item.verdict == "safe");
                if page.safe_skipped != 0
                    || page.kept_skipped != 0
                    || page.regs_revision.is_some()
                    || page.safe_ids.is_some()
                    || page.kept_ids.is_some()
                {
                    // Offsets index a project set by position: a changed
                    // settings revision restarts the whole listing instead
                    // of skipping into a different set.
                    if page.regs_revision != revision {
                        return Err(Error::new(
                            ErrorCode::Invalid,
                            "cleanup continuation is stale",
                        ));
                    }
                    // Verdicts move without touching the settings revision:
                    // a checkout appearing or disappearing reclassifies its
                    // project between kept and safe. The saved offsets would
                    // then skip or repeat a registration, so the ordered ids
                    // and verdict bands must still match exactly.
                    if !continuation_order_valid(&page, &revision, &safe, &kept) {
                        return Err(Error::new(
                            ErrorCode::Invalid,
                            "cleanup continuation is stale",
                        ));
                    }
                }
                (safe, kept, revision)
            } else {
                // The backfill cursor is not project state: Agents page the
                // fleet scan with it while carrying no registration offsets.
                if page.safe_skipped != 0
                    || page.kept_skipped != 0
                    || page.regs_revision.is_some()
                    || page.safe_ids.is_some()
                    || page.kept_ids.is_some()
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "cleanup continuation is stale",
                    ));
                }
                (Vec::new(), Vec::new(), None)
            };
        // The token pins the full ordered traversal behind the offsets, so
        // a reclassified project is detected on the next page instead of
        // skipping or repeating a registration. Non-owners never carry
        // project state: any such token in their hands is stale.
        let (safe_ids, kept_ids): (Option<Vec<String>>, Option<Vec<String>>) =
            if matches!(principal, Principal::Owner) && !auto_cleanup && !bulk {
                (
                    Some(project_ids(&safe_projects)),
                    Some(project_ids(&kept_projects)),
                )
            } else {
                (None, None)
            };
        let safe_total = safe_projects.len();
        let kept_total = kept_projects.len();
        let mut shown_safe = Vec::new();
        for item in safe_projects
            .into_iter()
            .skip(page.safe_skipped)
            .take(MAX_CLEANUP_ITEMS)
        {
            shown_safe.push(item);
        }
        let artifact_limit = MAX_CLEANUP_ITEMS - shown_safe.len();
        let mut inventory_cursor = page.clone();
        let eliot_store::CleanupInventoryPage {
            artifacts,
            inventory_issues,
            truncated: artifacts_truncated,
            snapshot_seq,
            next,
        } = loop {
            let inventory = if manual_listing {
                timeout_at(lookup_deadline, self.inner.store.lock())
                    .await
                    .map_err(|_| lookup_timeout())?
                    .cleanup_manual_inventory(
                        &name,
                        &request,
                        &inventory_cursor,
                        artifact_limit,
                        lookup_deadline.into_std(),
                    )?
            } else {
                self.inner.store.lock().await.cleanup_inventory(
                    &name,
                    &request,
                    &inventory_cursor,
                    artifact_limit,
                    auto_cleanup,
                    bulk,
                )?
            };
            if !manual_listing
                || !inventory.truncated
                || !inventory.artifacts.is_empty()
                || artifact_limit == 0
            {
                break inventory;
            }
            // A scoped listing can cross a slice with no authorized rows.
            // Continue inside the request against the same watermark.
            inventory_cursor.snapshot_seq = Some(inventory.snapshot_seq);
            inventory_cursor.inventory_key = Some(inventory.next);
            self.check_cleanup_worker_shutdown()?;
            tokio::task::yield_now().await;
        };
        plan.inventory_issues.extend(inventory_issues);
        let artifacts_total = artifacts.len();
        let artifact_keys: Vec<_> = artifacts.iter().map(|item| item.key).collect();
        let mut middle = Vec::new();
        if manual_listing {
            let mut artifacts = artifacts.into_iter();
            while !artifacts.as_slice().is_empty() {
                let deadline = Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
                if !middle.is_empty() && deadline > call_deadline {
                    break;
                }
                // Leave the unstarted suffix to the continuation. Every
                // started wave gets the same budget regardless of page size.
                let wave: Vec<_> =
                    futures_util::stream::iter(artifacts.by_ref().take(CLEANUP_BACKFILL_BATCH))
                        .map(|artifact| {
                            self.classify_manual_cleanup(
                                artifact.artifact,
                                deadline.min(call_deadline),
                            )
                        })
                        .buffered(CLEANUP_BACKFILL_BATCH)
                        .try_collect()
                        .await?;
                middle.extend(wave);
            }
        } else {
            for item in artifacts {
                let mut candidate = CleanupCandidate {
                    stopped_retirement: None,
                    artifact: item.artifact,
                    bytes: None,
                    verdict: "keep".to_owned(),
                    reason: "agent_not_quiescent".to_owned(),
                    detail: None,
                };
                let ownership_root = auto_cleanup
                    && candidate.artifact.kind == ArtifactKind::Other
                    && candidate.artifact.state == "ownership_root"
                    && candidate.artifact.purpose == SWARM_ARTIFACT_ROOT_PURPOSE;
                if candidate.artifact.state != "registered" && !ownership_root {
                    candidate.reason = candidate.artifact.state.clone();
                    middle.push(candidate);
                    continue;
                }
                if auto_cleanup
                    && call_deadline.saturating_duration_since(Instant::now())
                        < CLEANUP_PLAN_MAX_PREFLIGHT
                {
                    break;
                }
                if let Err(error) = self.require_cleanup_ownership(&candidate.artifact).await {
                    cleanup_plan_refusal(&mut candidate, bulk, error);
                    middle.push(candidate);
                    continue;
                }
                let mut retention_reason = None;
                if let Some(retention_ms) = auto_cleanup_after_ms {
                    match self
                        .automatic_cleanup_keep_reason(
                            &candidate.artifact,
                            retention_ms,
                            now_ms(),
                            false,
                        )
                        .await
                    {
                        Ok(Some(reason)) => {
                            if auto_cleanup
                                && candidate.artifact.kind == ArtifactKind::Worktree
                                && reason == ErrorCode::RetentionAge
                            {
                                // Classify age-ineligible worktrees too, so dirty
                                // and unmerged work remains visible with its size.
                                retention_reason = Some(reason);
                            } else {
                                candidate.reason = reason.as_str().to_owned();
                                middle.push(candidate);
                                continue;
                            }
                        }
                        Err(error) => {
                            candidate.reason = error.code.as_str().to_owned();
                            middle.push(candidate);
                            continue;
                        }
                        Ok(None) => {}
                    }
                }
                if auto_cleanup
                    && matches!(
                        candidate.artifact.kind,
                        ArtifactKind::Branch | ArtifactKind::NativeSession
                    )
                {
                    candidate.reason = "manual_only".to_owned();
                    middle.push(candidate);
                    continue;
                }
                if candidate.artifact.kind == ArtifactKind::Worktree {
                    if call_deadline.saturating_duration_since(tokio::time::Instant::now())
                        < CLEANUP_PLAN_MAX_PREFLIGHT
                    {
                        break;
                    }
                    self.classify_worktree(
                        &mut candidate,
                        auto_cleanup,
                        true,
                        retention_reason.is_some(),
                        Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT,
                    )
                    .await;
                    if bulk && cleanup_operation_failed(&candidate.reason) {
                        candidate.verdict = "failed".to_owned();
                    }
                    if candidate.verdict == "safe"
                        && candidate.reason != EARLY_RECLAIM
                        && let Some(reason) = retention_reason
                    {
                        candidate.verdict = "keep".to_owned();
                        candidate.reason = reason.as_str().to_owned();
                    }
                } else if candidate.artifact.kind == ArtifactKind::Branch {
                    if call_deadline.saturating_duration_since(tokio::time::Instant::now())
                        < CLEANUP_PLAN_MAX_PREFLIGHT
                    {
                        break;
                    }
                    if !self.cleanup_plan_agent_gate(&mut candidate, bulk).await? {
                        middle.push(candidate);
                        continue;
                    }
                    if let Err(error) = self
                        .classify_cleanup_branch(
                            &mut candidate,
                            Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT,
                        )
                        .await
                    {
                        cleanup_plan_refusal(&mut candidate, bulk, error);
                    }
                } else if candidate.artifact.kind == ArtifactKind::NativeSession {
                    if self.cleanup_plan_agent_gate(&mut candidate, bulk).await? {
                        candidate.verdict = "safe".to_owned();
                        candidate.reason = "native_archive_pending".to_owned();
                        candidate.bytes = None;
                    }
                } else if self.cleanup_plan_agent_gate(&mut candidate, bulk).await? {
                    if call_deadline.saturating_duration_since(tokio::time::Instant::now())
                        < CLEANUP_PLAN_MAX_PREFLIGHT
                    {
                        break;
                    }
                    let scan_budget = if bulk {
                        Duration::from_secs(120)
                    } else {
                        call_deadline.saturating_duration_since(Instant::now())
                    };
                    match self
                        .cleanup_preflight(&candidate.artifact, scan_budget)
                        .await
                    {
                        Ok((bytes, absent)) => {
                            candidate.verdict = "safe".to_owned();
                            candidate.reason = if absent {
                                "already_absent"
                            } else if ownership_root {
                                "terminal_owned_artifact_root"
                            } else if is_stand_artifact(&candidate.artifact) {
                                "expired_stand"
                            } else {
                                "terminal_owned_artifact"
                            }
                            .to_owned();
                            candidate.bytes = Some(bytes);
                        }
                        Err(error) => cleanup_plan_refusal(&mut candidate, bulk, error),
                    }
                }
                middle.push(candidate);
            }
        }
        let middle_len = middle.len();
        let (items, safe_shown, kept_shown) =
            merge_cleanup_page(shown_safe, middle, kept_projects, page.kept_skipped);
        plan.items = items;
        // Project rows consume page slots: when they displace artifact rows
        // off a full Store page, the listing continues even though the
        // Store reported no truncation of its own.
        plan.truncated = artifacts_truncated
            || middle_len < artifacts_total
            || page.safe_skipped + safe_shown < safe_total
            || page.kept_skipped + kept_shown < kept_total;
        #[cfg(windows)]
        self.attach_worktree_cache_preview(&request, &mut page, &mut plan, &binding, call_deadline)
            .await;
        let listing = manual_listing.then(|| {
            format!(
                "{binding}:{snapshot_seq}:{}",
                regs_revision.as_deref().unwrap_or_default()
            )
        });
        if plan.truncated {
            // If preflight left a suffix unclassified, resume after the last
            // classified row. Its key survives retirement of that row.
            let inventory_key = if middle_len == artifacts_total {
                Some(next)
            } else if middle_len > 0 {
                Some(artifact_keys[middle_len - 1])
            } else {
                inventory_cursor.inventory_key
            };
            plan.continuation = Some(
                PlanContinuation {
                    artifact_after: inventory_key
                        .is_none()
                        .then_some(page.artifact_after)
                        .flatten(),
                    safe_skipped: page.safe_skipped + safe_shown,
                    kept_skipped: page.kept_skipped + kept_shown,
                    regs_revision,
                    snapshot_seq: Some(snapshot_seq),
                    safe_ids,
                    kept_ids,
                    backfill_after: None,
                    owned_backfill_after: None,
                    owned_root_scan: None,
                    worktree_cache_scan: page.worktree_cache_scan,
                    worktree_cache_boot: page.worktree_cache_boot,
                    inventory_rank: inventory_key
                        .is_none()
                        .then_some(page.inventory_rank)
                        .flatten(),
                    inventory_seq_after: inventory_key
                        .is_none()
                        .then_some(page.inventory_seq_after)
                        .flatten(),
                    inventory_key,
                    request_binding: Some(binding),
                }
                .encode()?,
            );
        }
        let retain_plan = if bulk {
            false
        } else if auto_cleanup {
            retain_automatic_plan && plan.items.iter().any(|item| item.verdict == "safe")
        } else {
            !plan.items.is_empty() || !plan.truncated
        };
        if retain_plan {
            self.inner.store.lock().await.retain_cleanup_plan_page(
                &name,
                &plan,
                listing.as_deref(),
                now_ms(),
            )?;
        }
        Ok(plan)
    }

    async fn classify_manual_cleanup(
        &self,
        artifact: ArtifactView,
        deadline: Instant,
    ) -> Result<CleanupCandidate> {
        let mut candidate = CleanupCandidate {
            stopped_retirement: None,
            artifact,
            bytes: None,
            verdict: "keep".to_owned(),
            reason: "agent_not_quiescent".to_owned(),
            detail: None,
        };
        if candidate.artifact.state != "registered" {
            candidate.reason.clone_from(&candidate.artifact.state);
            return Ok(candidate);
        }
        let Ok(eligible) = timeout_at(
            deadline,
            self.cleanup_plan_agent_gate(&mut candidate, false),
        )
        .await
        else {
            candidate.verdict = "unmeasured".to_owned();
            candidate.reason = PREFLIGHT_UNMEASURED.to_owned();
            return Ok(candidate);
        };
        if !eligible? {
            return Ok(candidate);
        }
        let classify = async {
            if candidate.artifact.kind != ArtifactKind::Worktree {
                self.require_cleanup_ownership(&candidate.artifact).await?;
            }
            match candidate.artifact.kind {
                ArtifactKind::Worktree => {
                    self.classify_worktree(&mut candidate, false, true, false, deadline)
                        .await;
                }
                ArtifactKind::Branch => {
                    self.classify_cleanup_branch(&mut candidate, deadline)
                        .await?;
                }
                ArtifactKind::NativeSession => {
                    candidate.verdict = "safe".to_owned();
                    candidate.reason = "native_archive_pending".to_owned();
                }
                _ => {
                    let (bytes, absent) = self
                        .cleanup_preflight_inner(&candidate.artifact, None)
                        .await?;
                    candidate.verdict = "safe".to_owned();
                    candidate.reason = if absent {
                        "already_absent"
                    } else if is_stand_artifact(&candidate.artifact) {
                        "expired_stand"
                    } else {
                        "terminal_owned_artifact"
                    }
                    .to_owned();
                    candidate.bytes = absent.then_some(bytes);
                }
            }
            Ok(())
        };
        match timeout_at(deadline, classify).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => cleanup_plan_refusal(&mut candidate, false, error),
            Err(_) => {
                candidate.verdict = "unmeasured".to_owned();
                candidate.reason = PREFLIGHT_UNMEASURED.to_owned();
            }
        }
        Ok(candidate)
    }

    async fn cleanup_plan_agent_gate(
        &self,
        candidate: &mut CleanupCandidate,
        bulk: bool,
    ) -> Result<bool> {
        let store = self.inner.store.lock().await;
        let eligible: Result<bool> = (|| {
            if candidate.artifact.kind == ArtifactKind::NativeSession
                && (!store
                    .get_agent(&candidate.artifact.agent)?
                    .is_some_and(|agent| swarm_created_session_agent(&agent))
                    || !native_archive_supported(&candidate.artifact.purpose))
            {
                candidate.reason = "no_native_archive".to_owned();
                return Ok(false);
            }
            let quiescent = store.cleanup_agent_quiescent(&candidate.artifact)?;
            if !quiescent && store.cleanup_has_retained_unknown_turn(&candidate.artifact)? {
                candidate.reason = "retained_unknown_turn".to_owned();
            }
            Ok(quiescent)
        })();
        match eligible {
            Err(error) if bulk && !store.is_write_faulted() => {
                candidate.verdict = "failed".to_owned();
                candidate.reason = error.code.as_str().to_owned();
                Ok(false)
            }
            result => result,
        }
    }

    async fn backfill_cleanup_inventory(
        &self,
        principal: &str,
        request: &CleanupPlanRequest,
        mut after: Option<String>,
        issues: &mut Vec<CleanupInventoryIssue>,
    ) -> Result<Option<String>> {
        let deadline = Instant::now() + CLEANUP_BACKFILL_BUDGET;
        let secrets = self.secret_policy_snapshot();
        for batch_offset in (0..CLEANUP_BACKFILL_LIMIT).step_by(CLEANUP_BACKFILL_BATCH) {
            let (agents, truncated) = self
                .inner
                .store
                .lock()
                .await
                .list_agents(after.as_deref(), CLEANUP_BACKFILL_BATCH)?;
            let mut eligible = Vec::new();
            for agent in &agents {
                if request
                    .project
                    .as_ref()
                    .is_none_or(|project| project == &agent.project)
                    && self
                        .inner
                        .store
                        .lock()
                        .await
                        .cleanup_visible_agent(principal, agent)?
                {
                    eligible.push(agent);
                }
            }
            let results =
                futures_util::future::join_all(eligible.into_iter().map(|agent| async move {
                    (
                        agent,
                        timeout_at(deadline, self.backfill_agent_artifacts(agent, true)).await,
                    )
                }))
                .await;
            // Give an interrupted tail batch one full slice before counting
            // timed-out probes as unresolved. Replaying discoveries is safe.
            if batch_offset > 0 && results.iter().any(|(_, result)| result.is_err()) {
                break;
            }
            for (agent, result) in results {
                let (path, error) = match result {
                    Ok(Ok(None)) => continue,
                    Ok(Ok(Some((path, error)))) => (Some(path), error),
                    Ok(Err(error)) => (agent.workspace.clone(), error),
                    Err(_) => (
                        agent.workspace.clone(),
                        Error::new(
                            ErrorCode::InventoryTimeout,
                            "artifact inventory probe timed out",
                        ),
                    ),
                };
                issues.push(CleanupInventoryIssue {
                    agent: agent.id.clone(),
                    generation: agent.generation,
                    path: path.map(|path| secrets.redact_bounded(&path, 4096)),
                    reason: error.code.as_str().to_owned(),
                    detail: secrets.redact_bounded(&error.message, 512),
                });
            }
            if !truncated && agents.len() < CLEANUP_BACKFILL_BATCH {
                return Ok(None);
            }
            after = agents.last().map(|agent| agent.id.clone()).or(after);
            if Instant::now() >= deadline
                || issues.len() > MAX_CLEANUP_ITEMS - CLEANUP_BACKFILL_BATCH
            {
                break;
            }
        }
        Ok(after)
    }

    async fn classify_worktree(
        &self,
        candidate: &mut CleanupCandidate,
        automatic: bool,
        measure: bool,
        early_reclaim: bool,
        deadline: Instant,
    ) {
        let measure_bytes = measure && !automatic;
        if candidate.artifact.state != "registered" {
            candidate.reason = candidate.artifact.state.clone();
            return;
        }
        let preflight = self
            .worktree_cleanup_preflight(&candidate.artifact, !automatic, deadline)
            .await;
        match preflight {
            Ok(None) => {
                candidate.verdict = "safe".to_owned();
                candidate.reason = "already_absent".to_owned();
                candidate.bytes = Some(0);
            }
            Ok(Some(tip)) => {
                if early_reclaim
                    && let Err(error) = self
                        .early_reclaim_worktree_merged(&candidate.artifact, &tip)
                        .await
                {
                    candidate.reason = error.code.as_str().to_owned();
                    candidate.detail = Some(
                        self.secret_policy_snapshot()
                            .redact_bounded(&error.message, 512),
                    );
                    if measure_bytes {
                        candidate.bytes = self.cleanup_worktree_bytes(&candidate.artifact).await;
                    }
                    return;
                }
                if let Some(git) = candidate.artifact.git.as_mut() {
                    git.planned_tip = Some(tip);
                }
                candidate.verdict = "safe".to_owned();
                candidate.reason = if early_reclaim {
                    EARLY_RECLAIM
                } else {
                    "clean_worktree"
                }
                .to_owned();
                if measure_bytes {
                    candidate.bytes = self.cleanup_worktree_bytes(&candidate.artifact).await;
                }
            }
            Err(error) => {
                candidate.detail = Some(
                    self.secret_policy_snapshot()
                        .redact_bounded(&error.message, 512),
                );
                candidate.reason = if !measure
                    && error.code == ErrorCode::Unavailable
                    && Instant::now() >= deadline
                {
                    candidate.verdict = "unmeasured".to_owned();
                    PREFLIGHT_UNMEASURED.to_owned()
                } else {
                    error.code.as_str().to_owned()
                };
                if measure_bytes {
                    candidate.bytes = self.cleanup_worktree_bytes(&candidate.artifact).await;
                }
            }
        }
    }

    async fn cleanup_worktree_bytes(&self, artifact: &ArtifactView) -> Option<u64> {
        let path = self.current_managed_worktree_path(&artifact.path).ok()?;
        let identity = artifact.identity.clone();
        tokio::task::spawn_blocking(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            super::disk_usage::disk_directory_bytes(&path, &identity, deadline).ok()
        })
        .await
        .ok()
        .flatten()
    }

    async fn stopped_retirement_plan(
        &self,
        request: &CleanupPlanRequest,
        cutoff: i64,
    ) -> Result<CleanupPlan> {
        let (binding, after) = stopped_worktree_cursor(request)?;
        let (rows, more) = {
            let store = self.inner.store.lock().await;
            let (rows, more) = store.stopped_workspaces_page(
                after.as_deref(),
                request.project.as_deref(),
                Some(cutoff),
                2,
            )?;
            let rows = rows
                .into_iter()
                .map(|workspace| {
                    let artifact = store.known_artifact_path(&workspace.worktree_path)?;
                    Ok((workspace, artifact))
                })
                .collect::<Result<Vec<_>>>()?;
            (rows, more)
        };
        let continuation = stopped_worktree_continuation(
            binding,
            rows.last().map(|(workspace, _)| workspace.agent.as_str()),
            more,
        )?;
        let mut plan = CleanupPlan {
            plan_id: ulid::Ulid::generate().to_string(),
            created_at: now_ms(),
            items: Vec::new(),
            worktree_caches: Vec::new(),
            held_worktrees: Vec::new(),
            inventory_issues: Vec::new(),
            truncated: more,
            continuation,
        };
        let policy = self.secret_policy_snapshot();
        for (workspace, artifact) in rows {
            let Some(artifact) = artifact.filter(|artifact| {
                artifact.kind == ArtifactKind::Worktree && artifact.agent == workspace.agent
            }) else {
                plan.inventory_issues.push(CleanupInventoryIssue {
                    agent: workspace.agent,
                    generation: workspace.target_generation,
                    path: Some(policy.redact_bounded(&workspace.worktree_path, 4096)),
                    reason: "checkout_custody_unverified".to_owned(),
                    detail: "The registered checkout does not belong to this stopped Agent."
                        .to_owned(),
                });
                continue;
            };
            let mut candidate = CleanupCandidate {
                stopped_retirement: None,
                artifact,
                bytes: None,
                verdict: "keep".to_owned(),
                reason: "unverified_retirement".to_owned(),
                detail: None,
            };
            if let Some(git) = candidate.artifact.git.as_mut() {
                git.planned_tip = None;
            }
            let deadline = Instant::now() + Duration::from_secs(12);
            let outcome = timeout_at(deadline, async {
                let tip = self
                    .worktree_cleanup_preflight(&candidate.artifact, false, deadline)
                    .await?
                    .ok_or_else(|| Error::new(ErrorCode::NotFound, "checkout is absent"))?;
                self.verify_stopped_retirement(&workspace, &tip, deadline)
                    .await?;
                let retirement = StoppedWorktreeRetirement {
                    generation: workspace.target_generation,
                    tip,
                };
                let store = self.inner.store.lock().await;
                let current = store.workspace_removal_eligibility(&workspace.agent, now_ms())?;
                require_stopped_retirement(&store, &candidate.artifact, &current, &retirement)?;
                Ok::<_, Error>(retirement)
            })
            .await;
            match outcome {
                Ok(Ok(retirement)) => {
                    candidate.verdict = "safe".to_owned();
                    candidate.reason = "stopped_worktree_retirement".to_owned();
                    candidate.stopped_retirement = Some(retirement);
                }
                Ok(Err(error)) => {
                    candidate.detail = Some(policy.redact_bounded(&error.message, 512));
                    cleanup_plan_refusal(&mut candidate, false, error);
                }
                Err(_) => candidate.reason = PREFLIGHT_UNMEASURED.to_owned(),
            }
            plan.items.push(candidate);
        }
        if !plan.items.is_empty() {
            self.inner.store.lock().await.retain_cleanup_plan_page(
                "owner",
                &plan,
                None,
                now_ms(),
            )?;
        }
        Ok(plan)
    }

    async fn verify_stopped_retirement(
        &self,
        workspace: &eliot_core::WorkspacePreparation,
        tip: &str,
        deadline: Instant,
    ) -> Result<()> {
        crate::workspace_git::WorkspaceGit::new()?
            .require_stopped_worktree_retirement(&self.inner.data_root, workspace, tip, deadline)
            .await
    }

    /// Reclaiming a worktree before its retention period still requires a
    /// fresh proof against the remote default branch.
    async fn early_reclaim_worktree_merged(
        &self,
        artifact: &ArtifactView,
        expected_tip: &str,
    ) -> Result<()> {
        let preparation = {
            let store = self.inner.store.lock().await;
            if !store.get_agent(&artifact.agent)?.is_some_and(|agent| {
                agent.generation == artifact.generation && agent.state == AgentState::Stopped
            }) {
                return Err(Error::new(
                    ErrorCode::RetentionAge,
                    "early reclaim requires a stopped Agent generation",
                ));
            }
            store.workspace_removal_eligibility(&artifact.agent, now_ms())?
        };
        check_worktree_artifact(artifact, &preparation)?;
        let git = crate::workspace_git::WorkspaceGit::new()?;
        let deadline = Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
        git.require_early_reclaim_merge(&self.inner.data_root, &preparation, expected_tip, deadline)
            .await
    }

    async fn worktree_cleanup_preflight(
        &self,
        artifact: &ArtifactView,
        observe_missing: bool,
        deadline: Instant,
    ) -> Result<Option<String>> {
        self.require_cleanup_ownership(artifact).await?;
        if !cfg!(windows) {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "worktree write guard is unavailable",
            ));
        }
        let preparation = {
            let store = self.inner.store.lock().await;
            let preparation = store.workspace_removal_eligibility(&artifact.agent, now_ms())?;
            if !store.cleanup_agent_quiescent(artifact)? {
                return Err(Error::new(
                    ErrorCode::AgentNotQuiescent,
                    "workspace owner is not quiescent",
                ));
            }
            preparation
        };
        if observe_missing
            && crate::workspace_git::observe_worktree_absence(Path::new(&artifact.path))?.is_some()
        {
            check_worktree_binding(artifact, &preparation)?;
            return Ok(None);
        }
        check_worktree_artifact(artifact, &preparation)?;
        let git = crate::workspace_git::WorkspaceGit::new()?;
        git.terminal_cleanup_tip(&preparation, deadline)
            .await
            .map(Some)
    }

    pub(crate) async fn auto_cleanup_worktrees(&self, after: &mut Option<String>) {
        if let Err(error) = self.sweep_child_worktree_cleanup().await {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.child_worktree_cleanup_failed",
                &[],
                Some(&error),
            );
        }
        if let Err(error) = self.sweep_automatic_cleanup(after).await {
            if error.code == ErrorCode::Invalid {
                *after = None;
                self.inner.automatic_cleanup.lock_recover().active_sweep = None;
            }
            self.automatic_cleanup_failed(&error);
        }
        if let Err(error) = self.sweep_runtime_retention().await {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.runtime_retention_failed",
                &[],
                Some(&error),
            );
        }
    }

    async fn sweep_terminal_workspace_scratch(&self) -> Result<()> {
        let after = self
            .inner
            .automatic_cleanup
            .lock_recover()
            .terminal_scratch_after
            .clone();
        let workspaces = {
            let (workspaces, _, _) = self
                .inner
                .store
                .lock()
                .await
                .list_managed_workspaces(after.as_deref(), 16)?;
            let mut state = self.inner.automatic_cleanup.lock_recover();
            if workspaces.is_empty() {
                state.terminal_scratch_after = None;
                state
                    .terminal_scratch_refusals
                    .retain(|_, refusal| std::mem::take(&mut refusal.seen));
            }
            workspaces
        };
        for workspace in workspaces {
            self.inner
                .automatic_cleanup
                .lock_recover()
                .terminal_scratch_after = Some(workspace.agent.clone());
            if workspace.phase != WorkspacePhase::Ready {
                continue;
            }
            let terminal = {
                let store = self.inner.store.lock().await;
                store.get_agent(&workspace.agent)?.is_some_and(|agent| {
                    agent.generation == workspace.target_generation && agent.state.is_terminal()
                })
            };
            if !terminal {
                continue;
            }
            let key = (workspace.agent.clone(), workspace.target_generation);
            if self
                .inner
                .automatic_cleanup
                .lock_recover()
                .terminal_scratch_done
                .contains(&key)
            {
                continue;
            }
            let previous_diagnostic = {
                let mut state = self.inner.automatic_cleanup.lock_recover();
                if let Some(refusal) = state.terminal_scratch_refusals.get_mut(&key) {
                    refusal.seen = true;
                    if !refusal.observation.changed(&workspace) {
                        continue;
                    }
                }
                state
                    .terminal_scratch_refusals
                    .remove(&key)
                    .map(|refusal| refusal.diagnostic)
            };
            let observation =
                TerminalScratchObservation::observe(&self.inner.data_root, &workspace);
            // One bounded Git preflight per scheduler tick, plus one retry for
            // transient preflight failures. A slow scan writes nothing, so a
            // retried worktree may already be healthy; the cursor advances even
            // when custody is uncertain, so an older paused workspace cannot
            // starve later terminal worktrees.
            let mut attempts = 0;
            let outcome = loop {
                attempts += 1;
                let outcome = self
                    .inner
                    .workspaces
                    .reclaim_terminal_scratch(&workspace)
                    .await;
                let retry = attempts <= TRANSIENT_SCRATCH_RETRIES
                    && outcome
                        .as_ref()
                        .is_err_and(|error| error.code == ErrorCode::Unavailable);
                if !retry {
                    break outcome;
                }
                tokio::time::sleep_until(Instant::now() + TRANSIENT_SCRATCH_RETRY_DELAY).await;
            };
            match outcome {
                Ok(Some(_)) => {
                    let mut state = self.inner.automatic_cleanup.lock_recover();
                    state.terminal_scratch_done.insert(key);
                    if state.terminal_scratch_done.len() > CLEANUP_BACKFILL_LIMIT {
                        state.terminal_scratch_done.clear();
                        state
                            .terminal_scratch_done
                            .insert((workspace.agent.clone(), workspace.target_generation));
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    // Transient preflight failures stay out of the refusal map
                    // even after the retry: only proven persistent refusals earn
                    // change-based suppression.
                    if error.code != ErrorCode::Unavailable {
                        let diagnostic = (
                            error.code.clone(),
                            Sha256::digest(error.message.as_bytes()).into(),
                        );
                        let repeated = previous_diagnostic.as_ref() == Some(&diagnostic);
                        self.inner
                            .automatic_cleanup
                            .lock_recover()
                            .terminal_scratch_refusals
                            .insert(
                                key,
                                TerminalScratchRefusal {
                                    seen: true,
                                    observation,
                                    diagnostic,
                                },
                            );
                        if repeated {
                            return Ok(());
                        }
                    }
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "daemon.terminal_workspace_scratch_cleanup_failed",
                        &[("agent", &workspace.agent)],
                        Some(&error),
                    );
                }
            }
            return Ok(());
        }
        Ok(())
    }

    pub(crate) async fn auto_reclaim_terminal_scratch(&self) {
        if let Err(error) = self.sweep_terminal_workspace_scratch().await {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.terminal_workspace_scratch_cleanup_failed",
                &[],
                Some(&error),
            );
        }
        #[cfg(windows)]
        if let Err(error) = self.sweep_worktree_caches().await {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.worktree_cache_sweep_failed",
                &[],
                Some(&error),
            );
        }
    }

    async fn sweep_runtime_retention(&self) -> Result<()> {
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        if config.auto_cleanup != Some(true) {
            return Ok(());
        }
        let retention_ms =
            crate::automation::parse_positive_duration_ms(&config.auto_cleanup_after)?;
        let mut after = self
            .inner
            .automatic_cleanup
            .lock_recover()
            .runtime_retention_after
            .take();
        let root = self.inner.data_root.clone();
        let store = self.inner.store.clone();
        let policy = self.secret_policy_snapshot();
        let (after, observation, result) = tokio::task::spawn_blocking(move || {
            let mut observation = crate::update_backup::RuntimeRetentionObservation::default();
            let result = crate::update_backup::sweep_runtime_retention(
                &root,
                &store,
                &mut after,
                &mut observation,
                retention_ms,
                &policy,
                #[cfg(windows)]
                remove_runtime_temp,
            );
            (after, observation, result)
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "Runtime retention sweep stopped"))?;
        self.inner
            .automatic_cleanup
            .lock_recover()
            .runtime_retention_after = after;
        if let Err(error) = result {
            // The selected journal and validated temp binding are only known
            // inside the sweep. Early setup failures still reach the caller.
            let valid_id = |id: &str| {
                eliot_core::validate_command_id(id).is_ok()
                    && id.trim() == id
                    && !id.chars().any(char::is_control)
            };
            let mut ids = Vec::new();
            if let Some(journal) = observation.journal.as_deref() {
                ids.push(("runtime_journal", journal));
            }
            match observation.target.as_ref() {
                Some(eliot_core::ExecutionScope::TaskAttempt {
                    task_id,
                    attempt_id,
                    ..
                }) if valid_id(task_id) && valid_id(attempt_id) => {
                    ids.push(("task_id", task_id.as_str()));
                    ids.push(("attempt", attempt_id.as_str()));
                }
                Some(eliot_core::ExecutionScope::AgentGeneration { agent_id, .. })
                    if eliot_core::parse_agent_id(agent_id).is_ok() =>
                {
                    ids.push(("agent", agent_id.as_str()));
                }
                _ => {}
            }
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.runtime_retention_failed",
                &ids,
                Some(&error),
            );
        }
        Ok(())
    }

    /// Release a terminal generation's caches via the ordinary automatic lane.
    /// The sweep catches missed events, closed gates and entries beyond the cap.
    pub(crate) async fn release_terminal_cargo_targets(&self, agent: &str, generation: i64) {
        if let Err(error) = self
            .release_terminal_cargo_targets_inner(agent, generation)
            .await
        {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.terminal_cargo_cleanup_failed",
                &[("agent", agent)],
                Some(&error),
            );
        }
    }

    async fn release_terminal_cargo_targets_inner(&self, id: &str, generation: i64) -> Result<()> {
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN
            || !self
                .inner
                .automatic_cleanup
                .lock_recover()
                .first_sweep_complete
            || crate::config::load_automation_config(&self.inner.data_root)?.auto_cleanup
                != Some(true)
        {
            return Ok(());
        }
        let (agent, root) = {
            let store = self.inner.store.lock().await;
            let Some(agent) = store.get_agent(id)?.filter(|agent| {
                agent.generation == generation
                    && (matches!(agent.state, AgentState::Stopped | AgentState::Failed)
                        || (agent.archived
                            && matches!(agent.state, AgentState::Idle | AgentState::Lost)))
            }) else {
                return Ok(());
            };
            (agent, store.agent_artifact_root(id, generation)?)
        };
        let inventory_issue = match root {
            Some(root) => self.discover_terminal_cargo_children(&root).await,
            None => None,
        };
        let inventory = self
            .inner
            .store
            .lock()
            .await
            .cleanup_terminal_cargo_targets(&agent)?;
        let mut plan = CleanupPlan {
            plan_id: ulid::Ulid::generate().to_string(),
            created_at: now_ms(),
            items: Vec::new(),
            truncated: inventory_issue.is_some(),
            worktree_caches: Vec::new(),
            held_worktrees: Vec::new(),
            inventory_issues: inventory_issue.into_iter().collect(),
            continuation: None,
        };
        if plan.truncated {
            let mut store = self.inner.store.lock().await;
            let event = store.record_automatic_cleanup(
                json!({
                    "plan_id": plan.plan_id,
                    "items": [],
                    "truncated": true,
                    "inventory_issues": plan.inventory_issues,
                }),
                now_ms(),
            )?;
            self.publish_locked(&[event]);
            // The item outcomes below are recorded as a second
            // `cleanup.automatic` event. Rotate the plan ID so readers
            // keyed by `plan_id` do not collapse the truncated notice and
            // the outcome event into one entry.
            plan.plan_id = ulid::Ulid::generate().to_string();
        }
        let deadline = Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
        for artifact in inventory {
            let Ok(candidate) =
                timeout_at(deadline, self.classify_retirement_artifact(artifact)).await
            else {
                break;
            };
            plan.items.push(candidate);
        }
        if plan.items.is_empty() {
            return Ok(());
        }
        if plan.items.iter().any(|item| item.verdict == "safe") {
            self.inner
                .store
                .lock()
                .await
                .retain_cleanup_plan("owner", &plan, now_ms())?;
        }
        let applied = self.apply_automatic_cleanup_plan(&plan).await?;
        self.record_automatic_cleanup(&plan, applied.as_ref(), true, false)
            .await?;
        Ok(())
    }

    /// Reconcile disappearance independently of the retention cleanup policy.
    /// The ordinary removal command binds generation and rechecks absence.
    pub(crate) async fn reconcile_missing_worktrees(
        &self,
        after: &mut Option<String>,
        in_flight: &mut Option<String>,
    ) -> Result<()> {
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Ok(());
        }
        let (workspaces, _, more) = {
            let store = self.inner.store.lock().await;
            if let Some(id) = in_flight.as_deref()
                && store.get_command(id)?.is_some_and(|command| {
                    !command.state.is_terminal() && command.state != CommandState::Unknown
                })
            {
                return Ok(());
            }
            *in_flight = None;
            store.list_managed_workspaces(after.as_deref(), 64)?
        };
        for workspace in workspaces {
            *after = Some(workspace.agent.clone());
            if workspace.phase == WorkspacePhase::Unknown {
                let command = match workspace.outcome.as_ref() {
                    Some(marker)
                        if let Some(id) = marker["command_id"].as_str()
                            && eliot_store::Store::is_no_write_unknown_removal(marker, id) =>
                    {
                        self.inner.store.lock().await.get_command(id)?
                    }
                    _ => None,
                };
                if let Some(command) = command.filter(|command| {
                    command.verb == "worktree.remove"
                        && command.state == CommandState::Unknown
                        && command.outcome.as_ref().is_some_and(|outcome| {
                            eliot_store::Store::is_no_write_unknown_removal(outcome, &command.id)
                        })
                }) && self
                    .inner
                    .workspaces
                    .reconcile_no_write_removal(&command, &workspace)
                    .await?
                {
                    self.signal_progress();
                }
                continue;
            }
            if workspace.phase != WorkspacePhase::Ready
                || !matches!(
                    crate::workspace_git::observe_worktree_absence(Path::new(
                        &workspace.worktree_path
                    )),
                    Ok(Some(_))
                )
            {
                continue;
            }
            let mut request =
                SubmitCommand::new(ulid::Ulid::generate().to_string(), "worktree.remove");
            request.target = Some(workspace.agent);
            request.expected_generation = Some(workspace.target_generation);
            request.args = json!({"observe_missing": true});
            let admission = {
                let mut store = self.inner.store.lock().await;
                match self.admit_prepared_submission(
                    &mut store,
                    "owner",
                    PreparedSubmission {
                        request,
                        workspace: None,
                    },
                    SubmissionContext::default(),
                ) {
                    Ok(admission) => {
                        self.publish_locked(&admission.events);
                        admission
                    }
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            "busy" | "bad_state" | "not_found" | "invalid"
                        ) =>
                    {
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            };
            *in_flight = Some(admission.command.id.clone());
            self.schedule_admission(&admission);
            self.signal_progress();
            return Ok(());
        }
        if !more {
            *after = None;
        }
        Ok(())
    }

    async fn sweep_automatic_cleanup(&self, after: &mut Option<String>) -> Result<()> {
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        if config.auto_cleanup == Some(false) {
            *after = None;
            self.inner.automatic_cleanup.lock_recover().active_sweep = None;
            return Ok(());
        }
        let first_page = after.is_none();
        let plan_only = config.auto_cleanup != Some(true)
            || !self
                .inner
                .automatic_cleanup
                .lock_recover()
                .first_sweep_complete;
        let retention_ms =
            crate::automation::parse_positive_duration_ms(&config.auto_cleanup_after)?;
        let params = json!({"scope": "all", "continuation": after.clone()});
        let plan = self
            .auto_cleanup_plan(&params, retention_ms, !plan_only)
            .await?;
        let applied = if plan_only {
            None
        } else {
            self.apply_automatic_cleanup_plan(&plan).await?
        };
        let page = self
            .record_automatic_cleanup(
                &plan,
                applied.as_ref(),
                config.auto_cleanup == Some(true),
                plan_only,
            )
            .await?;
        let owner_decisions = Self::owner_decision_worktree_page(&plan, applied.as_ref());
        *after = plan.continuation.clone();
        if let Some(sweep) = self.accumulate_automatic_cleanup_page(
            page,
            first_page,
            plan.continuation.is_none(),
            owner_decisions,
        ) {
            {
                let mut store = self.inner.store.lock().await;
                if let Some(event) = store.record_cleanup_sweep_decisions(
                    sweep.owner_decision_worktrees,
                    &sweep.owner_decisions,
                    sweep.summary.finished_at,
                )? {
                    self.publish_locked(&[event]);
                }
                let mut state = self.inner.automatic_cleanup.lock_recover();
                state.owner_decision_worktrees = sweep.owner_decision_worktrees;
                state.last_sweep = Some(sweep.summary.clone());
                state.first_sweep_complete = true;
            }
            self.notify_automatic_cleanup_sweep(&sweep.summary).await?;
        }
        Ok(())
    }

    async fn apply_automatic_cleanup_plan(
        &self,
        plan: &CleanupPlan,
    ) -> Result<Option<CleanupApplyResponse>> {
        let selected: Vec<_> = plan
            .items
            .iter()
            .filter(|item| item.verdict == "safe")
            .map(|item| item.artifact.id.clone())
            .collect();
        if selected.is_empty() {
            return Ok(None);
        }
        let request = json!({
            "id": ulid::Ulid::generate().to_string(),
            "plan_id": plan.plan_id,
            "artifacts": selected,
        });
        let value = self
            .cleanup_apply_plan(&request, &Principal::Owner, true)
            .await?;
        serde_json::from_value(value).map(Some).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "automatic cleanup outcome readback failed",
            )
        })
    }

    async fn automatic_cleanup_effect_gate(&self, item: &CleanupCandidate) -> Result<()> {
        let artifact = &item.artifact;
        let early_reclaim = artifact.kind == ArtifactKind::Worktree && item.reason == EARLY_RECLAIM;
        let config = crate::config::load_automation_config(&self.inner.data_root)?;
        if config.auto_cleanup != Some(true) {
            return Err(Error::new(
                ErrorCode::CleanupDisabled,
                "automatic cleanup apply requires explicit enablement",
            ));
        }
        if !self
            .inner
            .automatic_cleanup
            .lock_recover()
            .first_sweep_complete
        {
            return Err(Error::new(
                ErrorCode::CleanupStartupSweepPending,
                "the first complete daemon-startup cleanup sweep must be plan-only",
            ));
        }
        let age = crate::automation::parse_positive_duration_ms(&config.auto_cleanup_after)?;
        if let Some(reason) = self
            .automatic_cleanup_keep_reason(artifact, age, now_ms(), true)
            .await?
            && !(early_reclaim && reason == ErrorCode::RetentionAge)
        {
            return Err(Error::new(reason, "automatic cleanup eligibility changed"));
        }
        Ok(())
    }

    fn observe_cleanup_directory_absence(
        &self,
        artifact: &ArtifactView,
    ) -> Result<Option<(PathBuf, Directory)>> {
        if is_stand_artifact(artifact) {
            return Ok(None);
        }
        let path = Path::new(&artifact.path);
        validate_cleanup_path(path)?;
        let mut missing = None;
        for candidate in path.ancestors() {
            match std::fs::symlink_metadata(candidate) {
                Ok(_) => break,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    missing = Some(candidate)
                }
                Err(error) => {
                    return Err(Error::new(
                        ErrorCode::PlatformIo,
                        format!("inspect cleanup directory: {error}"),
                    ));
                }
            }
        }
        let Some(missing) = missing else {
            return Ok(None);
        };
        let canonical = eliot_core::verbatim_path(path);
        let data_root = self
            .inner
            .data_root
            .canonicalize()
            .map_err(|_| Error::new(ErrorCode::Unavailable, "daemon root unavailable"))?;
        if data_root.starts_with(&canonical) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "daemon data and configuration are protected",
            ));
        }
        require_cleanup_outside_native_home(&canonical)?;
        Ok(crate::workspace_git::observe_worktree_absence(missing)?
            .map(|parent| (missing.to_path_buf(), parent)))
    }

    fn cleanup_directory_absent(&self, artifact: &ArtifactView) -> Result<bool> {
        Ok(self.observe_cleanup_directory_absence(artifact)?.is_some())
    }

    async fn cleanup_preflight(
        &self,
        artifact: &ArtifactView,
        scan_budget: Duration,
    ) -> Result<(u64, bool)> {
        self.cleanup_preflight_inner(artifact, Some(scan_budget))
            .await
    }

    async fn cleanup_preflight_inner(
        &self,
        artifact: &ArtifactView,
        scan_budget: Option<Duration>,
    ) -> Result<(u64, bool)> {
        let owned_path = self.require_cleanup_ownership(artifact).await?;
        if artifact.kind == ArtifactKind::NativeSession {
            // The archive itself runs at apply through the harness native
            // API; the plan verdict already gated harness and quiescence.
            return Ok((0, false));
        }
        if artifact.kind == ArtifactKind::Branch {
            let git = artifact
                .git
                .as_ref()
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "branch Git binding absent"))?;
            self.cleanup_branch_tip(artifact, git, Instant::now() + Duration::from_secs(30))
                .await?;
            return Ok((0, false));
        }
        if let Some(expires_at) = artifact.expires_at
            && now_ms() < expires_at
        {
            return Err(Error::new(
                if is_stand_artifact(artifact) {
                    ErrorCode::StandNotExpired
                } else {
                    ErrorCode::NotExpired
                },
                "artifact has not expired",
            ));
        }
        if self.cleanup_directory_absent(artifact)? {
            return Ok((0, true));
        }
        if artifact.kind == ArtifactKind::DataDir {
            Self::cleanup_check_daemon_lock(Path::new(&artifact.path))?;
        }
        let agent = self
            .inner
            .store
            .lock()
            .await
            .get_agent(&artifact.agent)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent absent"))?;
        let path = self
            .checked_cleanup_artifact_path(&agent, artifact, false)
            .await?;
        let owned_path = require_same_cleanup_path(owned_path, &path)?;
        self.cleanup_check_git(
            &agent,
            &path,
            ownership::is_retired_opencode_store(artifact) || artifact.is_owned_cleanup_child(),
        )
        .await?;
        if is_stand_artifact(artifact) {
            if !cfg!(windows) {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "handle deletion is unavailable on this platform",
                ));
            }
            return crate::stand_cleanup::plan_stand_artifact(
                &self.inner.data_root,
                owned_path.path(),
                &artifact.identity,
                scan_budget.is_some(),
            )
            .await
            .map(|bytes| (bytes, false));
        }
        #[cfg(windows)]
        {
            let Some(scan_budget) = scan_budget else {
                if directory_identity(owned_path.path())? != artifact.identity {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "artifact directory was substituted",
                    ));
                }
                if self
                    .inner
                    .store
                    .lock()
                    .await
                    .cleanup_root_has_descendants(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::ArtifactRootHasDescendants,
                        "owned artifact root still has retained descendants",
                    ));
                }
                // Apply still opens and verifies the full tree before removing it.
                return Ok((0, false));
            };
            let tree =
                open_cleanup_tree(owned_path, scan_budget, is_cargo_target_artifact(artifact))
                    .await?;
            // The leaf was reopened by name under the held parent. Verify
            // the reopened directory against the retained artifact identity.
            if tree.identity != artifact.identity {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "artifact directory was substituted",
                ));
            }
            if (ownership::is_retired_opencode_store(artifact)
                || artifact.state == "ownership_root"
                || artifact.is_owned_cleanup_child())
                && tree.contains_daemon_lock
            {
                return Err(Error::new(
                    ErrorCode::NestedDaemonLock,
                    "owned artifact contains a private daemon.lock marker",
                ));
            }
            if self
                .inner
                .store
                .lock()
                .await
                .cleanup_root_has_descendants(artifact)?
            {
                return Err(Error::new(
                    ErrorCode::ArtifactRootHasDescendants,
                    "owned artifact root still has retained descendants",
                ));
            }
            Ok((tree.bytes, false))
        }
        #[cfg(not(windows))]
        {
            let _ = (owned_path, scan_budget);
            Err(Error::new(
                ErrorCode::Unsupported,
                "handle deletion is unavailable on this platform",
            ))
        }
    }

    async fn cleanup_apply_plan(
        &self,
        params: &Value,
        principal: &Principal,
        automatic: bool,
    ) -> Result<Value> {
        let request: CleanupApplyRequest = coordination::decode_coordination_request(
            params,
            &self.inner.secrets,
            "cleanup.apply",
            CleanupApplyRequest::validate,
        )?;
        // Remote branch deletion is an explicit Owner-only extra on top of a
        // consumed local apply. It is never automatic and never delegated to
        // managers or Agents.
        if request.delete_remote {
            require_owner(principal)?;
        }
        let name = principal_name(principal);
        // Both automatic callers reserve and hold the same apply slot as
        // explicit jobs. The restart seal checks it under the Store lock.
        let (_worker, _attempt, plan, mut response) = {
            let mut store = self.inner.store.lock().await;
            self.check_cleanup_admission()?;
            let (plan, mut response, attempt) =
                store.begin_cleanup_apply(&name, &request, now_ms(), false)?;
            let Some(attempt) = attempt else {
                return encoded(response);
            };
            let worker = self.claim_cleanup_worker(&request.id);
            self.apply_project_registrations(&mut store, &request, &plan, &mut response)?;
            (worker, attempt, plan, response)
        };
        self.apply_cleanup_artifacts(
            &name,
            &request,
            &plan,
            &mut response,
            if automatic {
                CleanupApplyMode::Automatic
            } else {
                CleanupApplyMode::Manual
            },
        )
        .await?;
        encoded(response)
    }

    async fn apply_cleanup_artifacts(
        &self,
        name: &str,
        request: &CleanupApplyRequest,
        plan: &CleanupPlan,
        response: &mut CleanupApplyResponse,
        mode: CleanupApplyMode<'_>,
    ) -> Result<()> {
        let mut page_error = None;
        // A native reader may need the managed workspace as its directory.
        let (sessions, other): (Vec<_>, Vec<_>) = plan
            .items
            .iter()
            .enumerate()
            .partition(|(_, item)| item.artifact.kind == ArtifactKind::NativeSession);
        for (index, item) in sessions.into_iter().chain(other) {
            if item.artifact.kind == ArtifactKind::ProjectRegistration
                || item.verdict != "safe"
                || response.items[index].outcome != "unknown"
            {
                continue;
            }
            if self.is_force_requested()
                && matches!(mode, CleanupApplyMode::Manual | CleanupApplyMode::Bulk(_))
            {
                return Err(Error::new(
                    ErrorCode::Interrupted,
                    "forced shutdown interrupted cleanup",
                ));
            }
            let workspace = item.artifact.kind == ArtifactKind::Worktree
                || (matches!(mode, CleanupApplyMode::Bulk(_))
                    && item.artifact.purpose == "Swarm chat directory");
            let blocked_workspace = workspace
                && item.reason != "already_absent"
                && (matches!(mode, CleanupApplyMode::Bulk(blocked) if blocked.contains(
                    cleanup_tree_root(&item.artifact).unwrap_or(&item.artifact.agent)
                )) || plan
                    .items
                    .iter()
                    .zip(&response.items)
                    .any(|(session, outcome)| {
                        session.artifact.kind == ArtifactKind::NativeSession
                            && (session.verdict == "safe"
                                || (matches!(mode, CleanupApplyMode::Bulk(_))
                                    && session.verdict == "failed"))
                            && request.selects(&session.artifact.id)
                            && outcome.outcome != "removed"
                            && (matches!(mode, CleanupApplyMode::AgentTree)
                                || session.artifact.agent == item.artifact.agent
                                || cleanup_tree_root(&session.artifact).is_some_and(|root| {
                                    cleanup_tree_root(&item.artifact) == Some(root)
                                }))
                    }));
            let automatic = matches!(
                mode,
                CleanupApplyMode::Automatic | CleanupApplyMode::ChildCompletion(_)
            );
            let removal = if blocked_workspace {
                Err(Error::new(
                    ErrorCode::NativeSessionKept,
                    "The tree's native session cleanup did not complete",
                ))
            } else if automatic {
                let gate = match mode {
                    CleanupApplyMode::ChildCompletion(job) => {
                        self.child_completion_effect_gate(job, &item.artifact).await
                    }
                    _ => self.automatic_cleanup_effect_gate(item).await,
                };
                match gate {
                    Ok(()) => self.cleanup_remove(name, item, request, true).await,
                    Err(error) => Err(error),
                }
            } else {
                self.cleanup_remove(name, item, request, false).await
            };
            if removal
                .as_ref()
                .is_err_and(|error| error.code == ErrorCode::Interrupted)
            {
                return removal.map(|_| ());
            }
            if automatic && let Err(error) = &removal {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.auto_cleanup_item_failed",
                    &[
                        ("artifact_id", &item.artifact.id),
                        ("agent", &item.artifact.agent),
                    ],
                    Some(error),
                );
            }
            let outcome = match removal {
                Ok(removal) => removal.outcome(&item.artifact.id),
                Err(error) => CleanupItemOutcome {
                    artifact_id: item.artifact.id.clone(),
                    detail: (matches!(
                        item.artifact.kind,
                        ArtifactKind::Branch | ArtifactKind::NativeSession | ArtifactKind::Worktree
                    ) || matches!(mode, CleanupApplyMode::ChildCompletion(_)))
                    .then(|| {
                        let secrets: Vec<_> =
                            self.inner.secrets.lock_recover().iter().cloned().collect();
                        eliot_core::SecretPolicy::new(secrets).redact_bounded(&error.message, 512)
                    }),
                    outcome: if matches!(error.code.as_str(), "unknown" | "remote_delete_failed") {
                        // A failed remote deletion lands here only after the
                        // local branch is already gone: the item is partial,
                        // never a clean skip, and never replayed.
                        "unknown"
                    } else if cleanup_operation_failed(error.code.as_str()) {
                        "failed"
                    } else {
                        "skipped"
                    }
                    .to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    bytes_reclaimed: 0,
                },
            };
            response.bytes_reclaimed += outcome.bytes_reclaimed;
            let previous = std::mem::replace(&mut response.items[index], outcome.clone());
            let mut store = self.inner.store.lock().await;
            let settled =
                store.settle_cleanup_item(name, request, response, &item.artifact, &outcome);
            if let Err(error) = settled {
                response.items[index] = previous;
                response.bytes_reclaimed -= outcome.bytes_reclaimed;
                if !matches!(mode, CleanupApplyMode::Bulk(_)) || store.is_write_faulted() {
                    return Err(error);
                }
                page_error.get_or_insert(error);
            }
        }
        page_error.map_or(Ok(()), Err)
    }

    async fn cleanup_remove(
        &self,
        principal: &str,
        item: &CleanupCandidate,
        request: &CleanupApplyRequest,
        automatic: bool,
    ) -> Result<CleanupRemoval> {
        let artifact = &item.artifact;
        let retired_store = ownership::is_retired_opencode_store(artifact);
        if retired_store
            && (automatic
                || principal != "owner"
                || !request
                    .artifacts
                    .as_ref()
                    .is_some_and(|ids| ids.contains(&artifact.id)))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "retired native store removal requires explicit Owner selection",
            ));
        }
        let owned_path = self.require_cleanup_ownership(artifact).await?;
        if artifact.kind == ArtifactKind::Branch {
            let git = artifact
                .git
                .as_ref()
                .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "branch binding absent"))?;
            {
                let store = self.inner.store.lock().await;
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "branch authority changed",
                    ));
                }
            }
            // Local retirement pins the current local tip. An explicit remote
            // deletion retains its existing fresh upstream and containment gate.
            let remote_classification = if request.delete_remote {
                Some(self.cleanup_branch_classification(artifact, git).await?)
            } else {
                None
            };
            let tip = if let Some(classification) = &remote_classification {
                classification.tip.as_str().to_owned()
            } else {
                self.cleanup_branch_tip(artifact, git, Instant::now() + Duration::from_secs(30))
                    .await?
            };
            if tip != artifact.identity {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "branch tip moved since the plan was retained",
                ));
            }
            self.check_cleanup_worker_shutdown()?;
            Self::delete_local_branch(git, &artifact.identity).await?;
            if let Some(classification) = remote_classification {
                Self::delete_remote_branch(
                    &self.inner.data_root,
                    git,
                    &classification.remote,
                    &classification.url,
                )
                .await
                .map_err(|error| {
                    Error::new(ErrorCode::RemoteDeleteFailed, (*error.message).clone())
                })?;
            }
            return Ok(CleanupRemoval::Removed(0));
        }
        if artifact.kind == ArtifactKind::NativeSession {
            // Local native stores are never deleted as files. Codex threads
            // are archived through the harness app-server API and OpenCode
            // sessions are deleted through the harness's documented session
            // delete on the retained per-Agent store; every other harness
            // has no documented archive surface and stays kept. Only a
            // Swarm-created Agent's session is ever archived: attached or
            // observed sessions belong to their own producer.
            let agent = self
                .inner
                .store
                .lock()
                .await
                .get_agent(&artifact.agent)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent absent"))?;
            if !swarm_created_session_agent(&agent) || !native_archive_supported(&artifact.purpose)
            {
                return Err(Error::new(
                    ErrorCode::NoNativeArchive,
                    "harness has no native archive method",
                ));
            }
            {
                let store = self.inner.store.lock().await;
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "native session authority changed",
                    ));
                }
            }
            let (profile, native_ref) = frozen_archive_profile(&agent, artifact)?;
            self.check_cleanup_worker_shutdown()?;
            return self
                .inner
                .plugin_host
                .archive_native_session(profile, &native_ref, &agent)
                .await
                .map_err(|error| {
                    if matches!(
                        error.code.as_str(),
                        "unavailable"
                            | "unknown"
                            | "cancelled"
                            | "busy"
                            | "native_readback"
                            | "source_integrity"
                            | "native_archive_failed"
                    ) {
                        // Transport, timeout or shutdown: the archive may or
                        // may not have happened. Never claim a skip.
                        Error::new(ErrorCode::Unknown, (*error.message).clone())
                    } else {
                        error
                    }
                })
                .map(|()| CleanupRemoval::Removed(0));
        }
        if artifact.kind == ArtifactKind::Worktree {
            return self
                .cleanup_remove_worktree(principal, item, &request.id, automatic)
                .await
                .map(|bytes| {
                    if item.reason == "already_absent" {
                        CleanupRemoval::AlreadyAbsent
                    } else {
                        CleanupRemoval::Removed(bytes)
                    }
                });
        }
        if let Some(expires_at) = artifact.expires_at
            && now_ms() < expires_at
        {
            return Err(Error::new(
                if is_stand_artifact(artifact) {
                    ErrorCode::StandNotExpired
                } else {
                    ErrorCode::NotExpired
                },
                "artifact has not expired",
            ));
        }
        if let Some((missing, parent)) = self.observe_cleanup_directory_absence(artifact)? {
            if item.reason != "already_absent" && missing != Path::new(&artifact.path) {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "artifact ancestor disappeared after planning",
                ));
            }
            let absence_deadline = Instant::now() + CLEANUP_ABSENCE_OBSERVATION_BUDGET;
            {
                let store = self.inner.store.lock().await;
                self.check_cleanup_worker_shutdown()?;
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "cleanup authority or generation changed",
                    ));
                }
            }
            crate::workspace_git::wait_for_absence_grace(absence_deadline).await?;
            let store = self.inner.store.lock().await;
            if !store.cleanup_authorized(principal, artifact)?
                || !store.cleanup_agent_quiescent(artifact)?
            {
                return Err(Error::new(
                    ErrorCode::AgentNotQuiescent,
                    "cleanup authority or generation changed",
                ));
            }
            crate::workspace_git::confirm_worktree_absence(&missing, &parent).map_err(|error| {
                if error.code == ErrorCode::WorktreePresent {
                    Error::new(
                        ErrorCode::IdentityChanged,
                        "artifact reappeared during absence verification",
                    )
                } else {
                    error
                }
            })?;
            return Ok(CleanupRemoval::AlreadyAbsent);
        }
        if item.reason == "already_absent" {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "artifact directory reappeared after planning",
            ));
        }
        let retired_anchor = if retired_store {
            Some(self.recheck_retired_opencode_store(artifact).await?)
        } else {
            None
        };
        if is_stand_artifact(artifact) {
            if !cfg!(windows) {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "handle deletion is unavailable on this platform",
                ));
            }
            owned_path
                .as_ref()
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::IdentityChanged,
                        "stand directory is no longer held",
                    )
                })?
                .require_identity(&artifact.identity)?;
        }
        let agent = self
            .inner
            .store
            .lock()
            .await
            .get_agent(&artifact.agent)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent absent"))?;
        let path = self
            .checked_cleanup_artifact_path(&agent, artifact, true)
            .await?;
        let owned_path = require_same_cleanup_path(owned_path, &path)?;
        self.cleanup_check_git(
            &agent,
            &path,
            retired_store || artifact.is_owned_cleanup_child(),
        )
        .await?;
        if is_stand_artifact(artifact) {
            Self::cleanup_check_daemon_lock(Path::new(&artifact.path))?;
            {
                let store = self.inner.store.lock().await;
                self.check_cleanup_worker_shutdown()?;
                if !store.cleanup_authorized(principal, artifact)?
                    || !store.cleanup_agent_quiescent(artifact)?
                {
                    return Err(Error::new(
                        ErrorCode::AgentNotQuiescent,
                        "cleanup authority or generation changed",
                    ));
                }
            }
            return crate::stand_cleanup::apply_stand_artifact(
                &self.inner.data_root,
                owned_path,
                &artifact.identity,
            )
            .await
            .map(CleanupRemoval::Removed);
        }
        #[cfg(windows)]
        {
            let tree = open_cleanup_tree(
                owned_path,
                Duration::from_secs(120),
                is_cargo_target_artifact(artifact),
            )
            .await?;
            if tree.identity != artifact.identity {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "artifact directory was substituted",
                ));
            }
            if artifact.kind == ArtifactKind::DataDir {
                // Re-verify at apply time: a live private daemon or a process
                // holding the directory keeps it, even if the lock lapsed at
                // plan time.
                Self::cleanup_check_daemon_lock(Path::new(&artifact.path))?;
            }
            let store = self.inner.store.lock().await;
            self.check_cleanup_worker_shutdown()?;
            if let Some(anchor) = &retired_anchor {
                let current = store.retired_native_store_anchor(&artifact.agent)?;
                if current.generation != artifact.generation
                    || current.native_scope != anchor.native_scope
                    || current.native_ref != anchor.native_ref
                {
                    return Err(Error::new(
                        ErrorCode::NativeScopeUnverified,
                        "retired store binding changed after verification",
                    ));
                }
            }
            let owned_tree =
                artifact.state == "ownership_root" || artifact.is_owned_cleanup_child();
            if (owned_tree || retired_store) && tree.contains_daemon_lock {
                return Err(Error::new(
                    ErrorCode::NestedDaemonLock,
                    "owned artifact root contains a private daemon.lock marker",
                ));
            }
            if store.cleanup_root_has_descendants(artifact)? {
                return Err(Error::new(
                    ErrorCode::ArtifactRootHasDescendants,
                    "owned artifact root still has retained descendants",
                ));
            }
            if !store.cleanup_authorized(principal, artifact)?
                || !store.cleanup_agent_quiescent(artifact)?
            {
                return Err(Error::new(
                    ErrorCode::AgentNotQuiescent,
                    "cleanup authority or generation changed",
                ));
            }
            // The reservation fences Agent resume and another artifact
            // attempt after this dispatch check. The pinned tree owns removal
            // while the Store remains available to readers and other Agents.
            let router = self.clone();
            let delete =
                tokio::task::spawn_blocking(move || tree.remove(|| router.is_force_requested()));
            drop(store);
            delete
                .await
                .map_err(|_| {
                    Error::new(ErrorCode::Unknown, "cleanup deletion worker did not settle")
                })?
                .map(CleanupRemoval::Removed)
        }
        #[cfg(not(windows))]
        {
            let _ = owned_path;
            let _ = retired_anchor;
            Err(Error::new(
                ErrorCode::Unsupported,
                "handle deletion is unavailable on this platform",
            ))
        }
    }

    async fn cleanup_check_git(&self, agent: &Agent, path: &Path, independent: bool) -> Result<()> {
        let canonical = std::fs::canonicalize(path)
            .map_err(|_| Error::new(ErrorCode::Unavailable, "artifact directory unavailable"))?;
        let path = canonical.as_path();
        let workspace = if independent {
            None
        } else {
            let workspace = agent.workspace.as_deref().ok_or_else(|| {
                Error::new(ErrorCode::Unavailable, "artifact Agent has no workspace")
            })?;
            let retained = self.inner.store.lock().await.get_workspace(&agent.id)?;
            let root = if Path::new(workspace).is_dir() {
                workspace.to_owned()
            } else {
                retained
                    .as_ref()
                    .map(|w| w.repo_path.as_str())
                    .ok_or_else(|| {
                        Error::new(ErrorCode::Unavailable, "artifact Git workspace unavailable")
                    })?
                    .to_owned()
            };
            Some(root)
        };
        let probe = crate::git_monitor::GitProbe::new()?;
        let deadline = Instant::now() + Duration::from_secs(10);
        // Check both the retained workspace and the candidate's actual containing
        // repository. Another checkout's tracked descendants are protected too.
        // Both locations are checked with their own rev-parse identity and
        // root-protection verdict at decision time. Only the `ls-files`
        // tracked-content listing is reused: for one repository and one
        // absolute pathspec its emptiness (the only verdict the caller reads,
        // alongside the exit code) cannot depend on which directory of that
        // repository the query runs in, so a second location under an
        // already-checked top reuses that listing instead of spawning the
        // same query again.
        let mut prior_ls_files: Option<(PathBuf, i32, Vec<u8>)> = None;
        for (location, required) in workspace
            .as_deref()
            .map(|root| (Path::new(root), !agent.chat))
            .into_iter()
            .chain(std::iter::once((path, false)))
        {
            // The identity and tracked-content probes are independent reads:
            // the pathspec depends only on the artifact path, so both spawn
            // together and the verdict logic below reads the joined results
            // in the same order as the former sequential probes.
            let argument = crate::git_monitor::git_path_argument(path)?;
            let rev_args = ["rev-parse", "--path-format=absolute", "--show-toplevel"];
            let ls_args = ["ls-files", "-z", "--", argument.as_str()];
            let (top, files) = tokio::join!(
                probe.workspace_command(location, &rev_args, deadline),
                probe.workspace_command(location, &ls_args, deadline)
            );
            let top = top?;
            if top.code != 0 {
                if !required && top.code == 128 {
                    continue;
                }
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "artifact Git identity unavailable",
                ));
            }
            let top = std::str::from_utf8(&top.stdout)
                .map_err(|_| Error::new(ErrorCode::Unavailable, "Git path unavailable"))?
                .trim_end_matches(['\r', '\n']);
            let top = std::fs::canonicalize(top)
                .map_err(|_| Error::new(ErrorCode::Unavailable, "Git root unavailable"))?;
            if path == top || top.starts_with(path) {
                return Err(Error::new(
                    ErrorCode::TrackedContent,
                    "repository root is protected",
                ));
            }
            if path.starts_with(&top) {
                let (code, stdout) = if let Some((prior_top, code, stdout)) =
                    prior_ls_files.as_ref()
                    && *prior_top == top
                {
                    (*code, stdout.clone())
                } else {
                    let files = files?;
                    prior_ls_files = Some((top.clone(), files.code, files.stdout.clone()));
                    (files.code, files.stdout)
                };
                if code != 0 {
                    return Err(Error::new(
                        ErrorCode::Unavailable,
                        "tracked content check unavailable",
                    ));
                }
                if !stdout.is_empty() {
                    return Err(Error::new(
                        ErrorCode::TrackedContent,
                        "artifact contains tracked source",
                    ));
                }
            }
        }
        Ok(())
    }

    async fn cleanup_remove_worktree(
        &self,
        principal: &str,
        item: &CleanupCandidate,
        apply_id: &str,
        automatic: bool,
    ) -> Result<u64> {
        let artifact = &item.artifact;
        let retired = if let Some(retirement) = &item.stopped_retirement {
            if principal != "owner" {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "stopped retirement requires the Owner",
                ));
            }
            let workspace = {
                let store = self.inner.store.lock().await;
                let workspace = store.workspace_removal_eligibility(&artifact.agent, now_ms())?;
                require_stopped_retirement(&store, artifact, &workspace, retirement)?;
                workspace
            };
            let deadline = Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
            self.verify_stopped_retirement(&workspace, &retirement.tip, deadline)
                .await?;
            Some(workspace)
        } else {
            None
        };
        let mut progress = self.progress_receiver();
        let admission = {
            let mut store = self.inner.store.lock().await;
            if !store.cleanup_authorized(principal, artifact)?
                || !store.cleanup_agent_quiescent(artifact)?
            {
                return Err(Error::new(
                    ErrorCode::AgentNotQuiescent,
                    "worktree authority changed",
                ));
            }
            let preparation = store.workspace_removal_eligibility(&artifact.agent, now_ms())?;
            if let Some(retirement) = &item.stopped_retirement {
                require_stopped_retirement(&store, artifact, &preparation, retirement)?;
                if retired.as_ref() != Some(&preparation) {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "checkout custody changed during retirement proof",
                    ));
                }
            }
            let id = eliot_store::cleanup_worktree_command_id(apply_id, &artifact.id)?;
            let mut request = SubmitCommand::new(id, "worktree.remove");
            request.target = Some(artifact.agent.clone());
            // The removal targets the live workspace binding, not the
            // artifact's creation-time fence: resume, restart-resume and
            // switch advance the generation without rolling that fence
            // forward.
            request.expected_generation = Some(preparation.target_generation);
            request.args = if item.reason == "already_absent" {
                let git = check_worktree_binding(artifact, &preparation)?;
                match std::fs::symlink_metadata(&git.admin) {
                    Ok(_) if directory_identity(Path::new(&git.admin))? != git.admin_identity => {
                        return Err(Error::new(
                            ErrorCode::IdentityChanged,
                            "worktree administration identity changed",
                        ));
                    }
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                        return Err(Error::new(
                            ErrorCode::PlatformIo,
                            format!("inspect worktree administration: {error}"),
                        ));
                    }
                    _ => {}
                }
                json!({"observe_missing": true})
            } else {
                check_worktree_artifact(artifact, &preparation)?;
                let tip = item
                    .stopped_retirement
                    .as_ref()
                    .map(|proof| &proof.tip)
                    .or_else(|| {
                        artifact
                            .git
                            .as_ref()
                            .and_then(|git| git.planned_tip.as_ref())
                    })
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "worktree cleanup plan has no tip",
                        )
                    })?;
                if automatic {
                    json!({"expected_tip": tip, "cleanup_mode": if item.reason == EARLY_RECLAIM {
                        "automatic_early"
                    } else {
                        "automatic"
                    }})
                } else {
                    json!({"expected_tip": tip})
                }
            };
            let admission = if principal == "owner" {
                self.admit_prepared_submission(
                    &mut store,
                    principal,
                    PreparedSubmission {
                        request,
                        workspace: None,
                    },
                    SubmissionContext::default(),
                )?
            } else {
                self.check_command_admission_mode(&request.verb)?;
                store.submit_manager_worktree_cleanup(
                    principal,
                    apply_id,
                    &artifact.id,
                    &request,
                    now_ms(),
                )?
            };
            self.publish_locked(&admission.events);
            admission
        };
        self.schedule_admission(&admission);
        self.signal_progress();
        let unknown = || {
            Error::new(
                ErrorCode::Unknown,
                format!(
                    "worktree removal {} has no exact settlement",
                    admission.command.id
                ),
            )
        };
        timeout(Duration::from_secs(90), async {
            loop {
                let command = self
                    .inner
                    .store
                    .lock()
                    .await
                    .get_command(&admission.command.id)
                    .map_err(|_| unknown())?
                    .ok_or_else(unknown)?;
                match command.state {
                    CommandState::Applied => return Ok(0),
                    CommandState::Unknown => return Err(unknown()),
                    state if state.is_terminal() => {
                        if state == CommandState::Failed
                            && command
                                .outcome
                                .as_ref()
                                .is_some_and(eliot_store::Store::worktree_failure_may_have_effect)
                        {
                            return Err(unknown());
                        }
                        let refusal = command
                            .outcome
                            .as_ref()
                            .map(|outcome| outcome.get("result").unwrap_or(outcome));
                        let code = refusal
                            .and_then(|outcome| outcome.get("code"))
                            .and_then(Value::as_str)
                            .unwrap_or("worktree_remove_refused");
                        let code = ErrorCode::decode_wire(code).ok_or_else(|| {
                            Error::new(ErrorCode::InvalidReply, "stored error code exceeds limit")
                        })?;
                        let message = refusal
                            .and_then(|outcome| outcome.get("message"))
                            .and_then(Value::as_str)
                            .unwrap_or("worktree removal settled without a recorded reason");
                        let error = Error::new(code, message);
                        return Err(
                            match refusal.and_then(|outcome| outcome["where"].as_str()) {
                                Some(location) => error.with_where(location),
                                None => error,
                            },
                        );
                    }
                    _ => {}
                }
                progress.changed().await.map_err(|_| unknown())?;
            }
        })
        .await
        .map_err(|_| unknown())?
    }

    async fn cleanup_branch_classification(
        &self,
        artifact: &ArtifactView,
        git: &CleanupGitBinding,
    ) -> Result<BranchClassification> {
        let workspace = self
            .inner
            .store
            .lock()
            .await
            .get_workspace(&artifact.agent)?;
        if workspace.is_some_and(|workspace| {
            workspace.phase != WorkspacePhase::Removed
                && workspace.requested_branch == git.branch
                && workspace.repo_common_dir == git.common
        }) {
            return Err(Error::new(
                ErrorCode::WorktreeAttached,
                "the retained worktree still uses this branch",
            ));
        }
        classify_branch(
            &self.inner.data_root,
            &git.repo,
            Path::new(&git.common),
            &git.branch,
            Instant::now() + Duration::from_secs(60),
        )
        .await
    }

    async fn classify_cleanup_branch(
        &self,
        candidate: &mut CleanupCandidate,
        deadline: Instant,
    ) -> Result<()> {
        let artifact = &mut candidate.artifact;
        let git = artifact
            .git
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "branch Git binding absent"))?;
        let tip = self.cleanup_branch_tip(artifact, git, deadline).await?;
        if tip != artifact.identity {
            self.inner
                .store
                .lock()
                .await
                .refresh_cleanup_branch_tip(artifact, &tip)?;
            artifact.identity = tip;
        }
        candidate.verdict = "safe".to_owned();
        candidate.reason = "local_branch_retirement".to_owned();
        candidate.bytes = Some(0);
        Ok(())
    }

    async fn cleanup_branch_tip(
        &self,
        artifact: &ArtifactView,
        git: &CleanupGitBinding,
        deadline: Instant,
    ) -> Result<String> {
        let workspace = self
            .inner
            .store
            .lock()
            .await
            .get_workspace(&artifact.agent)?;
        if workspace.is_some_and(|workspace| {
            workspace.phase != WorkspacePhase::Removed
                && workspace.requested_branch == git.branch
                && workspace.repo_common_dir == git.common
        }) {
            return Err(Error::new(
                ErrorCode::WorktreeAttached,
                "the retained worktree still uses this branch",
            ));
        }
        Self::pin_local_branch_tip(&git.repo, Path::new(&git.common), &git.branch, deadline).await
    }

    /// Pin a local branch tip for retirement without an upstream containment
    /// scan. The archive ref collision check is local and never contacts a remote.
    pub(crate) async fn pin_local_branch_tip(
        repo: &str,
        common: &Path,
        branch: &str,
        deadline: Instant,
    ) -> Result<String> {
        if !crate::git_actions::valid_cleanup_branch(branch) {
            return Err(Error::new(
                ErrorCode::InvalidBranch,
                "branch name is not admissible",
            ));
        }
        let probe = crate::git_monitor::GitProbe::new()?;
        let branch_ref = format!("refs/heads/{branch}");
        let archive_ref = format!("refs/eliot/archive/{branch}");
        // Both ref reads are independent: joining them keeps the same
        // commands and the same error precedence as the sequential reads.
        let (branch, archive) = tokio::join!(
            Self::cleanup_ref_oid(&probe, repo, common, &branch_ref, deadline),
            Self::cleanup_ref_oid(&probe, repo, common, &archive_ref, deadline)
        );
        let tip =
            branch?.ok_or_else(|| Error::new(ErrorCode::BranchAbsent, "local branch is absent"))?;
        if archive?.is_some_and(|archived| archived != tip) {
            return Err(Error::new(
                ErrorCode::ArchiveCollision,
                "local branch archive ref already names a different tip",
            ));
        }
        Ok(tip)
    }

    /// Atomically create or verify the local archive ref and CAS-delete the
    /// branch ref. Checkout guards and the plan's pinned local tip are checked
    /// immediately before each transaction.
    pub(crate) async fn delete_local_branch(
        git: &CleanupGitBinding,
        expected_tip: &str,
    ) -> Result<()> {
        if !crate::git_actions::valid_cleanup_branch(&git.branch) {
            return Err(Error::new(
                ErrorCode::InvalidBranch,
                "branch name is not admissible",
            ));
        }
        if !eliot_core::api::is_git_oid(expected_tip) {
            return Err(Error::new(
                ErrorCode::InvalidBranch,
                "branch tip is invalid",
            ));
        }
        let repo = git.repo.as_str();
        let common = Path::new(&git.common);
        let probe = crate::git_monitor::GitProbe::new()?;
        let deadline = Instant::now() + Duration::from_secs(30);
        let branch_ref = format!("refs/heads/{}", git.branch);
        let archive_ref = format!("refs/eliot/archive/{}", git.branch);
        let branch_tip = Self::cleanup_ref_oid(&probe, repo, common, &branch_ref, deadline).await?;
        let archive_tip =
            Self::cleanup_ref_oid(&probe, repo, common, &archive_ref, deadline).await?;
        if archive_tip
            .as_deref()
            .is_some_and(|archived| archived != expected_tip)
        {
            return Err(Error::new(
                ErrorCode::ArchiveCollision,
                "local branch archive ref already names a different tip",
            ));
        }
        match branch_tip.as_deref() {
            Some(tip) if tip != expected_tip => {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "branch tip moved since planning",
                ));
            }
            None if archive_tip.as_deref() == Some(expected_tip) => return Ok(()),
            None => {
                return Err(Error::new(
                    ErrorCode::BranchAbsent,
                    "local branch is absent",
                ));
            }
            Some(_) => {}
        }
        Self::ensure_branch_detached(&probe, repo, common, &git.branch, deadline).await?;
        let archive = match archive_tip {
            Some(_) => format!("verify {archive_ref} {expected_tip}"),
            None => format!("create {archive_ref} {expected_tip}"),
        };
        let transaction = format!(
            "start\noption no-deref\n{archive}\noption no-deref\ndelete {branch_ref} {expected_tip}\nprepare\ncommit\n"
        );
        let refusal =
            Self::run_branch_ref_transaction(&probe, repo, common, &transaction, deadline).await?;
        let unknown = || {
            Error::new(
                ErrorCode::Unknown,
                "exact local branch retirement could not be confirmed",
            )
        };
        let branch_after = Self::cleanup_ref_oid(&probe, repo, common, &branch_ref, deadline)
            .await
            .map_err(|_| unknown())?;
        let archive_after = Self::cleanup_ref_oid(&probe, repo, common, &archive_ref, deadline)
            .await
            .map_err(|_| unknown())?;
        if archive_after.as_deref() == Some(expected_tip) && branch_after.is_none() {
            return Ok(());
        }
        if let Some(refusal) = refusal
            && branch_after == branch_tip
            && archive_after == archive_tip
        {
            // Git is run with LC_ALL=C. This D/F conflict includes the
            // blocking ref and the exact archive ref Git tried to create.
            let conflict = format!("' exists; cannot create '{archive_ref}'");
            if let Some((before, _)) = refusal.split_once(&conflict)
                && let Some((_, blocking_ref)) = before.rsplit_once(": '")
            {
                return Err(Error::new(
                    ErrorCode::ArchiveCollision,
                    format!(
                        "Git could not create the archive because {blocking_ref} already exists"
                    ),
                ));
            }
            return Err(Error::new(ErrorCode::BranchDeleteRefused, refusal));
        }
        Err(unknown())
    }

    async fn ensure_branch_detached(
        probe: &crate::git_monitor::GitProbe,
        repo: &str,
        common: &Path,
        branch: &str,
        deadline: Instant,
    ) -> Result<()> {
        let binding = GitBinding {
            git_dir: common,
            common_dir: common,
        };
        let worktrees = probe
            .workspace_command_bound(
                Path::new(repo),
                &["worktree", "list", "--porcelain", "-z"],
                binding,
                deadline,
            )
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::BranchReadFailed,
                    "worktree attachments are unreadable",
                )
            })?;
        if worktrees.code != 0 {
            return Err(Error::new(
                ErrorCode::BranchReadFailed,
                "worktree attachments are unreadable",
            ));
        }
        let attached = format!("branch refs/heads/{branch}");
        if worktrees
            .stdout
            .split(|byte| *byte == 0)
            .any(|field| field == attached.as_bytes())
        {
            return Err(Error::new(
                ErrorCode::BranchCheckedOut,
                "branch is checked out in a live worktree",
            ));
        }
        Ok(())
    }

    async fn cleanup_ref_oid(
        probe: &crate::git_monitor::GitProbe,
        repo: &str,
        common: &Path,
        reference: &str,
        deadline: Instant,
    ) -> Result<Option<String>> {
        let binding = GitBinding {
            git_dir: common,
            common_dir: common,
        };
        let root = Path::new(repo);
        let output = probe
            .workspace_command_bound(
                root,
                &[
                    "for-each-ref",
                    "--format=%(refname)%00%(objectname)%00%(symref)",
                    reference,
                ],
                binding,
                deadline,
            )
            .await
            .map_err(|_| Error::new(ErrorCode::BranchReadFailed, "Git ref could not be read"))?;
        if output.code != 0 {
            return Err(Error::new(
                ErrorCode::BranchReadFailed,
                "Git ref could not be read",
            ));
        }
        for line in output.stdout.split(|byte| *byte == b'\n') {
            let mut fields = line
                .strip_suffix(b"\r")
                .unwrap_or(line)
                .split(|byte| *byte == 0);
            if fields.next() != Some(reference.as_bytes()) {
                continue;
            }
            let oid = fields
                .next()
                .and_then(|field| std::str::from_utf8(field).ok())
                .filter(|oid| eliot_core::api::is_git_oid(oid))
                .ok_or_else(|| {
                    Error::new(ErrorCode::BranchReadFailed, "Git ref object id is invalid")
                })?;
            if fields.next() != Some(b"") {
                return Err(Error::new(
                    ErrorCode::BranchReadFailed,
                    "branch retirement requires direct Git refs",
                ));
            }
            return Ok(Some(oid.to_owned()));
        }
        Ok(None)
    }

    /// Return a known Git refusal only for a quiescent nonzero exit.
    /// The caller must read the refs to classify the effect.
    async fn run_branch_ref_transaction(
        probe: &crate::git_monitor::GitProbe,
        repo: &str,
        common: &Path,
        transaction: &str,
        deadline: Instant,
    ) -> Result<Option<String>> {
        use crate::scripts::process::{ProcessFailure, ProcessOutcome};
        let binding = GitBinding {
            git_dir: common,
            common_dir: common,
        };
        let command = probe
            .prepare_workspace_command(
                Path::new(repo),
                &["update-ref", "--stdin"],
                binding,
                deadline,
            )
            .await?;
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "branch retirement deadline elapsed",
            ));
        }
        let (_keep_open, cancellation) = tokio::sync::watch::channel(false);
        match crate::scripts::process::run_owned_process(
            command,
            transaction.as_bytes().to_vec(),
            timeout,
            std::sync::Arc::new(eliot_core::SecretPolicy::default()),
            cancellation,
        )
        .await
        {
            ProcessOutcome::Completed(capture) if capture.status.success() => Ok(None),
            ProcessOutcome::Completed(capture)
            | ProcessOutcome::Failed {
                reason: ProcessFailure::Exit,
                capture: Some(capture),
            } => {
                let stderr = capture.stderr.text.trim();
                let detail = stderr
                    .lines()
                    .find(|line| line.starts_with("fatal:"))
                    .unwrap_or(stderr);
                Ok(Some(if detail.is_empty() {
                    format!("Git update-ref exited with {}", capture.status)
                } else {
                    eliot_core::SecretPolicy::default().redact_bounded(detail, 1024)
                }))
            }
            ProcessOutcome::Failed {
                reason: ProcessFailure::Exit,
                capture: None,
            } => Ok(Some("Git update-ref exited unsuccessfully".to_owned())),
            ProcessOutcome::NotSpawned(error) | ProcessOutcome::ProgramUnrunnable(error) => {
                Err(error)
            }
            ProcessOutcome::Unknown {
                quiescent: false, ..
            } => Err(Error::new(
                ErrorCode::Unknown,
                "local branch retirement process custody is uncertain",
            )),
            _ => Ok(None),
        }
    }

    /// Owner-only remote deletion after the local branch is already gone. The
    /// push runs through the isolated transport and the remote branch is
    /// verified absent before and after the push.
    async fn delete_remote_branch(
        data_root: &Path,
        git: &CleanupGitBinding,
        remote: &str,
        url: &str,
    ) -> Result<()> {
        use crate::git_actions::{CleanupTransportOp, run_cleanup_transport};
        if !crate::git_actions::valid_cleanup_branch(&git.branch) {
            return Err(Error::new(
                ErrorCode::InvalidBranch,
                "branch name is not admissible",
            ));
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        if Self::remote_branch_present(data_root, git, remote, url, deadline).await? {
            let push = run_cleanup_transport(
                data_root,
                &git.repo,
                remote,
                url,
                Some(&git.branch),
                CleanupTransportOp::PushDelete,
                deadline,
            )
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::RemoteDeleteFailed,
                    format!("remote branch deletion is unavailable: {}", error.message),
                )
            })?;
            if push.interrupted || !push.quiescent || push.exit_code != Some(0) {
                return Err(Error::new(
                    ErrorCode::RemoteDeleteFailed,
                    "remote branch deletion did not complete",
                ));
            }
        }
        if Self::remote_branch_present(data_root, git, remote, url, deadline).await? {
            return Err(Error::new(
                ErrorCode::RemoteDeleteFailed,
                "remote branch is still present after deletion",
            ));
        }
        Ok(())
    }

    async fn remote_branch_present(
        data_root: &Path,
        git: &CleanupGitBinding,
        remote: &str,
        url: &str,
        deadline: Instant,
    ) -> Result<bool> {
        use crate::git_actions::{CleanupTransportOp, run_cleanup_transport};
        let heads = run_cleanup_transport(
            data_root,
            &git.repo,
            remote,
            url,
            Some(&git.branch),
            CleanupTransportOp::ListHeads,
            deadline,
        )
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::RemoteCheckFailed,
                "branch remote check is unavailable",
            )
        })?;
        if heads.interrupted || !heads.quiescent || heads.exit_code != Some(0) {
            return Err(Error::new(
                ErrorCode::RemoteCheckFailed,
                "branch remote check did not complete",
            ));
        }
        Ok(!heads.stdout.is_empty())
    }
}

#[cfg(windows)]
fn remove_runtime_temp(parent: Arc<Directory>, name: &str, identity: &str) -> Result<()> {
    let path = parent.path.join(name);
    match std::fs::symlink_metadata(&path) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "Runtime temporary directory could not be inspected",
            ));
        }
    }
    let deadline = std::time::Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT;
    let tree = CleanupTree::open(parent, &path, deadline, true)?;
    if tree.creation_identity()? != identity || tree.contains_daemon_lock {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "Runtime temporary directory custody changed",
        ));
    }
    tree.remove(|| std::time::Instant::now() >= deadline)?;
    Ok(())
}

struct TerminalScratchRefusal {
    seen: bool,
    observation: TerminalScratchObservation,
    diagnostic: (ErrorCode, [u8; 32]),
}

#[cfg(windows)]
struct TerminalScratchObservation {
    workspace_update: i64,
    root_stamp: Option<(u64, u64, u32)>,
    dot_git_stamp: Option<(u64, u64, u32)>,
    worktree: Option<crate::platform::windows::DirectoryChange>,
    git_admin: Option<crate::platform::windows::DirectoryChange>,
}

#[cfg(windows)]
impl TerminalScratchObservation {
    fn observe(data_root: &Path, workspace: &eliot_core::WorkspacePreparation) -> Self {
        use crate::platform::windows::DirectoryChange;

        let root = Path::new(&workspace.worktree_path);
        let worktree = crate::workspaces::require_managed_cleanup_path(data_root, root)
            .ok()
            .and_then(|()| DirectoryChange::watch(root));
        let git_admin = worktree.as_ref().and_then(|_| {
            let common = Path::new(&workspace.repo_common_dir);
            let admin = crate::workspace_git::linked_watch_admin(root, common)?;
            DirectoryChange::watch(&admin)
        });
        Self {
            workspace_update: workspace.updated_at,
            root_stamp: Self::stamp(root),
            dot_git_stamp: Self::stamp(&root.join(".git")),
            worktree,
            git_admin,
        }
    }

    fn changed(&self, workspace: &eliot_core::WorkspacePreparation) -> bool {
        use crate::platform::windows::DirectoryChange;

        let root = Path::new(&workspace.worktree_path);
        self.workspace_update != workspace.updated_at
            || self.worktree.as_ref().is_some_and(DirectoryChange::changed)
            || self
                .git_admin
                .as_ref()
                .is_some_and(DirectoryChange::changed)
            || self.root_stamp != Self::stamp(root)
            || self.dot_git_stamp != Self::stamp(&root.join(".git"))
    }

    // Windows subtree notifications omit the watched directory's own metadata.
    // The stamps also detect an absent or unavailable root being restored.
    fn stamp(path: &Path) -> Option<(u64, u64, u32)> {
        use std::os::windows::fs::MetadataExt;

        let metadata = std::fs::symlink_metadata(path).ok()?;
        Some((
            metadata.creation_time(),
            metadata.last_write_time(),
            metadata.file_attributes(),
        ))
    }
}

#[cfg(not(windows))]
struct TerminalScratchObservation {
    workspace_update: i64,
    root_stamp: Option<(std::time::SystemTime, u64)>,
    dot_git_stamp: Option<(std::time::SystemTime, u64)>,
}

#[cfg(not(windows))]
impl TerminalScratchObservation {
    fn observe(_data_root: &Path, workspace: &eliot_core::WorkspacePreparation) -> Self {
        let root = Path::new(&workspace.worktree_path);
        Self {
            workspace_update: workspace.updated_at,
            root_stamp: Self::stamp(root),
            dot_git_stamp: Self::stamp(&root.join(".git")),
        }
    }

    fn changed(&self, workspace: &eliot_core::WorkspacePreparation) -> bool {
        let root = Path::new(&workspace.worktree_path);
        self.workspace_update != workspace.updated_at
            || self.root_stamp != Self::stamp(root)
            || self.dot_git_stamp != Self::stamp(&root.join(".git"))
    }

    fn stamp(path: &Path) -> Option<(std::time::SystemTime, u64)> {
        let metadata = std::fs::symlink_metadata(path).ok()?;
        Some((metadata.modified().ok()?, metadata.len()))
    }
}

/// Ordered project ids of one verdict band, in traversal order. The
/// continuation pins these so a reclassified project (same settings
/// revision, different verdict) is detected instead of skipped or repeated.
fn project_ids(candidates: &[CleanupCandidate]) -> Vec<String> {
    candidates
        .iter()
        .map(|item| item.artifact.project.clone())
        .collect()
}

fn require_stopped_retirement(
    store: &eliot_store::Store,
    artifact: &ArtifactView,
    workspace: &eliot_core::WorkspacePreparation,
    retirement: &StoppedWorktreeRetirement,
) -> Result<()> {
    if workspace.target_generation != retirement.generation
        || !store.get_agent(&artifact.agent)?.is_some_and(|agent| {
            agent.generation == retirement.generation && agent.state == AgentState::Stopped
        })
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "retirement no longer owns the stopped generation",
        ));
    }
    check_worktree_artifact(artifact, workspace)
}

fn stopped_worktree_cursor(request: &CleanupPlanRequest) -> Result<(String, Option<String>)> {
    let binding = cleanup_plan_request_binding("owner", request, false, false)?;
    let Some(token) = request.continuation.as_deref() else {
        return Ok((binding, None));
    };
    let page = PlanContinuation::decode(token)?;
    if page.request_binding.as_ref() != Some(&binding) || page.backfill_after.is_none() {
        return Err(Error::invalid_field(
            "continuation",
            "stopped worktree cursor",
        ));
    }
    Ok((binding, page.backfill_after))
}

fn stopped_worktree_continuation(
    binding: String,
    last: Option<&str>,
    more: bool,
) -> Result<Option<String>> {
    if !more {
        return Ok(None);
    }
    let last = last.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stopped worktree page has no cursor",
        )
    })?;
    PlanContinuation {
        backfill_after: Some(last.to_owned()),
        request_binding: Some(binding),
        ..Default::default()
    }
    .encode()
    .map(Some)
}

fn cleanup_plan_request_binding(
    principal: &str,
    request: &CleanupPlanRequest,
    bulk: bool,
    age_order: bool,
) -> Result<String> {
    #[derive(serde::Serialize)]
    struct PlanBinding<'a> {
        principal: &'a str,
        scope: CleanupScope,
        project: Option<&'a str>,
        older_than: Option<i64>,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        bulk: bool,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        age_order: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        worktree_cache_boot: Option<&'a str>,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        stopped_worktree_holds: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        stopped_older_than: Option<i64>,
    }
    let value = serde_json::to_value(PlanBinding {
        principal,
        scope: request.scope,
        project: request.project.as_deref(),
        older_than: request.older_than,
        bulk,
        age_order,
        worktree_cache_boot: request.worktree_cache_boot.as_deref(),
        stopped_worktree_holds: request.stopped_worktree_holds,
        stopped_older_than: request.stopped_older_than,
    })
    .map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "cleanup request binding could not encode",
        )
    })?;
    let digest = eliot_core::canonical_json_sha256(&value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "cleanup request binding could not encode",
        )
    })?;
    let mut binding = String::with_capacity(64);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in digest {
        binding.push(HEX[(byte >> 4) as usize] as char);
        binding.push(HEX[(byte & 0x0f) as usize] as char);
    }
    Ok(binding)
}

/// Whether a continued page may reuse its offsets: the settings revision
/// matches and the ordered project ids and verdict bands are unchanged. A
/// checkout appearing or disappearing reclassifies its project without
/// moving the revision; the saved positional offsets would then skip or
/// repeat a registration, so the page is stale instead.
fn continuation_order_valid(
    page: &PlanContinuation,
    revision: &Option<String>,
    safe: &[CleanupCandidate],
    kept: &[CleanupCandidate],
) -> bool {
    page.regs_revision == *revision
        && page.safe_ids.as_ref() == Some(&project_ids(safe))
        && page.kept_ids.as_ref() == Some(&project_ids(kept))
}

/// Splice one listing page in final candidate order: the already-offset
/// safe project rows, the classified artifact page, then the kept rows.
/// Caps the merged page at `MAX_CLEANUP_ITEMS` and reports how many
/// project rows each side contributed, so the continuation skips exactly
/// the rows already emitted (registration ids are minted fresh per plan
/// and can never serve as cursors).
fn merge_cleanup_page(
    safe: Vec<CleanupCandidate>,
    middle: Vec<CleanupCandidate>,
    kept: Vec<CleanupCandidate>,
    kept_skipped: usize,
) -> (Vec<CleanupCandidate>, usize, usize) {
    let safe_shown = safe.len();
    let mut items = safe;
    let room = MAX_CLEANUP_ITEMS - items.len();
    items.extend(middle.into_iter().take(room));
    let mut kept_shown = 0_usize;
    for item in kept
        .into_iter()
        .skip(kept_skipped)
        .take(MAX_CLEANUP_ITEMS - items.len())
    {
        items.push(item);
        kept_shown += 1;
    }
    (items, safe_shown, kept_shown)
}

/// Split the recorded `native:{scope}:{reference}` path into its reference.
/// The scope is cross-checked against the retained native identity so a
/// substituted path can never archive a different thread.
fn native_session_reference(artifact: &ArtifactView) -> Result<String> {
    let path = artifact.path.strip_prefix("native:").ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "native session path is malformed",
        )
    })?;
    let scope = artifact.identity.as_str();
    let reference = path
        .strip_prefix(scope)
        .and_then(|rest| rest.strip_prefix(':'))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "native session path is malformed",
            )
        })?;
    if reference.is_empty() || reference.len() > 512 || reference.chars().any(char::is_control) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "native session reference is malformed",
        ));
    }
    Ok(reference.to_owned())
}

fn frozen_archive_profile(agent: &Agent, artifact: &ArtifactView) -> Result<(Value, String)> {
    let reference = native_session_reference(artifact)?;
    let profile = agent.profile_snapshot.clone();
    if !swarm_created_session_agent(agent)
        || agent.id != artifact.agent
        || agent.generation != artifact.generation
        || agent.native_scope.as_deref() != Some(artifact.identity.as_str())
        || agent.native_ref.as_deref() != Some(reference.as_str())
        || !native_archive_supported(&agent.harness)
        || artifact.purpose != agent.harness
        || profile["harness"] != agent.harness.as_str()
    {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "archive identity differs from the frozen native store",
        ));
    }
    if eliot_core::api::HarnessCapabilities::of(&agent.harness).native_archive
        == Some(eliot_core::api::harness::NativeArchiveBinding::FrozenStore)
    {
        let binding: eliot_core::NativeStoreBinding = profile
            .get("native_store_binding")
            .cloned()
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "archive requires the frozen native store",
                )
            })
            .and_then(|value| {
                serde_json::from_value(value).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeScopeUnverified,
                        "frozen archive store is malformed",
                    )
                })
            })?;
        if binding.native_scope != artifact.identity {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "archive identity differs from the frozen native store",
            ));
        }
    }
    Ok((profile, reference))
}

/// Only a Swarm-created Agent's retained session may be archived: a
/// launched Agent, never an attached or observed session (including
/// observed native children) that belongs to its own producer.
fn swarm_created_session_agent(agent: &Agent) -> bool {
    !agent.observe_only && matches!(agent.origin, eliot_core::AgentOrigin::Eliot)
}

fn native_archive_supported(harness: &str) -> bool {
    eliot_core::api::HarnessCapabilities::of(harness)
        .native_archive
        .is_some()
}

fn cleanup_tree_root(artifact: &ArtifactView) -> Option<&str> {
    let (agent, _) = artifact.tree.last()?.split_once(':')?;
    Some(agent)
}

fn native_session_artifact(agent: &Agent) -> Option<ArtifactView> {
    Some(native_session_custody(
        agent,
        agent.native_scope.as_deref()?,
        agent.native_ref.as_deref()?,
    ))
}

pub(super) fn native_session_custody(agent: &Agent, scope: &str, reference: &str) -> ArtifactView {
    ArtifactView {
        reconciliation: None,
        id: ulid::Ulid::generate().to_string(),
        agent: agent.id.clone(),
        generation: agent.generation,
        project: agent.project.clone(),
        tree: Vec::new(),
        path: format!("native:{scope}:{reference}"),
        kind: ArtifactKind::NativeSession,
        purpose: agent.harness.clone(),
        identity: scope.to_owned(),
        created_at: agent.created_at,
        expires_at: None,
        state: "registered".to_owned(),
        git: None,
    }
}

impl Router {
    /// Keep a registered data directory while a private daemon lock or a
    /// live process holds it. A present `daemon.lock` with a live owner
    /// process (read from the sibling `daemon.json`, never by taking the
    /// lock) keeps the directory; a stale lock with a dead owner does not.
    /// An unreadable lock file also keeps: absence of proof is not proof of
    /// absence. Live processes holding open handles additionally refuse the
    /// tree open at plan and apply time.
    fn cleanup_check_daemon_lock(dir: &Path) -> Result<()> {
        let lock = dir.join("daemon.lock");
        match std::fs::symlink_metadata(&lock) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(_) => {
                return Err(Error::new(
                    ErrorCode::DaemonLockHeld,
                    "private daemon lock is unreadable; directory is kept",
                ));
            }
            Ok(metadata) => {
                if metadata.file_type().is_symlink() {
                    return Err(Error::new(
                        ErrorCode::IdentityChanged,
                        "private daemon lock is not a regular file",
                    ));
                }
                if !metadata.is_file() {
                    return Ok(());
                }
            }
        }
        if daemon_lock_owner_alive(dir) {
            return Err(Error::new(
                ErrorCode::DaemonLockHeld,
                "a live private daemon holds this data directory",
            ));
        }
        Ok(())
    }

    /// Classify one retirement artifact: the planning gate (quiescence,
    /// then the bound-worktree blocker) runs before any preflight, so a
    /// borrowed or assignment-bound worktree stays `keep` and its row is
    /// never fenced `unknown` across a restart. The apply-time recheck in
    /// `cleanup_remove` stays as the second gate.
    async fn classify_retirement_artifact(&self, artifact: ArtifactView) -> CleanupCandidate {
        let mut candidate = CleanupCandidate {
            stopped_retirement: None,
            artifact,
            bytes: None,
            verdict: "keep".to_owned(),
            reason: "retirement_preflight".to_owned(),
            detail: None,
        };
        if let Err(error) = self.require_cleanup_ownership(&candidate.artifact).await {
            candidate.reason = error.code.as_str().to_owned();
            return candidate;
        }
        if candidate.artifact.kind == ArtifactKind::Worktree {
            self.classify_worktree(
                &mut candidate,
                false,
                true,
                false,
                Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT,
            )
            .await;
            return candidate;
        }
        let gate = self
            .inner
            .store
            .lock()
            .await
            .retirement_plan_gate(&candidate.artifact);
        match gate {
            Ok(None) => match self
                .cleanup_preflight(&candidate.artifact, CLEANUP_PLAN_MAX_PREFLIGHT)
                .await
            {
                Ok((bytes, absent)) => {
                    candidate.verdict = "safe".to_owned();
                    candidate.reason = if absent {
                        "already_absent"
                    } else {
                        "retirement_owned_artifact"
                    }
                    .to_owned();
                    candidate.bytes = Some(bytes);
                }
                Err(error) => candidate.reason = error.code.as_str().to_owned(),
            },
            Ok(Some(reason)) => candidate.reason = reason.as_str().to_owned(),
            Err(error) => candidate.reason = error.code.as_str().to_owned(),
        }
        candidate
    }

    /// Retire one assignment Agent's build and temp directories and managed
    /// worktrees after its stop is applied, when the assignment opts in with
    /// `cleanup_on_retire`. This runs inline in the existing stop worker, not
    /// in a second executor: same authority check, same quiescence gate,
    /// same guarded deletion and the same retained receipts as an explicit
    /// `cleanup.plan` + `cleanup.apply` pair. Best effort: a gated-off or
    /// refused item simply stays registered.
    pub(super) async fn retire_assignment_cleanup(&self, agent_id: &str, generation: i64) {
        let key = match self
            .inner
            .store
            .lock()
            .await
            .assignment_key_for_agent(agent_id, generation)
        {
            Ok(key) => key,
            Err(_) => return,
        };
        let Some(key) = key else { return };
        let enabled = crate::config::load_automation_config(&self.inner.data_root)
            .map(|config| {
                config
                    .assignments
                    .get(&key)
                    .is_some_and(|assignment| assignment.cleanup_on_retire)
            })
            .unwrap_or(false);
        if !enabled {
            return;
        }
        let agent = match self.inner.store.lock().await.get_agent(agent_id) {
            Ok(Some(agent)) if agent.generation == generation => agent,
            _ => return,
        };
        if self.record_agent_artifacts(&agent).await.is_err() {
            // Backfill is best effort; registered artifacts still clean up.
        }
        let (inventory, retirement_truncated) = match self
            .inner
            .store
            .lock()
            .await
            .cleanup_retirement_inventory(&agent)
        {
            Ok((artifacts, truncated)) => (artifacts, truncated),
            Err(_) => return,
        };
        let mut plan = CleanupPlan {
            plan_id: ulid::Ulid::generate().to_string(),
            created_at: now_ms(),
            items: Vec::new(),
            worktree_caches: Vec::new(),
            held_worktrees: Vec::new(),
            inventory_issues: Vec::new(),
            truncated: false,
            continuation: None,
        };
        plan.truncated |= retirement_truncated;
        for artifact in inventory {
            if plan.items.len() >= MAX_CLEANUP_ITEMS {
                plan.truncated = true;
                break;
            }
            plan.items
                .push(self.classify_retirement_artifact(artifact).await);
        }
        if !plan.items.iter().any(|item| item.verdict == "safe") {
            return;
        }
        if self
            .inner
            .store
            .lock()
            .await
            .retain_cleanup_plan("owner", &plan, now_ms())
            .is_err()
        {
            return;
        }
        let apply = CleanupApplyRequest {
            id: ulid::Ulid::generate().to_string(),
            plan_id: plan.plan_id.clone(),
            delete_remote: false,
            artifacts: None,
        };
        let (_, mut response, attempt) = match self.inner.store.lock().await.begin_cleanup_apply(
            "owner",
            &apply,
            now_ms(),
            false,
        ) {
            Ok(applied) => applied,
            Err(_) => return,
        };
        let Some(_attempt) = attempt else {
            return;
        };
        for (index, item) in plan.items.iter().enumerate() {
            if item.verdict != "safe" || response.items[index].outcome != "unknown" {
                continue;
            }
            let outcome = match self.cleanup_remove("owner", item, &apply, false).await {
                Ok(removal) => removal.outcome(&item.artifact.id),
                Err(error) => CleanupItemOutcome {
                    artifact_id: item.artifact.id.clone(),
                    detail: None,
                    outcome: if error.code == ErrorCode::Unknown {
                        "unknown"
                    } else {
                        "skipped"
                    }
                    .to_owned(),
                    reason: Some(error.code.as_str().to_owned()),
                    bytes_reclaimed: 0,
                },
            };
            response.bytes_reclaimed += outcome.bytes_reclaimed;
            response.items[index] = outcome.clone();
            let _ = self.inner.store.lock().await.settle_cleanup_item(
                "owner",
                &apply,
                &response,
                &item.artifact,
                &outcome,
            );
        }
    }
}

fn cleanup_operation_failed(code: &str) -> bool {
    matches!(
        code,
        "internal" | "platform_io" | "store_io" | "source_integrity"
    )
}

fn require_same_cleanup_path(owned: Option<CleanupPath>, checked: &Path) -> Result<CleanupPath> {
    owned.filter(|path| path.path() == checked).ok_or_else(|| {
        Error::new(
            ErrorCode::IdentityChanged,
            "cleanup path changed after custody verification",
        )
    })
}

fn cleanup_plan_refusal(candidate: &mut CleanupCandidate, bulk: bool, error: Error) {
    if bulk && cleanup_operation_failed(error.code.as_str()) {
        candidate.verdict = "failed".to_owned();
    }
    candidate.reason = error.code.as_str().to_owned();
}

/// Whether the `daemon.json` beside a present `daemon.lock` names a process
/// that is still alive. Unknown or unreadable metadata keeps: only a
/// provably dead owner releases the directory.
fn daemon_lock_owner_alive(dir: &Path) -> bool {
    let info = match std::fs::read(dir.join("daemon.json")) {
        Ok(bytes) => bytes,
        Err(_) => return true,
    };
    let pid: Option<u32> = serde_json::from_slice::<serde_json::Value>(&info)
        .ok()
        .and_then(|value| {
            value
                .get("pid")
                .and_then(serde_json::Value::as_u64)
                .and_then(|pid| u32::try_from(pid).ok())
        });
    match pid {
        Some(pid) if pid != 0 => daemon_pid_alive(pid),
        _ => true,
    }
}

fn daemon_pid_alive(pid: u32) -> bool {
    crate::platform::lock_owner_process_alive(pid)
}
