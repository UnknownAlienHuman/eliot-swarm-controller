//! Logical disk usage measured in resumable, paced filesystem walks.

use super::{LaunchGroup, Router};
use crate::common::now_ms;
use crate::platform::script_file::measurement::DirectoryWalk;
use eliot_core::api::{AutomaticCleanupView, DiskUsageDirectory, DiskUsageView, OwnerWait};
use eliot_core::{Error, ErrorCode, Result as EliotResult, SecretPolicy};
use eliot_plugin::sync::LockExt;
use futures_util::FutureExt;
use std::{
    collections::HashMap,
    fs,
    io::ErrorKind,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicI64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::watch;

const REFRESH_TTL: Duration = Duration::from_secs(5 * 60);
const REFRESH_REST_MULTIPLIER: u32 = 64;
const FIRST_SNAPSHOT_WAIT: Duration = Duration::from_millis(500);
const SLICE_TIME: Duration = Duration::from_millis(100);
const SLICE_ENTRIES: usize = 25_000;
const SLICE_REST: Duration = Duration::from_millis(200);
const SLICE_REST_MULTIPLIER: u32 = 16;

static CACHE: OnceLock<Mutex<HashMap<PathBuf, Arc<CacheEntry>>>> = OnceLock::new();
static LAST_DISK_WARNING_MS: AtomicI64 = AtomicI64::new(0);
const DISK_WARNING_INTERVAL_MS: i64 = 60 * 60 * 1_000;

pub(super) struct ReserveSample {
    volume: u64,
    directory: PathBuf,
    available: u64,
    total: u64,
    location: &'static str,
}

/// Worker-local wake hints only. Startup and missed events revisit durable intents.
#[derive(Default)]
pub(super) struct LaunchDiskWaits {
    by_volume: HashMap<u64, std::collections::VecDeque<(LaunchGroup, ReserveSample)>>,
}

impl LaunchDiskWaits {
    pub(super) fn track(&mut self, group: LaunchGroup, sample: ReserveSample) {
        self.by_volume
            .entry(sample.volume)
            .or_default()
            .push_back((group, sample));
    }

    pub(super) fn take_all(&mut self) -> HashMap<LaunchGroup, ReserveSample> {
        self.by_volume
            .drain()
            .flat_map(|(_, waits)| waits)
            .collect()
    }
}

fn accepted_disk_reserve(store: &impl crate::rpc_latency::StoreChecks) -> EliotResult<u64> {
    Ok(store
        .workflow_definition()?
        .definition
        .map(|workflow| workflow.limits)
        .unwrap_or_default()
        .disk_reserve_mb
        .saturating_mul(1024 * 1024))
}

fn sample_reserve(location: &'static str, path: &Path) -> EliotResult<ReserveSample> {
    // A managed worktree may be planned before its leaf exists. Check the
    // filesystem that will receive it using its closest existing directory.
    for directory in path.ancestors() {
        let metadata = match fs::metadata(directory) {
            Ok(metadata) if metadata.is_dir() => metadata,
            Ok(_) => break,
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(Error::new(
                    ErrorCode::PlatformIo,
                    format!("Inspect the {location} volume for disk reserve: {error}"),
                ));
            }
        };
        #[cfg(unix)]
        let volume = std::os::unix::fs::MetadataExt::dev(&metadata);
        #[cfg(windows)]
        let volume = crate::platform::windows::disk_volume_serial(directory).map_err(|error| {
            Error::new(
                ErrorCode::PlatformIo,
                format!("Inspect the {location} volume identity for disk reserve: {error}"),
            )
        })?;
        #[cfg(not(any(unix, windows)))]
        let volume = 0;
        let _ = metadata;
        let (available, total) = crate::platform::disk_space(directory)?;
        return Ok(ReserveSample {
            volume,
            directory: directory.to_owned(),
            available,
            total,
            location,
        });
    }
    Err(Error::new(
        ErrorCode::PlatformIo,
        format!("The {location} volume has no accessible directory"),
    ))
}

fn warn_low_disk_space(policy: &SecretPolicy, sample: &ReserveSample) {
    if sample.total == 0 || u128::from(sample.available) * 100 >= u128::from(sample.total) * 5 {
        return;
    }
    let now = now_ms();
    let previous = LAST_DISK_WARNING_MS.load(Ordering::Relaxed);
    if now.saturating_sub(previous) < DISK_WARNING_INTERVAL_MS
        || LAST_DISK_WARNING_MS
            .compare_exchange(previous, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
    {
        return;
    }
    crate::logging::record(
        policy,
        "daemon.disk_space_below_five_percent",
        &[
            ("location", sample.location),
            ("available_bytes", &sample.available.to_string()),
            ("total_bytes", &sample.total.to_string()),
        ],
        None,
    );
}

struct CacheEntry {
    state: Mutex<CacheState>,
    changed: watch::Sender<u64>,
}

#[derive(Default)]
struct CacheState {
    snapshot: Option<Snapshot>,
    refreshing: bool,
}

#[derive(Clone)]
struct Snapshot {
    started_at: Instant,
    completed_at: Instant,
    refresh_delay: Duration,
    artifacts: DiskUsageDirectory,
    worktrees: DiskUsageDirectory,
    plugins: DiskUsageDirectory,
}

impl Snapshot {
    async fn scan(root: &Path, started_at: Instant) -> Self {
        let (artifacts, artifact_time) = scan_bucket(root.join("artifacts")).await;
        let (worktrees, worktree_time) = scan_bucket(root.join("worktrees")).await;
        let (plugins, plugin_time) = scan_bucket(root.join("plugins")).await;
        let active_time = artifact_time + worktree_time + plugin_time;
        Self {
            started_at,
            completed_at: Instant::now(),
            refresh_delay: REFRESH_TTL.max(active_time.saturating_mul(REFRESH_REST_MULTIPLIER)),
            artifacts,
            worktrees,
            plugins,
        }
    }

    fn failed(started_at: Instant) -> Self {
        let completed_at = Instant::now();
        Self {
            started_at,
            completed_at,
            refresh_delay: REFRESH_TTL
                .max((completed_at - started_at).saturating_mul(REFRESH_REST_MULTIPLIER)),
            artifacts: failed("unavailable"),
            worktrees: failed("unavailable"),
            plugins: failed("unavailable"),
        }
    }
}

impl Router {
    pub(super) async fn ready_launch_disks(
        &self,
        waits: &mut LaunchDiskWaits,
    ) -> EliotResult<HashMap<LaunchGroup, ReserveSample>> {
        if waits.by_volume.is_empty() {
            return Ok(HashMap::new());
        }
        let reserve = self.inner.store.read(accepted_disk_reserve)?;
        let volumes: Vec<_> = waits
            .by_volume
            .values_mut()
            .filter_map(|group| {
                // A lost workspace must not keep its volume's other paths from being sampled.
                group.rotate_left(1);
                let (_, sample) = group.front()?;
                Some((sample.volume, sample.location, sample.directory.clone()))
            })
            .collect();
        // Probe once per volume without running admission, cleanup or owner notifications.
        let policy = self.secret_policy_snapshot();
        let ready = tokio::task::spawn_blocking(move || {
            let mut ready = Vec::new();
            for (volume, location, directory) in volumes {
                match sample_reserve(location, &directory) {
                    Ok(sample) if sample.volume != volume || sample.available >= reserve => {
                        ready.push(volume);
                    }
                    Ok(_) => {}
                    Err(error) => crate::logging::record(
                        &policy,
                        "daemon.launch_disk_probe_failed",
                        &[],
                        Some(&error),
                    ),
                }
            }
            ready
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unavailable, "Launch disk probe did not finish"))?;
        Ok(ready
            .into_iter()
            .filter_map(|volume| waits.by_volume.remove(&volume))
            .flatten()
            .collect())
    }

    async fn disk_reserve_samples(
        &self,
        workspace: Option<&Path>,
    ) -> EliotResult<Vec<ReserveSample>> {
        let data_root = self.inner.data_root.clone();
        let workspace = workspace.map(Path::to_path_buf);
        let (mut store_sample, mut workspace_sample) = tokio::task::spawn_blocking(move || {
            let store = sample_reserve("Store", &data_root)?;
            let workspace = workspace
                .as_deref()
                .map(|path| sample_reserve("workspace", path))
                .transpose()?;
            Ok::<_, Error>((store, workspace))
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Unavailable, "Disk reserve probe did not finish"))??;

        if let Some(sample) = &workspace_sample
            && sample.volume == store_sample.volume
        {
            store_sample.available = store_sample.available.min(sample.available);
            workspace_sample = None;
        }
        Ok(std::iter::once(store_sample)
            .chain(workspace_sample)
            .collect())
    }

    /// Gate a new effect before it can spend workspace or Store capacity.
    pub(super) async fn disk_reserve_blocker(
        &self,
        workspace: Option<&Path>,
    ) -> EliotResult<Option<String>> {
        Ok(self.disk_reserve_status(workspace).await?.1)
    }

    /// Sample outside the writer. Admission rechecks the workflow in its transaction.
    pub(super) async fn launch_disk_available(
        &self,
        request: &eliot_core::SubmitCommand,
    ) -> EliotResult<u64> {
        self.check_launch_disk(request, &mut None).await
    }

    pub(super) async fn check_launch_disk(
        &self,
        request: &eliot_core::SubmitCommand,
        limiting: &mut Option<ReserveSample>,
    ) -> EliotResult<u64> {
        let workspace = request.args["workspace"].as_str().map(Path::new);
        let (sample, blocker) = self.disk_reserve_status(workspace).await?;
        let available = sample.available;
        // Keep the limiting volume even if only the transaction sees a higher reserve.
        *limiting = Some(sample);
        match blocker {
            Some(detail) => Err(Error::new(ErrorCode::InsufficientDiskSpace, detail)),
            None => Ok(available),
        }
    }

    async fn disk_reserve_status(
        &self,
        workspace: Option<&Path>,
    ) -> EliotResult<(ReserveSample, Option<String>)> {
        let samples = self.disk_reserve_samples(workspace).await?;
        let policy = self.secret_policy_snapshot();
        #[cfg(windows)]
        let samples = {
            let reserve = self.inner.store.read(accepted_disk_reserve)?;
            let mut attempted = false;
            for sample in samples.iter().filter(|sample| sample.available < reserve) {
                attempted = true;
                if let Err(error) = self
                    .reclaim_caches_for_disk_reserve(sample.volume, reserve)
                    .await
                {
                    crate::logging::record(
                        &policy,
                        "daemon.disk_reserve_reclaim_failed",
                        &[],
                        Some(&error),
                    );
                }
            }
            if attempted {
                self.disk_reserve_samples(workspace).await?
            } else {
                samples
            }
        };
        let mut store = self.inner.store.admission().await;
        let reserve = accepted_disk_reserve(&store)?;
        let mut blocker = None;
        for sample in &samples {
            warn_low_disk_space(&policy, sample);
            let wait = (sample.available < reserve).then(|| OwnerWait {
                reason: format!(
                    "The configured disk reserve requires {reserve} free bytes on volume {:x}",
                    sample.volume
                ),
                next_step: "Swarm will recheck disk space before starting queued work.".into(),
                next_at_ms: None,
                owner_action: Some(format!(
                    "Free space on the {} volume or revise the accepted workflow disk reserve.",
                    sample.location
                )),
            });
            if let Some(wait) = &wait {
                blocker.get_or_insert_with(|| {
                    format!("{} used by the {}.", wait.reason, sample.location)
                });
            }
            if let Err(error) = store.set_supervisor_wait(
                &format!("disk-reserve:{}", sample.volume),
                wait.as_ref(),
                now_ms(),
            ) {
                crate::logging::record(
                    &policy,
                    "daemon.disk_reserve_wait_failed",
                    &[],
                    Some(&error),
                );
            }
        }
        let limiting = samples
            .into_iter()
            .min_by_key(|sample| sample.available)
            .ok_or_else(|| Error::new(ErrorCode::PlatformIo, "Missing Store disk sample"))?;
        Ok((limiting, blocker))
    }

    pub(super) async fn disk_usage_view(
        &self,
        cleanup: &AutomaticCleanupView,
        owner_decision_count: usize,
    ) -> DiskUsageView {
        let root = self.inner.data_root.clone();
        let entry = cache_entry(&root);
        let mut changed = entry.changed.subscribe();
        let (snapshot, refreshing) = {
            let mut state = entry.state.lock_recover();
            if !state.refreshing
                && state.snapshot.as_ref().is_none_or(|snapshot| {
                    snapshot.completed_at.elapsed() >= snapshot.refresh_delay
                })
            {
                state.refreshing = true;
                let entry = entry.clone();
                drop(tokio::spawn(async move {
                    let started_at = Instant::now();
                    let snapshot = AssertUnwindSafe(Snapshot::scan(&root, started_at))
                        .catch_unwind()
                        .await
                        .unwrap_or_else(|_| Snapshot::failed(started_at));
                    let mut state = entry.state.lock_recover();
                    state.snapshot = Some(snapshot);
                    state.refreshing = false;
                    drop(state);
                    entry
                        .changed
                        .send_modify(|version| *version = version.wrapping_add(1));
                }));
            }
            (state.snapshot.clone(), state.refreshing)
        };
        let (snapshot, refreshing) = if snapshot.is_none() && refreshing {
            let _ = tokio::time::timeout(FIRST_SNAPSHOT_WAIT, changed.changed()).await;
            let state = entry.state.lock_recover();
            (state.snapshot.clone(), state.refreshing)
        } else {
            (snapshot, refreshing)
        };
        let now = Instant::now();
        let age_ms = |at: Instant| u64::try_from((now - at).as_millis()).unwrap_or(u64::MAX);
        let (artifacts, worktrees, plugins, snapshot_age_ms, snapshot_end_age_ms) = match snapshot {
            Some(snapshot) => (
                snapshot.artifacts,
                snapshot.worktrees,
                snapshot.plugins,
                Some(age_ms(snapshot.started_at)),
                Some(age_ms(snapshot.completed_at)),
            ),
            None => (failed("busy"), failed("busy"), failed("busy"), None, None),
        };
        let (owner_decision_worktrees, owner_decision_error_code) = match &cleanup.last_sweep {
            Some(sweep) if sweep.error_code.is_none() => (Some(owner_decision_count), None),
            Some(sweep) => (
                None,
                Some(
                    sweep
                        .error_code
                        .as_deref()
                        .filter(|code| !code.trim().is_empty() && code.len() <= 64)
                        .unwrap_or("unavailable")
                        .to_owned(),
                ),
            ),
            None => (None, Some("busy".to_owned())),
        };
        DiskUsageView {
            artifacts,
            worktrees,
            plugins,
            snapshot_age_ms,
            snapshot_end_age_ms,
            refreshing,
            owner_decision_worktrees,
            owner_decision_error_code,
        }
    }
}

fn cache_entry(root: &Path) -> Arc<CacheEntry> {
    CACHE
        .get_or_init(Mutex::default)
        .lock_recover()
        .entry(root.to_path_buf())
        .or_insert_with(|| {
            Arc::new(CacheEntry {
                state: Mutex::default(),
                changed: watch::channel(0).0,
            })
        })
        .clone()
}

fn failed(code: &str) -> DiskUsageDirectory {
    DiskUsageDirectory {
        bytes: None,
        error_code: Some(code.to_owned()),
    }
}

async fn scan_bucket(path: PathBuf) -> (DiskUsageDirectory, Duration) {
    let mut walk = DirectoryWalk::new(path);
    let mut active_time = Duration::ZERO;
    loop {
        let step = tokio::task::spawn_blocking(move || {
            let started = Instant::now();
            let result = walk.advance(None, Some(started + SLICE_TIME), SLICE_ENTRIES);
            (walk, result, started.elapsed())
        })
        .await;
        let Ok((next, result, elapsed)) = step else {
            return (failed("unavailable"), active_time + SLICE_TIME);
        };
        active_time += elapsed;
        match result {
            Ok(Some(bytes)) => {
                return (
                    DiskUsageDirectory {
                        bytes: Some(bytes),
                        error_code: None,
                    },
                    active_time,
                );
            }
            Err(code) => return (failed(code), active_time),
            Ok(None) => walk = next,
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "The daemon paces filesystem inventory between completed scan steps."
        )]
        tokio::time::sleep(SLICE_REST.max(elapsed.saturating_mul(SLICE_REST_MULTIPLIER))).await;
    }
}
