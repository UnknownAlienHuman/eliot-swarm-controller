//! Logical disk usage measured in resumable, paced filesystem walks.

use super::Router;
use crate::common::now_ms;
use crate::platform::{is_reparse_point, script_file::Directory};
use eliot_core::api::{AutomaticCleanupView, DiskUsageDirectory, DiskUsageView, OwnerWait};
use eliot_core::{Error, ErrorCode, Result as EliotResult, SecretPolicy};
use eliot_plugin::{FileIdentity, sync::LockExt};
use futures_util::FutureExt;
use std::{
    collections::HashMap,
    fs::{self, ReadDir},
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
const MAX_SCAN_DEPTH: usize = 128;
const CLEANUP_PREVIEW_ENTRIES: usize = 500_000;

static CACHE: OnceLock<Mutex<HashMap<PathBuf, Arc<CacheEntry>>>> = OnceLock::new();
static LAST_DISK_WARNING_MS: AtomicI64 = AtomicI64::new(0);
const DISK_WARNING_INTERVAL_MS: i64 = 60 * 60 * 1_000;

struct ReserveSample {
    volume: u64,
    available: u64,
    total: u64,
    location: &'static str,
}

fn accepted_disk_reserve(store: &eliot_store::Store) -> EliotResult<u64> {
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
        let samples = self.disk_reserve_samples(workspace).await?;
        let policy = self.secret_policy_snapshot();
        #[cfg(windows)]
        let samples = {
            let reserve = accepted_disk_reserve(&*self.inner.store.lock().await)?;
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
        let mut store = self.inner.store.lock().await;
        let reserve = accepted_disk_reserve(&store)?;
        let mut blocker = None;
        for sample in samples {
            warn_low_disk_space(&policy, &sample);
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
            if let Err(error) = store.sync_disk_reserve_wait(sample.volume, wait.as_ref(), now_ms())
            {
                crate::logging::record(
                    &policy,
                    "daemon.disk_reserve_wait_failed",
                    &[],
                    Some(&error),
                );
            }
        }
        Ok(blocker)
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

pub(super) fn disk_directory_bytes(
    path: &Path,
    expected_identity: &str,
    deadline: Instant,
) -> Result<u64, &'static str> {
    DirectoryWalk::new(path.to_path_buf())
        .advance(
            Some(expected_identity),
            Some(deadline),
            CLEANUP_PREVIEW_ENTRIES,
        )?
        .ok_or("busy")
}

pub(super) fn advisory_directory_bytes(path: &Path, identity: &str) -> Result<u64, &'static str> {
    DirectoryWalk::new(path.to_path_buf())
        .advance(Some(identity), None, CLEANUP_PREVIEW_ENTRIES)?
        .ok_or("busy")
}

struct DirectoryWalk {
    path: PathBuf,
    cursors: Vec<ReadDir>,
    paused_identities: Vec<FileIdentity>,
    bytes: u64,
    #[cfg(unix)]
    root_device: Option<u64>,
    #[cfg(unix)]
    regular_files: HashMap<(u64, u64), (u64, u64, u64)>,
}

impl DirectoryWalk {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            cursors: Vec::new(),
            paused_identities: Vec::new(),
            bytes: 0,
            #[cfg(unix)]
            root_device: None,
            #[cfg(unix)]
            regular_files: HashMap::new(),
        }
    }

    fn advance(
        &mut self,
        expected_identity: Option<&str>,
        deadline: Option<Instant>,
        mut remaining: usize,
    ) -> Result<Option<u64>, &'static str> {
        if self.cursors.is_empty() {
            match fs::symlink_metadata(&self.path) {
                Ok(meta) if meta.file_type().is_symlink() || is_reparse_point(&meta) => {
                    return Err("unsafe_path");
                }
                Ok(meta) if !meta.is_dir() => return Err("not_directory"),
                Ok(meta) => {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::MetadataExt;
                        self.root_device = Some(meta.dev());
                    }
                    #[cfg(not(unix))]
                    let _ = meta;
                }
                Err(error)
                    if error.kind() == ErrorKind::NotFound && expected_identity.is_none() =>
                {
                    return Ok(Some(0));
                }
                Err(_) => return Err("unavailable"),
            }
        }
        let mut directory = if deadline.is_none() {
            Directory::open_for_measurement(&self.path)
        } else {
            Directory::open(&self.path)
        }
        .map_err(|_| "unavailable")?;
        if self.cursors.is_empty() {
            if let Some(expected) = expected_identity
                && directory.identity().map_err(|_| "unavailable")? != expected
            {
                return Err("identity_changed");
            }
            self.cursors
                .push(directory.entries().map_err(|_| "unavailable")?);
        } else if directory
            .directory_identities(self.cursors.len())
            .map_err(|_| "unavailable")?
            != self.paused_identities
        {
            return Err("unavailable");
        }

        while let Some(entries) = self.cursors.last_mut() {
            if remaining == 0 || deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                if expected_identity.is_none() {
                    // Hold iterator cursors between slices and release the ancestor pins.
                    // Resume only if the opened directory chain still has the same identities.
                    self.path.clone_from(&directory.path);
                    self.paused_identities = directory
                        .directory_identities(self.cursors.len())
                        .map_err(|_| "unavailable")?;
                }
                return Ok(None);
            }
            let Some(entry) = entries.next().transpose().map_err(|_| "unavailable")? else {
                self.cursors.pop();
                if !self.cursors.is_empty() {
                    directory.pop_entry_directory();
                }
                continue;
            };
            remaining -= 1;
            let metadata = directory
                .entry_metadata(&entry)
                .map_err(|_| "unavailable")?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if Some(metadata.dev()) != self.root_device {
                    continue;
                }
            }
            if metadata.is_dir()
                && !metadata.file_type().is_symlink()
                && !is_reparse_point(&metadata)
            {
                if expected_identity.is_none() && self.cursors.len() >= MAX_SCAN_DEPTH {
                    return Err("depth_limit");
                }
                #[cfg(windows)]
                let opened = if deadline.is_none() {
                    directory.push_entry_directory_shared(&entry)
                } else {
                    directory.push_entry_directory(&entry)
                };
                #[cfg(not(windows))]
                let opened = directory.push_entry_directory(&entry);
                opened.map_err(|_| "unavailable")?;
                self.cursors
                    .push(directory.entries().map_err(|_| "unavailable")?);
            } else {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if metadata.is_file() {
                        let key = (metadata.dev(), metadata.ino());
                        let record = self.regular_files.entry(key).or_insert((
                            0,
                            metadata.nlink(),
                            metadata.len(),
                        ));
                        record.0 = record.0.checked_add(1).ok_or("overflow")?;
                    } else {
                        self.bytes = self.bytes.checked_add(metadata.len()).ok_or("overflow")?;
                    }
                }
                #[cfg(not(unix))]
                {
                    self.bytes = self.bytes.checked_add(metadata.len()).ok_or("overflow")?;
                }
            }
        }
        if expected_identity.is_some()
            && deadline.is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Ok(None);
        }
        #[cfg(unix)]
        let bytes =
            self.regular_files
                .values()
                .try_fold(self.bytes, |sum, (seen, links, len)| {
                    if seen == links {
                        sum.checked_add(*len).ok_or("overflow")
                    } else {
                        Ok(sum)
                    }
                })?;
        #[cfg(not(unix))]
        let bytes = self.bytes;
        Ok(Some(bytes))
    }
}
