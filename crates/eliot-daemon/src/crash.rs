//! Panic capture for the daemon and every plugin binary.
//!
//! The same swarm binary serves the daemon (`swarm daemon --foreground`)
//! and every plugin (`swarm plugin <harness>`), so one hook with a
//! mode-aware code covers both: `daemon.panicked` in the daemon,
//! `plugin.panicked` in plugin mode. The hook records the thread,
//! `file:line`, a payload-omitted notice and a bounded payload-free
//! backtrace. The daemon writes the marker file under its crash directory
//! and echoes one `eliot_crash` JSON line to stderr (a WMI-started daemon has
//! no console, so the file is the durable path). A plugin writes no file: it
//! reports on its owned stderr pipe as `eliot_crash <nonce> <pid> <json>`,
//! with the per-spawn nonce the daemon wrote as the first stdin line, and the
//! observing daemon records only reports bound to that spawn. The daemon's
//! crash directory is set explicitly by its entry point; no environment
//! variable selects it. The hook never touches the
//! Store, never allocates unboundedly, and never panics itself: logging
//! and settlement of the marker happen after restart (daemon) or in the
//! observing daemon (plugin), never inside the hook. Arbitrary panic
//! payloads are never classified as safe, even when no policy is available.
//!
//! Daemon startup commits an Owner Envelope for each valid daemon marker
//! before consuming it. Status and diagnosis can display the latest one from
//! that startup. Plugin error settlement reads only the exact owned plugin's
//! stderr pipe. Restart exhaustion has its own manager evidence and identity.

use eliot_core::ErrorCode;
use eliot_core::{
    SecretPolicy,
    api::{CrashMarker, truncate_bytes},
};
use eliot_plugin::sync::LockExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, TryLockError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static INSTALLED: AtomicBool = AtomicBool::new(false);
/// Per-spawn nonce a plugin received as its first stdin line from its daemon.
static PLUGIN_CRASH_NONCE: OnceLock<String> = OnceLock::new();
/// Stderr line tag of a crash report.
pub const PLUGIN_CRASH_LINE: &str = "eliot_crash";
const MAX_MARKERS_PER_CODE: usize = 64;
const MAX_MARKER_BYTES: usize = 64 * 1024;
const MAX_RESTART_FAILURE_BYTES: usize = 512;
const RESTART_FAILURE_PREFIX: &str = "daemon.restart-exhausted-";
const DAEMON_MARKER_LOCK_WAIT: Duration = Duration::from_millis(50);
static DAEMON_MARKER_WRITER: Mutex<()> = Mutex::new(());
static PLUGIN_MARKER_WRITER: Mutex<()> = Mutex::new(());
static MARKER_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// In-process crash directory, set once at startup by the owning binary.
/// The panic hook reads only this explicit directory; no environment
/// variable selects it.
static CRASH_DIR: OnceLock<PathBuf> = OnceLock::new();

#[cfg(debug_assertions)]
pub(crate) const DAEMON_PANIC_TEST_METHOD: &str = "daemon.panic_test";

/// Run the installed hook to completion before aborting this daemon.
#[cfg(debug_assertions)]
pub(crate) fn panic_and_abort() -> ! {
    let _ = std::panic::catch_unwind(|| panic!("debug daemon panic-test trigger"));
    std::process::abort()
}

/// Remember the private marker directory for this process. First call wins;
/// later calls are ignored so a re-executed entry point cannot redirect
/// crash markers mid-run.
pub fn set_crash_dir(dir: &Path) {
    let _ = CRASH_DIR.set(dir.to_owned());
}

/// Read the per-spawn crash nonce: the first stdin line the owning daemon
/// writes before any RPC. It reads through the process-wide buffered stdin
/// that the plugin peer also reads, so later bytes stay available to it.
pub fn read_plugin_crash_nonce() {
    use std::io::{BufRead, Read};
    let mut line = String::new();
    if std::io::stdin()
        .lock()
        .take(130)
        .read_line(&mut line)
        .is_ok()
    {
        set_plugin_crash_nonce(line.trim_end_matches(['\r', '\n']));
    }
}

/// Remember the per-spawn crash nonce. Only a bounded alphanumeric value is
/// accepted; first call wins.
fn set_plugin_crash_nonce(nonce: &str) {
    if !nonce.is_empty()
        && nonce.len() <= 64
        && nonce.bytes().all(|byte| byte.is_ascii_alphanumeric())
    {
        let _ = PLUGIN_CRASH_NONCE.set(nonce.to_owned());
    }
}

/// Marker directory under the data root. Private to the data directory,
/// like the daemon log.
pub fn crash_dir(data_root: &Path) -> PathBuf {
    data_root.join("crashes")
}

pub struct DaemonRestartLimit {
    pub burst: u32,
    pub interval: Duration,
}

pub const DAEMON_RESTART_LIMIT: DaemonRestartLimit = DaemonRestartLimit {
    burst: 4,
    interval: Duration::from_secs(4 * 60),
};

impl DaemonRestartLimit {
    pub fn retry_delay(&self) -> Duration {
        self.interval / self.burst
    }
}

/// An external supervisor's start window. It counts attempts to start the
/// daemon, including a launch that fails before a process exists.
#[derive(Default)]
pub struct DaemonRestartBudget {
    window: Option<(Instant, u32)>,
}

impl DaemonRestartBudget {
    pub fn record_start(&mut self) {
        if let Some((first, starts)) = &mut self.window
            && first.elapsed() < DAEMON_RESTART_LIMIT.interval
        {
            *starts = starts.saturating_add(1);
        } else {
            self.window = Some((Instant::now(), 1));
        }
    }

    pub fn exhausted(&self) -> bool {
        self.window.is_some_and(|(first, starts)| {
            first.elapsed() < DAEMON_RESTART_LIMIT.interval && starts >= DAEMON_RESTART_LIMIT.burst
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartManager {
    Systemd,
    WindowsTaskScheduler,
    ContainerSupervisor,
}

impl RestartManager {
    pub fn reason(self) -> &'static str {
        match self {
            Self::Systemd => {
                "The user systemd manager rejected the Swarm daemon start (start-limit-hit)."
            }
            Self::WindowsTaskScheduler => {
                "The Windows scheduled action exhausted its Swarm daemon starts."
            }
            Self::ContainerSupervisor => {
                "The container supervisor exhausted its Swarm daemon starts."
            }
        }
    }

    pub fn recovery_action(self) -> &'static str {
        match self {
            Self::Systemd => {
                "Review the Swarm user unit in the journal, correct the failure, then reset its failed state and start it."
            }
            Self::WindowsTaskScheduler => {
                "Review the daemon log and the Swarm task in Task Scheduler, correct the failure, then run the task again."
            }
            Self::ContainerSupervisor => {
                "Review the container logs, correct the failure, then start the container."
            }
        }
    }
}

/// Evidence from an external manager. Only a stable identity, time and a
/// fixed reason enter the crash record. Native logs and paths stay local.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RestartFailure {
    pub id: String,
    pub manager: RestartManager,
    pub occurred_at: i64,
}

fn restart_failure_name(id: ulid::Ulid) -> String {
    format!("{RESTART_FAILURE_PREFIX}{id}.json")
}

pub fn record_restart_failure(
    data_root: &Path,
    id: ulid::Ulid,
    manager: RestartManager,
) -> eliot_core::Result<()> {
    eliot_client::data_dir::validate_private_root(data_root)?;
    let dir = crash_dir(data_root);
    crate::platform::data_dir::ensure_private_root(&dir)?;
    let name = restart_failure_name(id);
    if dir
        .join(&name)
        .try_exists()
        .map_err(|_| restart_evidence_error())?
    {
        return Ok(());
    }
    if restart_failure_ids(data_root)?.len() == MAX_MARKERS_PER_CODE {
        return Err(eliot_core::Error::new(
            ErrorCode::SourceIntegrity,
            "Unimported daemon restart evidence has reached its file limit",
        ));
    }
    let marker = RestartFailure {
        id: id.to_string(),
        manager,
        occurred_at: now_ms(),
    };
    let bytes = serde_json::to_vec(&marker).map_err(|_| restart_evidence_error())?;
    crate::platform::data_dir::replace_private_file(&dir, &name, &bytes)
}

fn restart_evidence_error() -> eliot_core::Error {
    eliot_core::Error::new(
        ErrorCode::SourceIntegrity,
        "Daemon restart evidence is unavailable",
    )
}

fn restart_failure_ids(data_root: &Path) -> eliot_core::Result<Vec<ulid::Ulid>> {
    let dir = crash_dir(data_root);
    match std::fs::symlink_metadata(&dir) {
        Ok(_) => eliot_client::data_dir::validate_private_root(&dir)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err(restart_evidence_error()),
    }
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(|_| restart_evidence_error())? {
        let entry = entry.map_err(|_| restart_evidence_error())?;
        let name = entry.file_name();
        if let Some(id) = name.to_str().and_then(|name| {
            let id = name
                .strip_prefix(RESTART_FAILURE_PREFIX)?
                .strip_suffix(".json")?;
            ulid::Ulid::from_string(id)
                .ok()
                .filter(|parsed| parsed.to_string() == id)
        }) {
            ids.push(id);
            if ids.len() == MAX_MARKERS_PER_CODE {
                break;
            }
        }
    }
    Ok(ids)
}

pub fn restart_failures(data_root: &Path) -> eliot_core::Result<Vec<RestartFailure>> {
    let dir = crash_dir(data_root);
    let mut records = Vec::new();
    for id in restart_failure_ids(data_root)? {
        let path = dir.join(restart_failure_name(id));
        let record =
            crate::platform::data_dir::read_private_bytes(&path, MAX_RESTART_FAILURE_BYTES)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<RestartFailure>(&bytes).ok())
                .filter(|record| record.id == id.to_string() && record.occurred_at > 0);
        if let Some(record) = record {
            records.push(record);
        }
    }
    records.sort_by_key(|record| record.occurred_at);
    Ok(records)
}

pub(crate) fn import_restart_failures(
    data_root: &Path,
    store: &mut eliot_store::Store,
    policy: &SecretPolicy,
) -> eliot_core::Result<()> {
    let mut cleanup_failed = false;
    for record in restart_failures(data_root)? {
        let id = ulid::Ulid::from_string(&record.id).map_err(|_| restart_evidence_error())?;
        let wait = eliot_core::api::OwnerWait {
            reason: policy.redact_text(record.manager.reason()),
            next_step: policy
                .redact_text("The daemon has restarted. Swarm will reconcile its retained work."),
            next_at_ms: None,
            owner_action: None,
        };
        store.record_daemon_restart_failure(id, &wait, record.occurred_at)?;
        // If a crash or I/O error interrupts removal, the same id replays in Store.
        cleanup_failed |= std::fs::remove_file(crash_dir(data_root).join(restart_failure_name(id)))
            .is_err_and(|error| error.kind() != std::io::ErrorKind::NotFound);
    }
    if cleanup_failed {
        return Err(restart_evidence_error());
    }
    Ok(())
}

/// Install the process panic hook once for this binary: `plugin` selects
/// `plugin.panicked`, otherwise `daemon.panicked`. Later calls are no-ops.
pub fn install_panic_hook(plugin: bool) {
    install_panic_hook_for(if plugin {
        "plugin.panicked"
    } else {
        "daemon.panicked"
    });
}

/// Install the process panic hook once. Later calls are no-ops, so CLI
/// entry points and tests cannot stack hooks.
fn install_panic_hook_for(code: &'static str) {
    if INSTALLED.swap(true, Ordering::SeqCst) {
        return;
    }
    // Capture known environment credentials before a panic, not while unwinding.
    let policy = SecretPolicy::new(std::env::vars().filter_map(|(name, value)| {
        let name = name.to_ascii_uppercase();
        (name.contains("TOKEN")
            || name.contains("SECRET")
            || name.contains("PASSWORD")
            || name.contains("API_KEY")
            || name.contains("CREDENTIAL"))
        .then_some(value)
    }));
    let plugin = code == "plugin.panicked";
    std::panic::set_hook(Box::new(move |info| {
        let marker = capture(code, info, &policy);
        let line = serde_json::to_string(&marker).unwrap_or_else(|_| "{}".to_owned());
        if plugin {
            // The owned stderr pipe is the plugin's only crash channel.
            match PLUGIN_CRASH_NONCE.get() {
                Some(nonce) => {
                    let _ = writeln!(
                        std::io::stderr().lock(),
                        "{PLUGIN_CRASH_LINE} {nonce} {} {line}",
                        std::process::id()
                    );
                }
                None => {
                    let _ = writeln!(std::io::stderr().lock(), "{PLUGIN_CRASH_LINE} {line}");
                }
            }
            return;
        }
        if let Some(dir) = CRASH_DIR.get() {
            write_marker(dir, &marker);
        }
        let _ = writeln!(std::io::stderr().lock(), "{PLUGIN_CRASH_LINE} {line}");
    }));
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn capture(code: &str, info: &std::panic::PanicHookInfo<'_>, policy: &SecretPolicy) -> CrashMarker {
    let location = info
        .location()
        .map(|location| format!("{}:{}", location.file(), location.line()))
        .unwrap_or_else(|| "unknown".to_owned());
    let current = std::thread::current();
    // User-defined thread names are arbitrary strings just like payloads.
    let thread = match current.name().unwrap_or("unnamed") {
        name @ ("main" | "tokio-runtime-worker" | "unnamed") => name,
        _ => "unclassified thread name omitted",
    };
    let backtrace = format!("{}", std::backtrace::Backtrace::force_capture());
    CrashMarker {
        code: code.to_owned(),
        thread: truncate_bytes(&policy.redact_text(thread), CrashMarker::MAX_THREAD_CHARS).0,
        location: truncate_bytes(
            &policy.redact_text(&location),
            CrashMarker::MAX_LOCATION_CHARS,
        )
        .0,
        message: "panic payload omitted (unclassified)".to_owned(),
        backtrace: truncate_bytes(
            &policy.redact_text(&backtrace),
            CrashMarker::MAX_BACKTRACE_CHARS,
        )
        .0,
        timestamp: now_ms(),
    }
}

/// Best-effort marker write. Missing directories are created; each panic
/// code has its own file cap so plugin panics cannot starve daemon markers.
/// Never fails the panicking process further.
pub(crate) fn write_marker(dir: &Path, marker: &CrashMarker) {
    let _writer = if marker.code == "daemon.panicked" {
        // Give concurrent panics a chance to write a distinct marker, with
        // a bounded wait in case the first writer is stuck in filesystem I/O.
        let until = Instant::now() + DAEMON_MARKER_LOCK_WAIT;
        loop {
            match DAEMON_MARKER_WRITER.try_lock() {
                Ok(writer) => break writer,
                Err(TryLockError::Poisoned(error)) => break error.into_inner(),
                Err(TryLockError::WouldBlock) if Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(TryLockError::WouldBlock) => return,
            }
        }
    } else {
        PLUGIN_MARKER_WRITER.lock_recover()
    };
    #[cfg(windows)]
    let private = crate::platform::windows::ensure_private_root(dir);
    #[cfg(unix)]
    let private = crate::platform::unix::ensure_private_root(dir);
    #[cfg(not(any(windows, unix)))]
    let private: std::io::Result<()> = Err(std::io::ErrorKind::Unsupported.into());
    if private.is_err() {
        return;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let prefix = format!("{}-", marker.code);
    let existing_markers = entries
        .filter_map(|entry| entry.ok())
        .filter(|entry| {
            let name = entry.file_name();
            name.to_str()
                .is_some_and(|name| name.starts_with(&prefix) && name.ends_with(".json"))
                && entry.file_type().is_ok_and(|kind| kind.is_file())
        })
        .take(MAX_MARKERS_PER_CODE)
        .count();
    if existing_markers >= MAX_MARKERS_PER_CODE {
        return;
    }
    let name = format!(
        "{}-{}-{}-{}.json",
        marker.code,
        std::process::id(),
        marker.timestamp,
        MARKER_SEQUENCE.fetch_add(1, Ordering::Relaxed),
    );
    if !name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'-' || byte == b'_')
    {
        return;
    }
    if let Ok(bytes) = serde_json::to_vec(marker)
        && bytes.len() <= MAX_MARKER_BYTES
    {
        // Reuse the existing private create/write/sync/atomic-rename owner.
        let _ = crate::platform::data_dir::replace_private_file(dir, &name, &bytes);
    }
}

fn marker_paths(dir: &Path, code: &str) -> std::io::Result<Vec<PathBuf>> {
    let prefix = format!("{code}-");
    let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)?
        .filter_map(std::result::Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_file()))
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(&prefix) && name.ends_with(".json"))
        })
        .collect();
    paths.sort();
    Ok(paths)
}

fn read_marker(path: &Path, code: &str) -> eliot_core::Result<Option<CrashMarker>> {
    match crate::platform::data_dir::read_private_bytes(path, MAX_MARKER_BYTES) {
        Ok(bytes) => Ok(serde_json::from_slice::<CrashMarker>(&bytes)
            .ok()
            .filter(|marker| marker.code == code && marker.validate().is_ok())),
        Err(error) if error.code == ErrorCode::SourceIntegrity => Ok(None),
        Err(error) => Err(error),
    }
}

/// Read and consume legacy plugin markers. Keep inconclusive reads for retry.
fn take_markers(dir: &Path, code: &str, policy: &SecretPolicy) -> Vec<CrashMarker> {
    let mut markers = Vec::new();
    let Ok(paths) = marker_paths(dir, code) else {
        return markers;
    };
    for path in paths {
        let Ok(parsed) = read_marker(&path, code) else {
            continue;
        };
        if std::fs::remove_file(path).is_ok() {
            if let Some(marker) = parsed {
                markers.push(marker);
            } else {
                crate::logging::record(
                    policy,
                    "daemon.crash_marker_discarded",
                    &[("operation", code)],
                    None,
                );
            }
        }
    }
    markers.sort_by_key(|marker| marker.timestamp);
    markers
}

/// Import each private panic marker under its original identity before removal.
pub(crate) fn import_daemon_panics(
    data_root: &Path,
    store: &mut eliot_store::Store,
    policy: &SecretPolicy,
) -> eliot_core::Result<Option<CrashMarker>> {
    let dir = crash_dir(data_root);
    let unavailable = || {
        eliot_core::Error::new(
            ErrorCode::SourceIntegrity,
            "Daemon panic evidence is unavailable",
        )
    };
    match std::fs::symlink_metadata(&dir) {
        Ok(_) => eliot_client::data_dir::validate_private_root(&dir)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(unavailable()),
    }
    let wait = eliot_core::api::OwnerWait {
        reason: policy.redact_text("The Swarm daemon panicked before shutdown."),
        next_step: policy.redact_text("Swarm has restarted and will reconcile retained work."),
        next_at_ms: None,
        owner_action: Some(policy.redact_text(CrashMarker::DAEMON_RECOVERY_ACTION)),
    };
    let mut latest: Option<CrashMarker> = None;
    let paths = marker_paths(&dir, "daemon.panicked").map_err(|_| unavailable())?;
    for path in paths.into_iter().take(MAX_MARKERS_PER_CODE) {
        let marker = match read_marker(&path, "daemon.panicked") {
            Ok(marker) => marker,
            Err(error) => {
                crate::logging::record(policy, "daemon.panic_evidence_pending", &[], Some(&error));
                continue;
            }
        };
        let incident = marker
            .and_then(|marker| panic_marker_id(&path, marker.timestamp).map(|id| (marker, id)));
        let malformed = incident.is_none();
        if let Some((marker, incident)) = incident {
            store.record_daemon_panic(incident, &wait, marker.timestamp)?;
            if latest
                .as_ref()
                .is_none_or(|previous| previous.timestamp <= marker.timestamp)
            {
                latest = Some(marker);
            }
        }
        // An interrupted removal leaves the original id ready for Store replay.
        match std::fs::remove_file(path) {
            Ok(()) if malformed => crate::logging::record(
                policy,
                "daemon.crash_marker_discarded",
                &[("operation", "daemon.panicked")],
                None,
            ),
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => crate::logging::record(
                policy,
                "daemon.panic_evidence_pending",
                &[],
                Some(&unavailable()),
            ),
            _ => {}
        }
    }
    Ok(latest.map(|marker| redact_marker(marker, policy)))
}

fn panic_marker_id(path: &Path, timestamp: i64) -> Option<ulid::Ulid> {
    let name = path.file_name()?.to_str()?;
    let identity = name
        .strip_prefix("daemon.panicked-")?
        .strip_suffix(".json")?;
    let (pid, rest) = identity.split_once('-')?;
    let process = pid.parse::<u32>().ok()?;
    let (when, sequence) = rest
        .split_once('-')
        .map_or((rest, None), |(when, sequence)| (when, Some(sequence)));
    if process == 0 || pid != process.to_string() || when != timestamp.to_string() {
        return None;
    }
    // Older daemons wrote the same identity without a sequence suffix.
    if let Some(sequence) = sequence
        && sequence.parse::<u64>().ok()?.to_string() != sequence
    {
        return None;
    }
    let digest = Sha256::digest(name.as_bytes());
    let mut entropy = [0; 16];
    entropy[6..].copy_from_slice(&digest[..10]);
    Some(ulid::Ulid::from_parts(
        u64::try_from(timestamp).ok()?,
        u128::from_be_bytes(entropy),
    ))
}

/// Read, redact and consume plugin panic markers for the status snapshot.
pub(crate) fn take_plugin_crashes(data_root: &Path, policy: &SecretPolicy) -> Vec<CrashMarker> {
    take_markers(&crash_dir(data_root), "plugin.panicked", policy)
        .into_iter()
        .map(|marker| redact_marker(marker, policy))
        .collect()
}

fn redact_marker(mut marker: CrashMarker, policy: &SecretPolicy) -> CrashMarker {
    marker.message = policy.redact_text(&marker.message);
    marker.backtrace = policy.redact_text(&marker.backtrace);
    marker.location = policy.redact_text(&marker.location);
    marker.thread = policy.redact_text(&marker.thread);
    marker.thread = truncate_bytes(&marker.thread, CrashMarker::MAX_THREAD_CHARS).0;
    marker.location = truncate_bytes(&marker.location, CrashMarker::MAX_LOCATION_CHARS).0;
    marker.message = truncate_bytes(&marker.message, CrashMarker::MAX_MESSAGE_CHARS).0;
    marker.backtrace = truncate_bytes(&marker.backtrace, CrashMarker::MAX_BACKTRACE_CHARS).0;
    marker
}
