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
//! Daemon startup commits an Owner Envelope with redacted evidence for each
//! valid daemon marker before consuming it. Status and diagnosis can display
//! the latest committed panic. Plugin error settlement reads only the exact owned plugin's
//! stderr pipe. Restart exhaustion has its own manager evidence and identity.

use crate::common::now_ms;
pub use crate::platform::data_dir::{
    DAEMON_RESTART_LIMIT, DaemonRestartBudget, DaemonRestartLimit, RestartFailure, RestartManager,
    crash_dir, record_restart_failure, restart_failures,
};
use crate::platform::data_dir::{
    MAX_MARKERS_PER_CODE, restart_evidence_error, restart_failure_name,
};
use eliot_core::ErrorCode;
use eliot_core::{
    SecretPolicy,
    api::{CrashMarker, truncate_bytes},
};
use eliot_plugin::sync::LockExt;
use sha2::{Digest, Sha256};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, TryLockError};
use std::time::{Duration, Instant};

static INSTALLED: AtomicBool = AtomicBool::new(false);
/// Per-spawn nonce a plugin received as its first stdin line from its daemon.
static PLUGIN_CRASH_NONCE: OnceLock<String> = OnceLock::new();
/// Stderr line tag of a crash report.
pub const PLUGIN_CRASH_LINE: &str = "eliot_crash";
const MAX_MARKER_BYTES: usize = 64 * 1024;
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
) -> eliot_core::Result<()> {
    let dir = crash_dir(data_root);
    let unavailable = || {
        eliot_core::Error::new(
            ErrorCode::SourceIntegrity,
            "Daemon panic evidence is unavailable",
        )
    };
    match std::fs::symlink_metadata(&dir) {
        Ok(_) => eliot_client::data_dir::validate_private_root(&dir)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(unavailable()),
    }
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
            let marker = redact_marker(marker, policy);
            let wait = eliot_core::api::OwnerWait {
                reason: marker.summary(),
                next_step: policy
                    .redact_text("Swarm has restarted and will reconcile retained work."),
                next_at_ms: None,
                owner_action: Some(policy.redact_text(CrashMarker::DAEMON_RECOVERY_ACTION)),
            };
            if store.record_daemon_panic(incident, &wait, &marker)? {
                crate::logging::record(
                    policy,
                    "daemon.panicked",
                    &[
                        ("when", &marker.timestamp.to_string()),
                        ("location", &marker.location),
                        ("thread", &marker.thread),
                    ],
                    Some(
                        &eliot_core::Error::new(ErrorCode::DaemonPanicked, wait.reason)
                            .with_where("daemon.runtime.panic")
                            .with_origin(
                                eliot_core::FailureOrigin::Swarm,
                                "previous daemon run panicked before shutdown",
                            ),
                    ),
                );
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
    Ok(())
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
