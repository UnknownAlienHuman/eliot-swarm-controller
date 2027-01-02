use eliot_core::ErrorCode;
use eliot_core::{Error, ProcessSample, ProcessSnapshot, ProcessState, Result};
#[cfg(any(unix, windows))]
use eliot_plugin::sync::LockExt;
use std::sync::{Arc, Mutex};

#[cfg(unix)]
use super::unix::ProcessObserver as PlatformObserver;
#[cfg(windows)]
use super::windows::ProcessObserver as PlatformObserver;

/// Bounds observations, not the number of processes an owner may launch.
pub(crate) const MAX_PROCESS_SAMPLES: usize = 1024;

/// Cap on one argv read: only the program plus its first tokens ever matter
/// downstream, and the full body never persists.
#[cfg(target_os = "linux")]
pub(crate) const MAX_CMDLINE_BYTES: usize = 64 * 1024;

/// Read at most [`MAX_CMDLINE_BYTES`] plus one probe byte, so an oversized
/// body is rejected without a full read. Fails closed to `None` on missing
/// input, read errors and oversized bodies.
#[cfg(target_os = "linux")]
pub(crate) fn read_bounded_cmdline<R: std::io::Read>(reader: R) -> Option<Vec<u8>> {
    use std::io::Read as _;
    let mut limited = reader.take(MAX_CMDLINE_BYTES as u64 + 1);
    let mut body = Vec::new();
    limited.read_to_end(&mut body).ok()?;
    if body.len() > MAX_CMDLINE_BYTES {
        return None;
    }
    Some(body)
}

/// Read-only observation of one owned family. Clones share the root exit status,
/// but never acquire permission to signal a process or prolong owned execution.
#[derive(Clone)]
pub struct CustodyObserver {
    #[cfg(any(unix, windows))]
    inner: Arc<Mutex<ObservationState>>,
}

#[cfg(any(unix, windows))]
struct ObservationState {
    platform: PlatformObserver,
    owner: Option<String>,
}

impl CustodyObserver {
    /// Observes known process-group emptiness after recorded root exit on Linux.
    /// Escaped descendants may survive; this is not exact family containment.
    #[cfg(unix)]
    pub fn known_process_group_empty(&self) -> Result<bool> {
        self.inner
            .lock()
            .map_err(|_| {
                Error::new(
                    ErrorCode::ProcessObservation,
                    "process observer lock was poisoned",
                )
            })?
            .platform
            .known_process_group_empty()
    }

    pub(crate) fn record_root_exit(&self, code: Option<i32>) {
        #[cfg(any(unix, windows))]
        self.inner.lock_recover().platform.record_root_exit(code);
        #[cfg(not(any(unix, windows)))]
        let _ = code;
    }

    #[cfg(any(unix, windows))]
    pub(crate) fn new(platform: PlatformObserver) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ObservationState {
                platform,
                owner: None,
            })),
        }
    }

    pub fn snapshot(&self, owner: &str, now: i64) -> Result<ProcessSnapshot> {
        #[cfg(any(unix, windows))]
        {
            let mut state = self.inner.lock().map_err(|_| {
                Error::new(
                    ErrorCode::ProcessObservation,
                    "process observer lock was poisoned",
                )
            })?;
            state.bind_owner(owner)?;
            let mut snapshot = state.platform.snapshot(owner, now)?;
            snapshot.complete &= !snapshot
                .samples
                .iter()
                .any(|s| s.record.state == ProcessState::Unknown);
            Ok(snapshot)
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (owner, now);
            Err(Error::new(
                ErrorCode::Unsupported,
                "process observation is unsupported",
            ))
        }
    }

    /// Registration is a verified role update, never authority supplied by a PID.
    pub fn register_pid(
        &self,
        pid: u32,
        role: &str,
        owner: &str,
        now: i64,
    ) -> Result<ProcessSample> {
        #[cfg(any(unix, windows))]
        {
            if !matches!(role, "plugin" | "harness" | "child") {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    "process role is unsupported",
                ));
            }
            let mut state = self.inner.lock().map_err(|_| {
                Error::new(
                    ErrorCode::ProcessObservation,
                    "process observer lock was poisoned",
                )
            })?;
            state.bind_owner(owner)?;
            state.platform.register_pid(pid, role, owner, now)
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = (pid, role, owner, now);
            Err(Error::new(
                ErrorCode::Unsupported,
                "process observation is unsupported",
            ))
        }
    }
}

#[cfg(any(unix, windows))]
impl ObservationState {
    fn bind_owner(&mut self, owner: &str) -> Result<()> {
        if owner.is_empty() || owner.chars().any(char::is_control) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "process owner is empty or malformed",
            ));
        }
        match self.owner.as_deref() {
            Some(previous) if previous != owner => Err(Error::new(
                ErrorCode::NotAllowed,
                "process observer belongs to another owner",
            )),
            Some(_) => Ok(()),
            None => {
                self.owner = Some(owner.to_owned());
                Ok(())
            }
        }
    }
}

pub(crate) fn unknown_sample(old: &ProcessSample, now: i64) -> ProcessSample {
    let mut sample = old.clone();
    sample.record.state = ProcessState::Unknown;
    sample.record.exit_code = None;
    sample.record.updated_at = now;
    sample.cpu_time_ns = None;
    sample.rss_bytes = None;
    sample
}

#[cfg(any(windows, target_os = "linux"))]
pub(crate) fn exited_sample(old: &ProcessSample, now: i64) -> ProcessSample {
    let mut sample = unknown_sample(old, now);
    sample.record.state = ProcessState::Exited;
    sample
}
