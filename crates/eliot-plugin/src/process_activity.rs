//! Ephemeral process-family activity evidence for runtime progress decisions.
//!
//! The daemon obtains this evidence from platform custody. It is intentionally
//! separate from persisted process records and owner supplied values.

use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessFamilyState {
    Live,
    Exited,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProcessActivitySnapshot {
    pub family: ProcessFamilyState,
    pub complete: bool,
    pub cpu_time_ns: Option<u64>,
    pub read_bytes: Option<u64>,
    pub written_bytes: Option<u64>,
}

impl ProcessActivitySnapshot {
    pub const UNKNOWN: Self = Self {
        family: ProcessFamilyState::Unknown,
        complete: false,
        cpu_time_ns: None,
        read_bytes: None,
        written_bytes: None,
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StallObservation {
    Progress,
    Watching,
    Stalled,
    FamilyExited,
    Unknown,
}

/// Combines native event activity with complete OS process-family samples.
/// A gap in eligible samples starts a new observation interval, so daemon
/// suspension or unavailable custody evidence cannot count as a stall.
pub struct StallDetector {
    quiet_since: Option<Instant>,
    last_sample_at: Option<Instant>,
    last_native_event_seq: Option<u64>,
    last_cpu_time_ns: Option<u64>,
    last_read_bytes: Option<u64>,
    last_written_bytes: Option<u64>,
    max_sample_gap: Duration,
}

impl StallDetector {
    pub fn new(max_sample_gap: Duration) -> Self {
        Self {
            quiet_since: None,
            last_sample_at: None,
            last_native_event_seq: None,
            last_cpu_time_ns: None,
            last_read_bytes: None,
            last_written_bytes: None,
            max_sample_gap,
        }
    }

    pub fn observe(
        &mut self,
        sampled_at: Instant,
        native_event_seq: u64,
        activity: ProcessActivitySnapshot,
        no_progress_window: Duration,
    ) -> StallObservation {
        if activity.family == ProcessFamilyState::Exited {
            self.reset_evidence();
            self.last_native_event_seq = Some(native_event_seq);
            return StallObservation::FamilyExited;
        }

        let event_progress = self
            .last_native_event_seq
            .is_some_and(|previous| native_event_seq > previous);
        self.last_native_event_seq = Some(native_event_seq);

        if activity.family != ProcessFamilyState::Live
            || !activity.complete
            || activity.cpu_time_ns.is_none()
            || activity.read_bytes.is_none()
            || activity.written_bytes.is_none()
        {
            self.reset_evidence();
            return if event_progress {
                StallObservation::Progress
            } else {
                StallObservation::Unknown
            };
        }

        let cpu_time_ns = activity.cpu_time_ns.expect("validated above");
        let read_bytes = activity.read_bytes.expect("validated above");
        let written_bytes = activity.written_bytes.expect("validated above");
        let sample_gap = self
            .last_sample_at
            .and_then(|previous| sampled_at.checked_duration_since(previous));
        let gap_is_discontinuous = self
            .last_sample_at
            .is_some_and(|_| sample_gap.is_none_or(|gap| gap > self.max_sample_gap));
        let counters = (cpu_time_ns, read_bytes, written_bytes);
        let previous = self
            .last_cpu_time_ns
            .zip(self.last_read_bytes)
            .zip(self.last_written_bytes)
            .map(|((cpu, read), written)| (cpu, read, written));
        let counters_increased = previous
            .is_some_and(|old| cpu_time_ns > old.0 || read_bytes > old.1 || written_bytes > old.2);
        let counters_decreased = previous
            .is_some_and(|old| cpu_time_ns < old.0 || read_bytes < old.1 || written_bytes < old.2);

        self.last_sample_at = Some(sampled_at);
        self.last_cpu_time_ns = Some(counters.0);
        self.last_read_bytes = Some(counters.1);
        self.last_written_bytes = Some(counters.2);

        if event_progress || counters_increased {
            self.quiet_since = Some(sampled_at);
            return StallObservation::Progress;
        }

        if counters_decreased || gap_is_discontinuous {
            self.quiet_since = Some(sampled_at);
            return StallObservation::Watching;
        }

        let Some(quiet_since) = self.quiet_since else {
            self.quiet_since = Some(sampled_at);
            return StallObservation::Watching;
        };
        if sampled_at
            .checked_duration_since(quiet_since)
            .is_some_and(|quiet| quiet >= no_progress_window)
        {
            StallObservation::Stalled
        } else {
            StallObservation::Watching
        }
    }

    /// Eligible quiet time accumulated since the latest native or process
    /// activity, excluding incomplete samples and observation gaps.
    pub fn observed_quiet_duration(&self, now: Instant) -> Duration {
        self.quiet_since
            .and_then(|quiet_since| now.checked_duration_since(quiet_since))
            .unwrap_or_default()
    }

    fn reset_evidence(&mut self) {
        self.quiet_since = None;
        self.last_sample_at = None;
        self.last_cpu_time_ns = None;
        self.last_read_bytes = None;
        self.last_written_bytes = None;
    }
}
