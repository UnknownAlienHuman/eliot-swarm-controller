//! Shared native Runtime Stop evidence, stream drain and process retirement.

use eliot_core::ErrorCode;
use std::{
    future::{Future, pending},
    time::Duration,
};

use eliot_core::{Error, Result};
use tokio::{
    io::AsyncWriteExt,
    sync::watch,
    time::{Instant, timeout_at},
};

use crate::{native_transport::NativeChild, session::EVENT_DEADLINE};

pub use crate::native_cli::kill_and_reap;

const PLUGIN_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// Own the runtime for every stdio plugin entry. Tokio stdin starts an
/// uncancellable blocking read, so ordinary runtime Drop can wait forever even
/// after the adapter has drained its native tail and aborted its peer reader.
/// Flush acknowledged output before bounding runtime shutdown; process exit is
/// still proved separately by the daemon's owned child and reader.
pub fn run_plugin_entry<F: Future>(entry: F) -> Result<F::Output> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        // One Agent's transport/event pumps do not need a worker per host core.
        // Keep parallel progress and the separate blocking pool for stdio/files.
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|_| {
            Error::new(
                ErrorCode::PluginRuntime,
                "plugin runtime could not be started",
            )
        })?;
    let result = runtime.block_on(async {
        let result = entry.await;
        tokio::time::timeout(PLUGIN_SHUTDOWN_TIMEOUT, tokio::io::stdout().flush())
            .await
            .map_err(|_| Error::new(ErrorCode::Unknown, "plugin stdout flush timed out"))?
            .map_err(|_| Error::new(ErrorCode::Unknown, "plugin stdout flush failed"))?;
        Ok(result)
    });
    runtime.shutdown_timeout(PLUGIN_SHUTDOWN_TIMEOUT);
    result
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum StopProvenance {
    Active,
    Readback,
}

pub struct StopCandidate<'a> {
    pub turn_id: &'a str,
    pub opened_at: u64,
}

pub struct StopTarget {
    pub turn_id: String,
    pub provenance: StopProvenance,
}

pub fn bind_stop(
    observed_at: u64,
    active: Option<StopCandidate<'_>>,
    unresolved: Option<StopCandidate<'_>>,
) -> Option<StopTarget> {
    [
        (active, StopProvenance::Active),
        (unresolved, StopProvenance::Readback),
    ]
    .into_iter()
    .find_map(|(candidate, provenance)| {
        let candidate = candidate.filter(|turn| observed_at > turn.opened_at)?;
        Some(StopTarget {
            turn_id: candidate.turn_id.to_owned(),
            provenance,
        })
    })
}

/// Fence an observed native Stop to its exact turn and ordered readback.
/// Runtime retirement still requires owned process exit and stream drain.
pub struct OrderedStop<T> {
    observed: Option<(StopTarget, T)>,
    barrier: Option<String>,
}

impl<T> Default for OrderedStop<T> {
    fn default() -> Self {
        Self {
            observed: None,
            barrier: None,
        }
    }
}

impl<T> OrderedStop<T> {
    pub fn is_observed(&self) -> bool {
        self.observed.is_some()
    }

    pub fn is_waiting(&self) -> bool {
        self.is_observed() && self.barrier.is_some()
    }

    pub fn observe(&mut self, barrier: String, target: StopTarget, fact: T) {
        self.observed = Some((target, fact));
        self.barrier = Some(barrier);
    }

    /// Timeout cannot promote a hook to a terminal. Its exact later
    /// ordered acknowledgement may still reconcile an unknown turn.
    pub fn mark_turn_unresolved(&mut self, turn_id: &str) -> bool {
        if let Some((target, _)) = self.observed.as_mut() {
            if target.turn_id != turn_id {
                return false;
            }
            target.provenance = StopProvenance::Readback;
        }
        true
    }

    pub fn settle(
        &mut self,
        harness: &str,
        request_id: &str,
        barrier: Result<()>,
        active: Option<&str>,
        unresolved: Option<&str>,
    ) -> Result<(StopTarget, T)> {
        if self.barrier.as_deref() != Some(request_id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                format!("{harness} Stop barrier did not match its exact request"),
            ));
        }
        self.barrier = None;
        barrier.map_err(|error| error.with_code(ErrorCode::Unknown))?;
        let (target, fact) = self.observed.take().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                format!("{harness} Stop fact disappeared"),
            )
        })?;
        let (bound, reason) = match target.provenance {
            StopProvenance::Active => (active, "Stop does not match the exact self-started turn"),
            StopProvenance::Readback => {
                (unresolved, "Stop did not match the unsettled native turn")
            }
        };
        if bound != Some(target.turn_id.as_str()) {
            return Err(Error::new(
                ErrorCode::StaleTurn,
                format!("{harness} {reason}"),
            ));
        }
        Ok((target, fact))
    }
}

pub enum CancellationProof {
    Accepted,
    Unconfirmed,
}

pub fn cancellation_deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

pub fn stop_after_cancel(deadline: Instant, proof: CancellationProof) -> Instant {
    match proof {
        CancellationProof::Accepted => deadline,
        CancellationProof::Unconfirmed => Instant::now(),
    }
}

/// Retire the owned host when the live containment deadline expires. A
/// committed terminal can clear the deadline while the caller waits.
pub async fn wait_for_containment_stop<S>(
    mut status: watch::Receiver<S>,
    stop_at: impl Fn(&S) -> Option<Instant>,
) {
    loop {
        let deadline = stop_at(&status.borrow_and_update());
        if let Some(deadline) = deadline {
            match timeout_at(deadline, status.changed()).await {
                Err(_) if stop_at(&status.borrow()) == Some(deadline) => return,
                Err(_) | Ok(Ok(())) => continue,
                Ok(Err(_)) => break,
            }
        } else if status.changed().await.is_err() {
            break;
        }
    }
    pending::<()>().await;
}

/// Subscribe to the existing child waiter. A reader fault or an unconfirmed
/// wait error is not process-death evidence. Cancellation never kills the child.
///
/// Production-use note: the Codex, Claude, Muse and Antigravity plugin hosts
/// call this helper, but only as one arm of a `biased tokio::select!`
/// against host requests (plus steer, deferred-completion or deadline arms
/// where applicable) — never awaited bare. When another arm wins, the select
/// drops this future, so the `pending()` fallthrough below only parks that
/// select arm while nothing else fires; it cannot hang the host loop by
/// itself. Every caller routes the exit arm into bounded tail draining via
/// `drain_native_exit` — Codex and Muse inline on the arm, Claude after the
/// loop when the native endpoint retired, Antigravity through
/// `retire_native_exit` — which waits under `EVENT_DEADLINE` and settles
/// `unknown` (never a fabricated terminal) when the native tail does not
/// settle in time. Any future bare caller must bound this helper with an
/// explicit timeout and settle unknown on expiry instead of awaiting it
/// directly.
pub async fn wait_for_native_exit(child: Option<&mut NativeChild>) {
    if let Some(child) = child
        && child.wait_for_process_exit().await.is_ok()
    {
        return;
    }
    pending().await
}

/// Wait until the event owner has processed the native queue through EOF,
/// including its commit acknowledgements. Closure without that barrier is loss.
pub async fn wait_for_native_tail<S>(
    status: &watch::Receiver<S>,
    drained: fn(&S) -> bool,
) -> Result<()> {
    let mut status = status.clone();
    loop {
        let finished = drained(&status.borrow_and_update());
        if finished {
            return Ok(());
        }
        if status.changed().await.is_err() {
            // A final retained value may arrive with sender closure.
            return if drained(&status.borrow()) {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::Unknown,
                    "native event owner ended before tail settlement",
                ))
            };
        }
    }
}

/// Called only after the same session's confirmed exit. Give the existing pump
/// and event owner one bounded settlement window; never manufacture a terminal
/// turn or run the ordinary stop path. The daemon separately proves plugin
/// custody exit and drains its own reader before settling loss.
pub async fn drain_native_exit(
    child: &mut NativeChild,
    events: impl Future<Output = Result<()>>,
) -> Result<()> {
    if !child.process_exit_observed() {
        return Err(Error::new(
            ErrorCode::Unknown,
            "native process exit is unconfirmed",
        ));
    }
    let deadline = Instant::now() + EVENT_DEADLINE;
    let output = child.await_output_drained(deadline).await;
    // Even a faulty reader can have queued a terminal frame before its fault.
    // Always attempt event settlement before reporting either failure.
    timeout_at(deadline, events)
        .await
        .map_err(|_| Error::new(ErrorCode::Unknown, "native event tail settlement timed out"))??;
    output.map_err(|error| error.with_code(ErrorCode::Unknown))
}
