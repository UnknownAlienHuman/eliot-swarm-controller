//! Retire a per-generation plugin only after its owned native endpoint exits.

use eliot_core::ErrorCode;
use std::{
    future::{Future, pending},
    time::Duration,
};

use eliot_core::{Error, Result};
use tokio::{
    io::AsyncWriteExt,
    sync::watch,
    time::{Instant, timeout, timeout_at},
};

use crate::{native_transport::NativeChild, session::EVENT_DEADLINE};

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

/// Grace for reaping a metadata reader child after the kill signal.
const KILL_GRACE: Duration = Duration::from_secs(2);

/// Best-effort kill plus bounded reap, reporting positive exit proof: true
/// only when the child's exit was actually reaped. `kill_on_drop` remains
/// the backstop if this future is itself cancelled.
///
/// Unix: the child must lead its own process group (one-shot spawns set
/// `process_group(0)`), so the group signal addresses only this family. The
/// group is signalled while the child is still unreaped, which anchors the
/// numeric PGID against reuse. Windows families are contained by the
/// caller's kill-on-close Job instead; this helper only signals the child.
pub async fn kill_and_reap(child: &mut tokio::process::Child) -> bool {
    // `start_kill` signals only; `kill` would already wait unboundedly for
    // exit (tokio `Child::kill` awaits `wait`), so the single bounded wait
    // below is the only blocking call in cleanup.
    kill_child_group(child);
    let _ = child.start_kill();
    let reaped = timeout(KILL_GRACE, child.wait())
        .await
        .is_ok_and(|wait| wait.is_ok());
    if !reaped {
        // The pid is still ours (unreaped), so signalling the group again
        // remains addressed at our family and catches grandchildren born
        // after the first signal.
        kill_child_group(child);
    }
    reaped
}

/// Signal the one-shot child's own process group. Best effort: an
/// already-exited child reports ESRCH, which needs no handling.
#[cfg(unix)]
#[allow(
    unsafe_code,
    reason = "One-shot group kill: pre-exec group leadership plus an unreaped pid anchors the target group."
)]
fn kill_child_group(child: &tokio::process::Child) {
    let Some(pid) = child.id() else {
        return;
    };
    let Ok(pgid) = libc::pid_t::try_from(pid) else {
        return;
    };
    if pgid <= 1 {
        // Never broadcast: a group id of 0 or 1 is not our one-shot family.
        return;
    }
    // SAFETY: kill takes no pointers; the pgid names our unreaped one-shot
    // child, which leads its own group, so no other family is signalled.
    unsafe {
        libc::kill(-pgid, libc::SIGKILL);
    }
}

/// Windows one-shot families die with the caller's kill-on-close Job; there
/// is no group signal to send here.
#[cfg(not(unix))]
fn kill_child_group(_child: &tokio::process::Child) {}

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
