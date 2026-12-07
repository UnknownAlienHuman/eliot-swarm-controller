use crate::router::WorkerReporter;
use eliot_core::{Error, ErrorCode, Result};
use std::{future::Future, time::Duration};
use tokio::{sync::watch, task::JoinSet, time::Instant};

const INITIAL_BACKOFF: Duration = Duration::from_millis(250);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
const HEALTHY_RUN_RESET: Duration = Duration::from_secs(60);
const ATTENTION_THRESHOLD: u32 = 5;

enum WorkerOutcome {
    Stopped,
    Failed(Error),
}

pub(crate) async fn supervise<F, Fut>(
    name: &'static str,
    reporter: WorkerReporter,
    shutdown: watch::Receiver<bool>,
    run: F,
) where
    F: FnMut(watch::Receiver<bool>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
{
    supervise_with(name, reporter, shutdown, run, |_| {}).await;
}

pub(crate) async fn supervise_with<F, Fut, H>(
    name: &'static str,
    reporter: WorkerReporter,
    mut shutdown: watch::Receiver<bool>,
    mut run: F,
    mut on_failure: H,
) where
    F: FnMut(watch::Receiver<bool>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<()>> + Send + 'static,
    H: FnMut(&Error) + Send + 'static,
{
    let mut restart_count = 0_u32;
    let mut consecutive_failures = 0_u32;
    loop {
        if is_stopping(&shutdown) {
            reporter.stopped(name);
            return;
        }

        reporter.starting(name);
        let started = Instant::now();
        let mut worker = JoinSet::new();
        let worker_shutdown = shutdown.clone();
        let task = run(worker_shutdown.clone());
        // Classify the exit in the worker before shutdown can race the join.
        worker.spawn(async move { from_result(task.await, &worker_shutdown) });
        let joined = loop {
            tokio::select! {
                joined = worker.join_next() => break joined,
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break worker.join_next().await;
                    }
                }
            }
        };
        let outcome = match joined {
            Some(Ok(outcome)) => outcome,
            Some(Err(error)) => {
                let code = if error.is_panic() {
                    ErrorCode::WorkerPanicked
                } else if error.is_cancelled() {
                    ErrorCode::WorkerCancelled
                } else {
                    ErrorCode::WorkerTaskFailed
                };
                WorkerOutcome::Failed(Error::new(code, "background worker task failed"))
            }
            None => WorkerOutcome::Failed(Error::new(
                ErrorCode::WorkerTaskMissing,
                "background worker task ended without an outcome",
            )),
        };

        if is_stopping(&shutdown) {
            match outcome {
                WorkerOutcome::Stopped => reporter.stopped(name),
                WorkerOutcome::Failed(error) => {
                    on_failure(&error);
                    reporter.failed(name, &error, restart_count, None);
                }
            }
            return;
        }

        match outcome {
            WorkerOutcome::Stopped => {
                reporter.stopped(name);
                return;
            }
            WorkerOutcome::Failed(error) => {
                on_failure(&error);
                if started.elapsed() >= HEALTHY_RUN_RESET {
                    consecutive_failures = 0;
                }
                consecutive_failures = consecutive_failures.saturating_add(1);
                restart_count = restart_count.saturating_add(1);
                let delay = retry_backoff(consecutive_failures);
                reporter.failed(name, &error, restart_count, Some(delay));
                if consecutive_failures == ATTENTION_THRESHOLD {
                    reporter.attention(name, consecutive_failures, &error).await;
                }
                if !wait_for_retry(&mut shutdown, delay).await {
                    reporter.stopped(name);
                    return;
                }
            }
        }
    }
}

fn from_result(result: Result<()>, shutdown: &watch::Receiver<bool>) -> WorkerOutcome {
    match result {
        Err(error) => WorkerOutcome::Failed(error),
        Ok(()) if is_stopping(shutdown) => WorkerOutcome::Stopped,
        Ok(()) => WorkerOutcome::Failed(Error::new(
            ErrorCode::WorkerExited,
            "background worker exited unexpectedly",
        )),
    }
}

pub(crate) fn retry_backoff(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(7);
    let multiplier = 1_u64 << shift;
    INITIAL_BACKOFF
        .saturating_mul(multiplier as u32)
        .min(MAX_BACKOFF)
}

fn is_stopping(shutdown: &watch::Receiver<bool>) -> bool {
    *shutdown.borrow() || shutdown.has_changed().is_err()
}

async fn wait_for_retry(shutdown: &mut watch::Receiver<bool>, delay: Duration) -> bool {
    #[expect(
        clippy::disallowed_methods,
        reason = "This bounded wait is owned by the surrounding operation."
    )]
    let sleep = tokio::time::sleep(delay);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            _ = &mut sleep => return !is_stopping(shutdown),
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return false;
                }
            }
        }
    }
}
