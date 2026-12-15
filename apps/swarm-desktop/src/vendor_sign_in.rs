//! Dispatch a daemon-claimed sign-in in the Owner's desktop session.

use eliot_client::platform::windows::{LoginConsole, prepare_console};
use eliot_core::ErrorCode;
use eliot_core::api::{
    auth_login::{
        AuthConsoleIdentity, AuthDesktopClaimRequest, AuthDesktopClaimResponse,
        AuthDesktopPollRequest, AuthDesktopPollResponse, AuthDesktopReportRequest,
        AuthDesktopReportResponse, AuthDesktopState, NativeAuthHelperReply, NativeAuthOperation,
    },
    harness::NativeAuthState,
};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const POLL_INTERVAL: Duration = Duration::from_secs(2);
const PROBE_INTERVAL: Duration = Duration::from_secs(10);

/// No daemon answers (the window's daemon link is starting it, or shows
/// the daemon screen): the poll asks nothing meanwhile.
static DAEMON_DOWN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The window's daemon link says whether a daemon answers.
pub(crate) fn set_daemon_down(down: bool) {
    DAEMON_DOWN.store(down, std::sync::atomic::Ordering::Relaxed);
}

pub(crate) fn start() {
    if std::thread::Builder::new()
        .name("swarm-vendor-sign-in".to_owned())
        .spawn(|| crate::client::block_on(run()))
        .is_err()
    {
        crate::startup::note("vendor sign-in worker could not start");
    }
}

struct Attempt {
    data_dir: PathBuf,
    harness: String,
    revision: String,
    attempt: String,
    console: Option<LoginConsole>,
    open_reported: bool,
}

impl Attempt {
    async fn advance(&mut self) -> bool {
        let state = match &self.console {
            None => AuthDesktopState::Failed,
            Some(console) if console.exited() => AuthDesktopState::Closed,
            Some(_) if self.open_reported => return false,
            Some(_) => AuthDesktopState::Open,
        };
        if report(
            &self.data_dir,
            &self.harness,
            &self.revision,
            Some(&self.attempt),
            state,
            None,
        )
        .await
        .is_err()
        {
            return false;
        }
        if matches!(state, AuthDesktopState::Open) {
            self.open_reported = true;
            return false;
        }
        true
    }
}

async fn run() {
    let mut interval = tokio::time::interval(POLL_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut attempts = Vec::<Attempt>::new();
    let mut next_probe = HashMap::<(String, String), Instant>::new();
    let mut previous_data_dir = None;
    // Failed polls in a row (no daemon answering): the next waits longer.
    let mut pace = crate::live::Pace::default();
    // The data directory whose daemon refused this desktop (`not_allowed`):
    // a definite answer, so that daemon is asked no more; a new data
    // directory or a daemon that went down and came back is asked again.
    let mut refused: Option<PathBuf> = None;
    loop {
        interval.tick().await;
        let mut index = 0;
        while index < attempts.len() {
            if attempts[index].advance().await {
                attempts.swap_remove(index);
            } else {
                index += 1;
            }
        }
        if DAEMON_DOWN.load(std::sync::atomic::Ordering::Relaxed) {
            // The daemon that refused may come back as another release
            // with other rules: ask it again once it answers.
            refused = None;
            continue;
        }
        let Ok(data_dir) = crate::client::data_dir() else {
            continue;
        };
        if previous_data_dir.as_ref() != Some(&data_dir) {
            next_probe.clear();
            refused = None;
            previous_data_dir = Some(data_dir.clone());
        }
        if refused.as_ref() == Some(&data_dir) {
            continue;
        }
        let polled: eliot_core::Result<AuthDesktopPollResponse> = eliot_client::client_call_typed(
            &data_dir,
            "auth.desktop.poll",
            &AuthDesktopPollRequest {},
        )
        .await;
        let pending = match polled {
            Ok(pending) => pending,
            // This daemon does not let this desktop run native sign-ins: a
            // definite refusal, never retried; quietly.
            Err(error) if error.code == ErrorCode::NotAllowed => {
                refused = Some(data_dir);
                continue;
            }
            // A daemon that is down or unavailable is asked again, later.
            Err(_) => {
                let poll_ms = u64::try_from(POLL_INTERVAL.as_millis()).unwrap_or(u64::MAX);
                interval.reset_after(Duration::from_millis(pace.fail(poll_ms)));
                continue;
            }
        };
        pace.reset();
        next_probe.retain(|(harness, revision), _| {
            pending
                .pending
                .iter()
                .any(|work| &work.harness == harness && &work.revision == revision)
        });
        if pending.pending.is_empty() {
            continue;
        }
        let Ok(Some(inventory)) = eliot_client::cached_harness_ui(&data_dir).await else {
            continue;
        };
        for work in pending.pending {
            let Some(capability) = inventory.ui_for(&work.harness) else {
                continue;
            };
            if work.probe && capability.signed_in_probe {
                let key = (work.harness.clone(), work.revision.clone());
                if next_probe.get(&key).is_some_and(|at| Instant::now() < *at) {
                    continue;
                }
                let reply = crate::client::native_auth_helper(
                    &data_dir,
                    &work.harness,
                    NativeAuthOperation::Probe,
                )
                .await;
                next_probe.insert(key, Instant::now() + PROBE_INTERVAL);
                let Ok(NativeAuthHelperReply::Probe { state, .. }) = reply else {
                    continue;
                };
                let state = match state {
                    NativeAuthState::SignedIn => Some(AuthDesktopState::SignedIn),
                    NativeAuthState::SignedOut => Some(AuthDesktopState::SignedOut),
                    NativeAuthState::Unknown => None,
                };
                if let Some(state) = state {
                    let reported =
                        report(&data_dir, &work.harness, &work.revision, None, state, None).await;
                    if reported.is_err() || matches!(state, AuthDesktopState::SignedIn) {
                        continue;
                    }
                }
            }
            if !capability.native_login || !work.can_claim {
                continue;
            }
            let claimed: eliot_core::Result<AuthDesktopClaimResponse> =
                eliot_client::client_call_typed(
                    &data_dir,
                    "auth.desktop.claim",
                    &AuthDesktopClaimRequest {
                        harness: work.harness.clone(),
                        revision: work.revision.clone(),
                    },
                )
                .await;
            if let Ok(AuthDesktopClaimResponse {
                attempt: Some(attempt),
                start_by_ms: Some(start_by_ms),
            }) = claimed
            {
                let prepared = match crate::client::native_auth_helper(
                    &data_dir,
                    &work.harness,
                    NativeAuthOperation::ResolveLogin,
                )
                .await
                {
                    Ok(NativeAuthHelperReply::ResolveLogin {
                        invocation: Some(invocation),
                        ..
                    }) => prepare_console(
                        &invocation.executable,
                        &invocation.args,
                        &invocation.environment,
                        &work.revision,
                        start_by_ms,
                    ),
                    Ok(_) => Err(eliot_core::Error::new(
                        ErrorCode::Unavailable,
                        "installed login command unavailable",
                    )),
                    Err(error) => Err(error),
                };
                let console = match prepared {
                    Ok(prepared) => {
                        let accepted = report_prepared(
                            &data_dir,
                            &work.harness,
                            &work.revision,
                            &attempt,
                            prepared.identity(),
                        )
                        .await;
                        if !accepted {
                            continue;
                        }
                        match prepared.start() {
                            Ok(console) => Some(console),
                            Err(error) if error.code == ErrorCode::Unknown => continue,
                            Err(_) => None,
                        }
                    }
                    Err(error) if matches!(error.code.as_str(), "busy" | "stale_item") => {
                        continue;
                    }
                    Err(_) => None,
                };
                let mut attempt = Attempt {
                    data_dir: data_dir.clone(),
                    harness: work.harness,
                    revision: work.revision,
                    attempt,
                    console,
                    open_reported: false,
                };
                if !attempt.advance().await {
                    attempts.push(attempt);
                }
            }
        }
    }
}

/// Read back the same receipt while the caller still owns the suspended console.
async fn report_prepared(
    data_dir: &Path,
    harness: &str,
    revision: &str,
    attempt: &str,
    console: AuthConsoleIdentity,
) -> bool {
    for _ in 0..3 {
        let receipt = tokio::time::timeout(
            Duration::from_secs(2),
            report(
                data_dir,
                harness,
                revision,
                Some(attempt),
                AuthDesktopState::Prepared,
                Some(console),
            ),
        )
        .await;
        match receipt {
            Ok(Ok(receipt)) => return receipt.accepted,
            Ok(Err(error)) if !matches!(error.code.as_str(), "unknown" | "unavailable") => {
                return false;
            }
            _ => {}
        }
    }
    false
}

async fn report(
    data_dir: &Path,
    harness: &str,
    revision: &str,
    attempt: Option<&str>,
    state: AuthDesktopState,
    console: Option<AuthConsoleIdentity>,
) -> eliot_core::Result<AuthDesktopReportResponse> {
    eliot_client::client_call_typed(
        data_dir,
        "auth.desktop.report",
        &AuthDesktopReportRequest {
            harness: harness.to_owned(),
            revision: revision.to_owned(),
            attempt: attempt.map(str::to_owned),
            state,
            console,
        },
    )
    .await
}
