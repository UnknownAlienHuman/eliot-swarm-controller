use super::{MODE_OPEN, Principal, Router, require_owner};
use super::{RpcParams, RpcReply};
use crate::common::now_ms;
use crate::platform::custody::LocalPeer;
use eliot_core::ErrorCode;
use eliot_core::{
    Error, Event, Result,
    api::{HarnessCapabilities, auth_login::*, harness::SUPPORTED_HARNESSES},
};
use eliot_plugin::sync::LockExt;
use serde_json::Value;
#[cfg(windows)]
use std::collections::HashMap;
use std::sync::atomic::Ordering;
#[cfg(windows)]
use std::sync::{Mutex, OnceLock};

pub(super) fn authorize_local(
    method: &str,
    principal: &Principal,
    peer: Option<&LocalPeer>,
    remote: bool,
) -> Result<()> {
    if !matches!(method, "auth.login" | "daemon.window") && !method.starts_with("auth.desktop.") {
        return Ok(());
    }
    require_owner(principal)?;
    if remote || peer.is_none() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "vendor sign-in requires a local Owner connection",
        ));
    }
    if method == "auth.login" {
        return Ok(());
    }
    #[cfg(windows)]
    if peer.is_some_and(LocalPeer::is_interactive_desktop) {
        return Ok(());
    }
    #[cfg(windows)]
    note_desktop_refusal(method, peer.map(LocalPeer::process_id).unwrap_or(0));
    Err(Error::new(
        ErrorCode::NotAllowed,
        INTERACTIVE_DESKTOP_REFUSAL,
    ))
}

/// Wire-stable refusal when the peer is not the interactive Swarm desktop.
/// The message is matched by [`is_interactive_desktop_refusal`] so the
/// daemon can throttle this log line without changing the desktop contract.
const INTERACTIVE_DESKTOP_REFUSAL: &str = "vendor sign-in requires the interactive Swarm desktop";

/// Re-log a refused desktop peer at most this often; the first refusal per
/// peer always logs. A refused poller retries every few seconds, so a line
/// per call buries the daemon log.
#[cfg(windows)]
const DESKTOP_REFUSAL_LOG_COOLDOWN_MS: i64 = 15 * 60 * 1000;

/// Last refusal-log time per peer pid (`0` when the peer had no pid), plus
/// the refusals suppressed since that log.
#[cfg(windows)]
static DESKTOP_REFUSAL_LOGS: OnceLock<Mutex<HashMap<u32, (i64, u64)>>> = OnceLock::new();

/// Whether this error is the interactive-desktop guard refusal. The daemon
/// logs those once per peer (rate-limited) at the refusal site instead of on
/// every call.
pub(crate) fn is_interactive_desktop_refusal(error: &Error) -> bool {
    error.code == ErrorCode::NotAllowed && error.message.as_str() == INTERACTIVE_DESKTOP_REFUSAL
}

/// Log a desktop guard refusal once per peer, rate-limited. Callers keep
/// returning the wire-stable refusal for every poll.
#[cfg(windows)]
fn note_desktop_refusal(method: &str, pid: u32) {
    let suppressed = {
        let mut logs = DESKTOP_REFUSAL_LOGS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock_recover();
        let now = now_ms();
        match logs.get_mut(&pid) {
            Some((last, suppressed)) => {
                if now.wrapping_sub(*last) < DESKTOP_REFUSAL_LOG_COOLDOWN_MS {
                    *suppressed += 1;
                    return;
                }
                let dropped = *suppressed;
                *last = now;
                *suppressed = 0;
                dropped
            }
            None => {
                logs.insert(pid, (now, 0));
                0
            }
        }
    };
    let pid_text = pid.to_string();
    let suppressed_text = suppressed.to_string();
    let mut ids = vec![
        ("principal", "owner"),
        ("method", method),
        ("peer_pid", pid_text.as_str()),
    ];
    if suppressed > 0 {
        ids.push(("suppressed_refusals", suppressed_text.as_str()));
    }
    crate::logging::record(
        &eliot_core::SecretPolicy::default(),
        "rpc.error",
        &ids,
        Some(&Error::new(
            ErrorCode::NotAllowed,
            INTERACTIVE_DESKTOP_REFUSAL,
        )),
    );
}

pub(super) fn supports_login(harness: &str) -> bool {
    cfg!(windows)
        && HarnessCapabilities::of(harness)
            .native_auth
            .and_then(|capability| capability.login)
            .is_some()
}

impl Router {
    async fn recover_auth_attempts(&self) -> Result<()> {
        #[cfg(windows)]
        {
            let now = now_ms();
            let candidates = self
                .inner
                .store
                .read(|snapshot| snapshot.harness_login_console_candidates(now))?;
            let gone = if candidates.is_empty() {
                Vec::new()
            } else {
                tokio::task::spawn_blocking(move || {
                    candidates
                        .into_iter()
                        .filter(|console| {
                            u64::try_from(console.start_time).is_ok_and(|start_time| {
                                matches!(
                                    eliot_client::platform::windows::recorded_process_alive(
                                        console.pid,
                                        start_time
                                    ),
                                    Ok(false)
                                )
                            })
                        })
                        .collect::<Vec<_>>()
                })
                .await
                .map_err(|_| {
                    Error::new(ErrorCode::Internal, "could not observe sign-in consoles")
                })?
            };
            let mut store = self.inner.store.admission().await;
            let events = store.write(|s, _| s.recover_harness_logins(now, &gone))?;
            self.publish_locked(&events);
        }
        Ok(())
    }

    pub(super) fn harness_auth_applies(&self, harness: &str, snapshot: &Value) -> bool {
        supports_login(harness) && Self::uses_native_login(harness, snapshot)
    }

    // Native credentials can work even when Swarm no longer opens a login window.
    pub(super) fn uses_native_login(harness: &str, snapshot: &Value) -> bool {
        let Ok(environment) = crate::config::build_process_environment(snapshot) else {
            // Invalid frozen environment is a launch error, not a native login request.
            return false;
        };
        let environment = Value::Object(environment);
        let profile = HarnessCapabilities::of(harness).profile;
        super::catalog::external_route(harness, snapshot, &environment).is_none()
            && environment.as_object().is_none_or(|values| {
                !values.iter().any(|(name, value)| {
                    value.as_str().is_some_and(|value| !value.is_empty())
                        && crate::config::profile_environments()
                            .flat_map(|profile| profile.auth_scope.iter())
                            .chain(profile.route_scope_secret_names)
                            .any(|key| name.eq_ignore_ascii_case(key))
                })
            })
    }

    pub(crate) async fn reconcile_harness_logins(&self, agent: Option<&str>) -> Result<()> {
        let logins = self
            .inner
            .store
            .read(|store| store.successful_harness_logins(agent, Self::uses_native_login))?;
        for (harness, revision) in logins {
            self.note_harness_success(harness, revision).await?;
        }
        Ok(())
    }

    pub(super) async fn note_harness_success(
        &self,
        harness: String,
        revision: String,
    ) -> Result<()> {
        self.record_login(&AuthDesktopReportRequest {
            harness,
            revision,
            state: AuthDesktopState::SignedIn,
            attempt: None,
            console: None,
        })
        .await?;
        Ok(())
    }

    pub(super) async fn note_native_auth_hold(&self, event: &Event) -> Result<()> {
        if event.kind != "provider.hold_updated"
            || event.source != "daemon"
            || event.data["kind"] != "auth"
        {
            return Ok(());
        }
        let (Some(agent), Some(generation), Some(scope)) = (
            event.agent.as_deref(),
            event.generation,
            event.data["scope"].as_str(),
        ) else {
            return Ok(());
        };
        let mut store = self.inner.store.admission().await;
        let Some(agent) = store.read()?.get_agent(agent)?.filter(|agent| {
            agent.generation == generation
                && !agent.observe_only
                && self.harness_auth_applies(&agent.harness, &agent.profile_snapshot)
        }) else {
            return Ok(());
        };
        let scope = scope.to_owned();
        if store
            .read()?
            .provider_holds_for_scopes(std::slice::from_ref(&scope))?
            .get(&scope)
            .is_none_or(|hold| {
                hold.kind != eliot_core::ProviderRestrictionKind::Auth
                    || hold.updated_at != event.ts
            })
        {
            return Ok(());
        }
        let supported = supports_login(&agent.harness);
        store
            .write(|s, now| s.request_harness_login(&agent.harness, None, false, supported, now))?;
        self.signal_progress();
        Ok(())
    }

    pub(super) async fn auth_login(
        &self,
        params: RpcParams<'_, eliot_core::api::auth_login::AuthLoginRequest>,
    ) -> Result<RpcReply<eliot_core::api::auth_login::AuthLoginResponse>> {
        let request: AuthLoginRequest = params.decode()?;
        Ok(
            RpcReply::encode(self.request_auth_login(request, false).await?)
                .expect("serializable auth response"),
        )
    }

    pub(super) async fn request_auth_login(
        &self,
        request: AuthLoginRequest,
        inbox_decision: bool,
    ) -> Result<AuthLoginResponse> {
        if !SUPPORTED_HARNESSES.contains(&request.harness.as_str()) {
            return Err(Error::new(ErrorCode::Invalid, "unknown vendor harness"));
        }
        if !supports_login(&request.harness) {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "no verified interactive sign-in for this harness and platform",
            ));
        }
        if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "daemon is shutting down",
            ));
        }
        self.recover_auth_attempts().await?;
        let status = {
            let mut store = self.inner.store.admission().await;
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "daemon is shutting down",
                ));
            }
            let now = now_ms();
            if inbox_decision {
                super::check_binding(store.read()?)?;
            }
            store.write(|s, _| {
                s.request_harness_login(
                    &request.harness,
                    request.revision.as_deref(),
                    true,
                    true,
                    now,
                )
            })?
        };
        self.signal_progress();
        Ok(AuthLoginResponse { status })
    }

    pub(super) async fn note_harness_auth_required(&self, harness: &str, code: Option<&str>) {
        if code != Some("auth_required")
            || !supports_login(harness)
            || self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN
        {
            return;
        }
        let result = self
            .inner
            .store
            .write(|s, now| s.request_harness_login(harness, None, false, true, now));
        match result {
            Ok(_) => self.signal_progress(),
            Err(error) => crate::logging::record(
                &self.secret_policy_snapshot(),
                "harness.auth_notice_failed",
                &[("harness", harness)],
                Some(&error),
            ),
        };
    }

    pub(super) async fn auth_desktop_poll(
        &self,
        params: RpcParams<'_, eliot_core::api::auth_login::AuthDesktopPollRequest>,
    ) -> Result<RpcReply<eliot_core::api::auth_login::AuthDesktopPollResponse>> {
        params.decode()?;
        let _write = self.inner.restart_writes.read().await;
        if self.inner.mode.load(Ordering::SeqCst) == MODE_OPEN && !self.is_restart_requested() {
            self.recover_auth_attempts().await?;
        }
        let pending = self
            .inner
            .store
            .read(|snapshot| snapshot.harness_auth_pending(now_ms()))?;
        RpcReply::encode(AuthDesktopPollResponse { pending }).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "auth desktop poll response could not be encoded",
            )
        })
    }

    pub(super) async fn auth_desktop_claim(
        &self,
        params: RpcParams<'_, eliot_core::api::auth_login::AuthDesktopClaimRequest>,
    ) -> Result<RpcReply<eliot_core::api::auth_login::AuthDesktopClaimResponse>> {
        let request: AuthDesktopClaimRequest = params.decode()?;
        let response = if supports_login(&request.harness)
            && self.inner.mode.load(Ordering::SeqCst) == MODE_OPEN
        {
            self.recover_auth_attempts().await?;
            let mut store = self.inner.store.admission().await;
            if self.inner.mode.load(Ordering::SeqCst) == MODE_OPEN {
                store.write(|s, now| {
                    s.claim_harness_login(&request.harness, &request.revision, now)
                })?
            } else {
                AuthDesktopClaimResponse {
                    attempt: None,
                    start_by_ms: None,
                }
            }
        } else {
            AuthDesktopClaimResponse {
                attempt: None,
                start_by_ms: None,
            }
        };
        Ok(RpcReply::encode(response).expect("serializable auth response"))
    }

    pub(super) async fn auth_desktop_report(
        &self,
        params: RpcParams<'_, eliot_core::api::auth_login::AuthDesktopReportRequest>,
    ) -> Result<RpcReply<eliot_core::api::auth_login::AuthDesktopReportResponse>> {
        let request: AuthDesktopReportRequest = params.decode()?;
        #[cfg(windows)]
        if let (AuthDesktopState::Prepared, Some(console)) = (request.state, request.console) {
            let start_time = u64::try_from(console.start_time)
                .map_err(|_| Error::new(ErrorCode::Invalid, "invalid console creation time"))?;
            if !eliot_client::platform::windows::recorded_process_alive(console.pid, start_time)? {
                return Ok(
                    RpcReply::encode(AuthDesktopReportResponse { accepted: false })
                        .expect("serializable auth response"),
                );
            }
        }
        let response = self.record_login(&request).await?;
        if response.accepted
            && matches!(
                request.state,
                AuthDesktopState::SignedIn | AuthDesktopState::SignedOut
            )
        {
            self.inner.catalog_cache.lock_recover().invalidate_auth();
            self.inner.catalog_refresh.notify_one();
        }
        Ok(RpcReply::encode(response).expect("serializable auth response"))
    }

    async fn record_login(
        &self,
        request: &AuthDesktopReportRequest,
    ) -> Result<AuthDesktopReportResponse> {
        let (response, resolved, events) = self
            .inner
            .store
            .write(|s, now| s.report_harness_login(request, now))?;
        self.publish_locked(&events);
        self.signal_progress();
        if resolved {
            self.signal_launch_wake();
        }
        Ok(response)
    }
}
