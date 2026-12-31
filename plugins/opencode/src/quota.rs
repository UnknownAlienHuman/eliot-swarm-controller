//! Read-only OpenCode provider quota through the Console sign-in integration.
//!
//! Vendor behavior (pinned v2.2.7, anomalyco/opencode `fedc6f2`):
//! - `packages/protocol/src/groups/usage.ts`: `GET
//!   /api/experimental/usage/limits` returns the Console budgets plus the Go
//!   allowance of the signed-in workspace, or null when it is not signed in.
//! - `packages/core/src/usage-limits.ts`: the operation reads the ACTIVE
//!   `opencode` integration connection and resolves it (refreshing a stale
//!   credential once the Console plugin has registered its OAuth refresh)
//!   before deriving the workspace binding, so a stored export read
//!   directly can fail where the native operation succeeds. A one-shot
//!   cold boot can serve the operation before that registration lands (see
//!   `native::usage`); that failure surfaces here as `quota_unavailable`
//!   (unknown), never as ready windows.
//! - `packages/cli/src/commands/commands.ts`: `opencode api <operation>
//!   --standalone` runs the operation against a private server, so quota
//!   custody (which has no running serve) still resolves natively.
//!
//! Quota custody has no running serve, so the Console sign-in path shells
//! the installed `api experimental.usage.limits --standalone` operation
//! (see `native::usage`): the native connection resolution, credential
//! refresh and workspace binding apply unchanged. No inference probe is
//! ever issued and no secret is logged. Selectors without a verified
//! read-only path stay `unsupported`.
use eliot_core::ErrorCode;
use eliot_core::Result;
use eliot_core::api::harness::{QuotaEvidence, QuotaMapping};
use eliot_plugin::quota as q;
use serde_json::{Value, json};
fn has_provider_fragment(profile: &Value) -> bool {
    // A retired provider fragment also has no native quota route.
    profile.get("local_provider").is_some() || profile.get("provider").is_some()
}

pub(crate) fn runs_profile_command(profile: &Value) -> bool {
    profile.get("auth_integration").and_then(Value::as_str)
        == Some(
            crate::settings::load_or_defaults()
                .auth
                .integration
                .as_str(),
        )
        && !has_provider_fragment(profile)
}

pub(crate) async fn read(raw: &Value) -> Result<Value> {
    let params = q::decode(raw)?;
    let profile = &params.profile;
    if has_provider_fragment(profile) {
        return Ok(
            json!({"status":"unsupported","note":"The local OpenCode provider has no verified quota reader","details":{}}),
        );
    }
    if runs_profile_command(profile) {
        return read_console(profile, &params.environment).await;
    }
    Ok(
        json!({"status":"unsupported","note":"Selected OpenCode integration has no verified read-only quota path; supported selector is opencode (Console sign-in)","details":{}}),
    )
}

/// The Console sign-in path: the installed
/// `api experimental.usage.limits --standalone` operation answers the
/// Console budgets plus the Go allowance with native connection resolution
/// (active connection plus credential refresh once registered), or null
/// when the location is not signed in. Null maps to `unsupported`: there
/// is no workspace to show quotas for. Any other failure (cold-start
/// refresh race, boot failure, malformed output) maps to
/// `quota_unavailable`: an unread quota is unknown, never a ready or
/// unsupported answer.
async fn read_console(profile: &Value, environment: &Value) -> Result<Value> {
    let program = profile
        .get("cmd")
        .and_then(Value::as_str)
        .ok_or_else(|| q::environment("OpenCode native executable is unavailable"))?;
    let info = crate::native::usage::run_usage_limits(
        std::ffi::OsStr::new(program),
        environment.as_object(),
        crate::native::usage::child_deadline(),
    )
    .await
    .map_err(|error| {
        let spawned = error.code == ErrorCode::NativeSpawn;
        let message = *error.message;
        if spawned {
            eliot_core::Error::new(ErrorCode::QuotaUnavailable, message).with_origin(
                eliot_core::FailureOrigin::Environment,
                "native credential read unavailable",
            )
        } else {
            eliot_core::Error::new(ErrorCode::QuotaUnavailable, message).with_origin(
                eliot_core::FailureOrigin::Provider,
                "provider quota read failed",
            )
        }
    })?;
    let Some(info) = info else {
        return Ok(
            json!({"status":"unsupported","note":"OpenCode Console sign-in has no workspace to report quotas for (the location is not signed in)","details":{}}),
        );
    };
    let mut reply = q::result(
        crate::native::usage::usage_windows(&info),
        "OpenCode Console usage",
    )?;
    reply["details"]["integration"] = json!(crate::settings::load_or_defaults().auth.integration);
    reply["details"]["consoleWindows"] = json!(crate::native::usage::scoped_budget_windows(&info));
    if serde_json::to_vec(&reply["details"]).is_ok_and(|encoded| {
        encoded.len() > eliot_core::api::harness::MAX_HARNESS_QUOTA_DETAILS_BYTES
    }) && let Some(details) = reply["details"].as_object_mut()
    {
        // Retain the display windows. A partial set of scope evidence
        // cannot establish a routing verdict for this workspace.
        details.remove("consoleWindows");
    }
    Ok(reply)
}

pub(crate) fn quota_evidence(details: &Value, model: Option<&str>) -> Option<QuotaEvidence> {
    let model = model?;
    let (provider, _) = eliot_plugin::session::split_provider_model(model)?;
    let integration = crate::settings::load_or_defaults().auth.integration;
    match details.get("integration").and_then(Value::as_str) {
        Some(value) if value == integration => {
            let applicable: Vec<_> = details
                .get("consoleWindows")?
                .as_array()?
                .iter()
                .filter_map(|window| {
                    if !matches!(window.get("scope")?.as_str()?, "each" | "combined") {
                        return None;
                    }
                    let mapping = match window.get("coverage")?.as_str()? {
                        "all" if provider == integration => QuotaMapping::Group("console".into()),
                        "models"
                            if window
                                .get("models")?
                                .as_array()?
                                .iter()
                                .any(|id| id.as_str() == Some(model)) =>
                        {
                            QuotaMapping::ExactId
                        }
                        _ => return None,
                    };
                    Some((q::projection::window_facts(window), mapping))
                })
                .collect();
            Some(QuotaEvidence::Windows {
                applicable,
                complete: true,
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod quota_profile_command_tests {
    use super::*;

    #[tokio::test]
    async fn only_console_quota_uses_the_selected_command() {
        assert!(runs_profile_command(
            &json!({"auth_integration":"opencode", "cmd":"fixture"})
        ));
        for profile in [
            json!({}),
            json!({"auth_integration":"other"}),
            json!({"auth_integration":"opencode","local_provider":null}),
            json!({"auth_integration":"opencode","provider":null}),
        ] {
            assert!(!runs_profile_command(&profile));
            let reply = read(&json!({"profile":profile,"environment":{}}))
                .await
                .unwrap();
            assert_eq!(reply["status"], "unsupported");
        }
    }
}
