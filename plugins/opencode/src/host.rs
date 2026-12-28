//! OpenCode ACP extensions; process, turn and journal ownership stay in the driver.
mod archive;
mod mcp;
mod models;
mod start;

use eliot_core::{
    Error, ErrorCode, FailureOrigin, ProviderRestriction, ProviderRestrictionKind, Result,
    SecretPolicy,
};
use eliot_plugin::{
    acp::vendor::{self, AcpVendor, ConfigureTarget, Extensions},
    native_transport::NativeLabels,
    session::{
        attach_failure_origin, attach_native_error_with_code, attach_provider_restriction,
        split_provider_model,
    },
};
use serde_json::{Value, json};
use std::{
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

pub(super) fn vendor() -> Result<&'static AcpVendor> {
    vendor::install_with(&VENDOR, Some(&EXTENSIONS))?;
    Ok(&VENDOR)
}

static VENDOR: AcpVendor = AcpVendor {
    harness: "opencode",
    label: "OpenCode",
    client_name: "eliot-opencode",
    labels: NativeLabels {
        short: "OpenCode",
        server: "OpenCode ACP server",
    },
    id_prefix: "oc",
    effort_option: "effort",
    always_checked_efforts: &[],
    effort_in_model_name: false,
    compact_command: Some("/compact"),
    file_edit_tools: &["edit", "write", "apply_patch"],
    background_open_tools: false,
    text_quota_hint: None,
    runtime_quota: None,
    owner_rules_meta: |_, _| Ok(None),
    plan: start::plan,
    resolve_configure_target: configure,
    model_list: |_| {
        Box::pin(async {
            Err(Error::new(
                ErrorCode::BadState,
                "OpenCode catalogue requires the initialized reader",
            ))
        })
    },
    native_delete: |_, _| {
        Box::pin(async {
            Err(Error::new(
                ErrorCode::NativeDeleteRefused,
                "OpenCode requires subtree authorization",
            ))
        })
    },
    quota_read: Some(|raw| Box::pin(async move { crate::quota::read(&raw).await })),
    hooks: None,
};

static EXTENSIONS: Extensions = Extensions {
    verbs: &[
        "launch",
        "resume",
        "send",
        "configure",
        "compact",
        "models",
        "steer",
        "interrupt",
        "approve",
        "deny",
        "answer",
        "stop",
    ],
    reader: |init, method, raw| {
        Box::pin(async move {
            match method {
                "model.list" => models::model_list(Path::new(&init.instance_dir), raw).await,
                _ => archive::archive(init, raw, method == "native.session_presence").await,
            }
        })
    },
    catalogue: models::session_models,
    prompt_failure,
    child_update: |update| update["_meta"]["opencode/child-session"].is_object(),
    manual_compaction: |update| {
        let marker = update["_meta"].get("opencode/compaction")?;
        if update["sessionUpdate"] != "session_info_update" || marker["reason"] != "manual" {
            return None;
        }
        Some((
            marker["messageId"].as_str().filter(|id| !id.is_empty())?,
            marker["status"].as_str()?,
            marker.get("error"),
        ))
    },
    notice: |update, turn, policy| {
        let retry = update["_meta"].get("opencode/retry")?.as_object()?;
        let error = retry.get("error")?;
        let text = error["message"].as_str().unwrap_or_default();
        let limit = eliot_core::api::AGENT_NOTICE_MESSAGE_CHARS;
        let message = Some(policy.redact_bounded(text, limit));
        Some(json!(eliot_core::api::NativeNotice {
            turn_id: turn.into(),
            kind: eliot_core::api::NativeNoticeKind::Retrying,
            provider_kind: match error["type"].as_str() {
                Some("provider.rate-limit") => Some(ProviderRestrictionKind::RateLimit),
                Some("provider.quota") => Some(ProviderRestrictionKind::Quota),
                _ => None,
            },
            message: message.filter(|s| !s.trim().is_empty()),
            truncated: text.len() > limit,
        }))
    },
    steer: "_session/steering",
};

fn configure(args: &Value, old: &str, _: Option<&str>) -> Result<ConfigureTarget> {
    let request: eliot_core::ConfigureCommandArgs = serde_json::from_value(args.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "Invalid OpenCode model or effort"))?;
    if request.model.is_none() && request.effort.is_none()
        || request
            .effort
            .as_deref()
            .is_some_and(|s| s.trim().is_empty())
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "OpenCode needs a model or effort",
        ));
    }
    let base = request.model.unwrap_or_else(|| old.to_owned());
    if split_provider_model(&base).is_none() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "OpenCode requires provider/model",
        ));
    }
    Ok(ConfigureTarget {
        effective_model: base.clone(),
        base,
        level: request.effort,
    })
}

// Only a documented prompt failure establishes a terminal result. Transport
// errors, including ServerUnavailable, cannot prove the model stopped.
fn prompt_failure(error: &Value, policy: &SecretPolicy) -> Option<Value> {
    use ProviderRestrictionKind::{Auth, Quota, RateLimit};
    let data = &error["data"];
    let name = if error["code"] == -32000 {
        "provider.auth"
    } else {
        data["errorName"].as_str()?
    };
    if !name.starts_with("provider.") && data["service"] != "session" {
        return None;
    }
    let status = data["status"].as_u64().and_then(|n| u16::try_from(n).ok());
    let kind = match name {
        "provider.auth" => Some(Auth),
        "provider.rate-limit" => Some(RateLimit),
        "provider.quota"
        | "provider.free-limit"
        | "provider.chatgpt-limit"
        | "provider.go-limit"
        | "provider.budget-limit"
        | "provider.model-budget-limit" => Some(Quota),
        _ => None,
    };
    let origin = if kind.is_some()
        || name.starts_with("provider.") && status.is_some_and(|s| (400..600).contains(&s))
    {
        FailureOrigin::Provider
    } else if matches!(name, "provider.transport" | "provider.timeout") {
        FailureOrigin::Environment
    } else {
        FailureOrigin::Harness
    };
    let mut result = json!({});
    // Only the session model resolver's refusal is evidence for unused
    // launch cleanup. Other no-route failures can occur after setup.
    if error["code"] == -32603
        && data["service"] == "session"
        && name == "provider.no-route"
        && error["message"]
            .as_str()
            .is_some_and(|text| text.starts_with("Model unavailable: "))
    {
        result["model_unavailable"] = json!(true);
    }
    attach_native_error_with_code(&mut result, error["message"].as_str(), Some(name), policy);
    attach_failure_origin(
        &mut result,
        "opencode",
        origin,
        "OpenCode ACP prompt error",
        policy,
    );
    if let Some(kind) = kind {
        let retry_after = data["retryAfterMs"]
            .as_i64()
            .filter(|ms| *ms >= 0)
            .and_then(|delay| {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .ok()?
                    .as_millis();
                i64::try_from(now).ok()?.checked_add(delay)
            });
        attach_provider_restriction(
            &mut result,
            ProviderRestriction {
                kind,
                retry_after,
                code: Some(name.to_owned()),
                http_status: status,
            },
            policy,
        );
    }
    Some(result)
}
