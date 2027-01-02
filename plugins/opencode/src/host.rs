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
    acp::vendor::{self, AcpSettings, AcpVendor, ConfigureTarget, Extensions},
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
    effort_in_model_name: false,
    background_open_tools: false,
    text_quota_hint: None,
    runtime_quota: None,
    inventory: Some(|_| {
        let settings = crate::settings::load()?;
        Ok((settings.launch.args, settings.archive.native_scope_prefix))
    }),
    prompt_failure,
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
    settings: driver_settings,
};

fn driver_settings() -> Result<AcpSettings> {
    let settings = crate::settings::load()?;
    let protocol = settings.protocol;
    Ok(AcpSettings {
        effort_option: settings.launch.effort_option,
        always_checked_efforts: protocol.always_checked_efforts,
        compact_command: Some(protocol.compact_command),
        file_edit_tools: protocol.file_edit_tools,
        steer_mechanism: Some(eliot_plugin::acp::vendor::Steer::standard(
            protocol.steer_mechanism,
        )),
        steer_turn_refusal: None,
    })
}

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
    child_update: |update| {
        update["_meta"][crate::settings::load_or_defaults()
            .protocol
            .child_session_meta
            .as_str()]
        .is_object()
    },
    manual_compaction: |update| {
        let marker = update["_meta"].get(
            crate::settings::load_or_defaults()
                .protocol
                .compaction_meta
                .as_str(),
        )?;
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
        let settings = crate::settings::load_or_defaults();
        let retry = update["_meta"]
            .get(settings.protocol.retry_meta.as_str())?
            .as_object()?;
        let error = retry.get("error")?;
        let text = error["message"].as_str().unwrap_or_default();
        let limit = eliot_core::api::AGENT_NOTICE_MESSAGE_CHARS;
        let message = Some(policy.redact_bounded(text, limit));
        Some(json!(eliot_core::api::NativeNotice {
            turn_id: turn.into(),
            kind: eliot_core::api::NativeNoticeKind::Retrying,
            provider_kind: match error["type"].as_str() {
                Some(value) if value == settings.protocol.provider_rate_limit => {
                    Some(ProviderRestrictionKind::RateLimit)
                }
                Some(value)
                    if settings
                        .protocol
                        .provider_quota_names
                        .iter()
                        .any(|name| name == value) =>
                {
                    Some(ProviderRestrictionKind::Quota)
                }
                _ => None,
            },
            message: message.filter(|s| !s.trim().is_empty()),
            truncated: text.len() > limit,
        }))
    },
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

fn prompt_failure(error: &Value, policy: &SecretPolicy) -> Option<Value> {
    use ProviderRestrictionKind::{Auth, Quota, RateLimit};
    let settings = crate::settings::load_or_defaults();
    let proto = &settings.protocol;
    let data = &error["data"];
    let auth_name: &str = &proto.provider_auth;
    let name = if error["code"] == proto.auth_error_code {
        auth_name
    } else {
        data["errorName"].as_str()?
    };
    if !name.starts_with(proto.provider_prefix.as_str()) && data["service"] != proto.session_service
    {
        return None;
    }
    let status = data["status"].as_u64().and_then(|n| u16::try_from(n).ok());
    let kind = if name == proto.provider_auth {
        Some(Auth)
    } else if name == proto.provider_rate_limit {
        Some(RateLimit)
    } else if proto.provider_quota_names.iter().any(|known| known == name) {
        Some(Quota)
    } else {
        None
    };
    let origin = if kind.is_some()
        || name.starts_with(proto.provider_prefix.as_str())
            && status.is_some_and(|s| (400..600).contains(&s))
    {
        FailureOrigin::Provider
    } else if name == proto.provider_transport || name == proto.provider_timeout {
        FailureOrigin::Environment
    } else {
        FailureOrigin::Harness
    };
    let mut result = json!({});
    // Only the session model resolver's refusal is evidence for unused
    // launch cleanup. Other no-route failures can occur after setup.
    if error["code"] == proto.session_error_code
        && data["service"] == proto.session_service
        && name == proto.provider_no_route
        && error["message"]
            .as_str()
            .is_some_and(|text| text.starts_with(proto.model_unavailable_prefix.as_str()))
    {
        result["model_unavailable"] = json!(true);
    }
    attach_native_error_with_code(&mut result, error["message"].as_str(), Some(name), policy);
    attach_failure_origin(
        &mut result,
        &crate::settings::load_or_defaults().auth.integration,
        origin,
        "OpenCode ACP prompt error",
        policy,
    );
    if let Some(kind) = kind {
        let retry_after = data[proto.retry_after_field.as_str()]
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
