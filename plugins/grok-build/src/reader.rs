use std::time::Duration;

use eliot_core::{
    Error, ErrorCode, FailureOrigin, ProviderRestriction, ProviderRestrictionKind, Result,
    SecretPolicy,
};
use eliot_plugin::{acp::probe, native_transport::NativeLaunch, quota, session};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::{LABEL, NAME, profile, settings};

/// Both reads use the installed agent, without a session or a prompt.
pub(crate) async fn read(snapshot: Value, billing: bool) -> Result<Value> {
    let mut env = session::target_environment(
        snapshot.get("target_environment"),
        snapshot.get("pass_env"),
        LABEL,
    )?;
    env.variables.extend(profile::environment(profile::home()?));
    let launch = NativeLaunch {
        program: session::required_native_cmd(&snapshot, "Grok Build reader requires cmd")?.into(),
        args: profile::agent_args(false)?,
        environment: env.variables,
        cwd: std::env::temp_dir(),
    };
    let until = Instant::now() + Duration::from_secs(30);
    let (mut reader, init) = probe::connect(launch, SecretPolicy::new(env.secrets), until).await?;
    let result = if billing {
        reader
            .call(&settings::load()?.billing_method, json!({}), until)
            .await
            .and_then(credits)
    } else {
        let state = init
            .meta
            .and_then(|mut meta| meta.remove("modelState"))
            .unwrap_or_default();
        models(&state)
    };
    let _ = reader.close(until).await;
    result
}

fn models(state: &Value) -> Result<Value> {
    let default = &state["currentModelId"];
    let models = state["availableModels"]
        .as_array()
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Grok Build did not return a model catalogue",
            )
        })?
        .iter()
        .filter_map(|model| {
            let id = model["modelId"].as_str()?;
            let meta = &model["_meta"];
            let efforts = meta["reasoningEfforts"].as_array().map(|options| {
                options
                    .iter()
                    .filter_map(|option| option["value"].as_str())
                    .collect::<Vec<_>>()
            });
            Some(json!({
                "id": id, "display_name": model["name"].as_str().unwrap_or(id),
                "default": default == id, "efforts": efforts,
                "default_effort": meta["reasoningEffort"].as_str(),
            }))
        })
        .collect::<Vec<_>>();
    Ok(json!({"models": models, "default": default}))
}

fn credits(reply: Value) -> Result<Value> {
    let config = &reply["config"];
    let period = &config["currentPeriod"];
    let label = match period["type"].as_str() {
        Some("USAGE_PERIOD_TYPE_WEEKLY") => "Weekly",
        Some("USAGE_PERIOD_TYPE_MONTHLY") => "Monthly",
        _ => "Credits",
    };
    let end = quota::reset(period.get("end"));
    let minutes = end
        .zip(quota::reset(period.get("start")))
        .map(|(end, start)| (end - start) / 60_000);
    let window = quota::window(label, config["creditUsagePercent"].as_f64(), end, minutes);
    quota::result(window.into_iter().collect(), "Grok Build billing")
}

pub(crate) fn prompt_failure(error: &Value, policy: &SecretPolicy) -> Option<Value> {
    use ProviderRestrictionKind::{Auth, Quota, RateLimit};

    let data = &error["data"];
    let status = data["http_status"]
        .as_u64()
        .and_then(|n| u16::try_from(n).ok());
    let kind = match (error["code"].as_i64(), status) {
        (Some(-32000), _) | (_, Some(401)) => Auth,
        (_, Some(402)) => Quota,
        (Some(-32003), _) | (_, Some(429)) => {
            // Grok wraps the same detail in {message, promptUsage} when usage is present.
            if data
                .as_str()
                .or_else(|| data["message"].as_str())
                .is_some_and(|detail| detail.contains("subscription:free-usage-exhausted"))
            {
                Quota
            } else {
                RateLimit
            }
        }
        _ => return None,
    };
    let mut fields = json!({});
    session::attach_provider_restriction(
        &mut fields,
        ProviderRestriction {
            kind,
            http_status: status,
            retry_after: None,
            code: None,
        },
        policy,
    );
    session::attach_failure_origin(
        &mut fields,
        NAME,
        FailureOrigin::Provider,
        "Grok Build ACP provider refusal",
        policy,
    );
    Some(fields)
}
