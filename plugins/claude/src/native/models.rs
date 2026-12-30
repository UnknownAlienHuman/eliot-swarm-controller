//! No-prompt metadata read over the Claude Code initialize control request.

use eliot_core::ErrorCode;
use std::{collections::HashSet, ffi::OsString, path::Path, time::Duration};

use eliot_core::{Error, Result, SecretPolicy};
use eliot_plugin::{
    native_transport::NativeLaunch,
    protocol::{ModelListParams, ModelListPart},
};
use serde_json::{Value, json};
use tokio::time::Instant;

use super::ClaudeProcess;

pub(crate) async fn read(raw: &Value, workspace: &Path) -> Result<Value> {
    let settings = crate::settings::load()?;
    let params: ModelListParams = serde_json::from_value(raw.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "Claude model.list params are invalid"))?;
    if params.part != ModelListPart::Models || params.profile["harness"].as_str() != Some("claude")
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Claude model.list requires a Claude models request",
        ));
    }
    let cmd = params.profile["cmd"]
        .as_str()
        .filter(|cmd| Path::new(cmd).is_absolute())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Claude model.list requires a frozen native cmd",
            )
        })?;
    // The daemon gates Claude reads on the canonical route and forwards the
    // exact private environment it verified.
    let mapped = eliot_plugin::session::target_environment(
        params.target_environment.as_ref(),
        params.profile.get("pass_env"),
        "Claude",
    )?;
    let mut variables = mapped.variables;
    variables.retain(|(name, _)| !name.eq_ignore_ascii_case(&settings.models.claudeai_mcp_env));
    variables.push((
        settings.models.claudeai_mcp_env.clone().into(),
        "false".into(),
    ));
    let policy = SecretPolicy::new(mapped.secrets);

    let mut native = ClaudeProcess::spawn(
        NativeLaunch {
            program: OsString::from(cmd),
            args: settings
                .models
                .args
                .iter()
                .map(|arg| OsString::from(arg.as_str()))
                .collect(),
            cwd: workspace.to_owned(),
            environment: variables,
        },
        policy,
    )
    .await
    .map_err(inventory_unavailable_if_not_dispatched)?;

    let reply = native
        .client()
        .control(
            "initialize",
            json!({}),
            Instant::now() + Duration::from_secs(settings.models.initialize_timeout_secs),
        )
        .await;
    native
        .terminate(
            true,
            Instant::now() + Duration::from_secs(settings.models.terminate_timeout_secs),
        )
        .await?;
    project_inventory(reply.map_err(inventory_unavailable_if_not_dispatched)?)
}

fn inventory_unavailable_if_not_dispatched(error: Error) -> Error {
    match error.code.as_str() {
        "native_spawn_refused" | "native_not_dispatched" => Error::new(
            ErrorCode::Unavailable,
            "Claude model.list could not dispatch the native inventory read",
        ),
        _ => error,
    }
}

fn project_inventory(reply: Value) -> Result<Value> {
    let inventory = reply["models"]
        .as_array()
        .filter(|items| !items.is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Unavailable,
                "Claude model.list received no native inventory",
            )
        })?;
    let mut models = Vec::new();
    let mut ids: HashSet<_> = inventory
        .iter()
        .filter_map(|entry| entry["value"].as_str())
        .collect();
    for model in inventory {
        let Some(id) = model["value"].as_str().filter(|id| !id.trim().is_empty()) else {
            continue;
        };
        models.push(json!({
            "id": id,
            "display_name": model["displayName"],
            "efforts": model["supportedEffortLevels"],
        }));
        if let Some(pin) = model["resolvedModel"]
            .as_str()
            .filter(|id| !id.trim().is_empty())
            && ids.insert(pin)
        {
            models.push(json!({
                "id": pin,
                "efforts": model["supportedEffortLevels"],
            }));
        }
    }
    if models.is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Claude model.list inventory contains no usable model ids",
        ));
    }
    // Initialize reports choices and capabilities, not whether inference is
    // currently entitled, and list order is not default-model evidence.
    Ok(json!({"models": models, "default": null}))
}

const CLAUDE_CATALOGUE_SOURCE: &str = "documented_alias";

pub(crate) fn documented_models() -> Vec<eliot_core::api::HarnessModelEntry> {
    // The catalogue is a settings read: it re-reads config.toml on every
    // call, so a model the owner adds under [harness.claude] appears in
    // the next listing without a restart. This call cannot fail; on a
    // broken override the original values keep working here and the
    // fallible reads report the bad key.
    let settings = crate::settings::load_or_defaults();
    let efforts = settings.dictionaries.efforts.clone();
    settings
        .models
        .documented_aliases
        .iter()
        .chain(settings.models.documented_ids.iter())
        .map(|id| eliot_core::api::HarnessModelEntry {
            id: id.clone(),
            display_name: None,
            default: false,
            efforts: Some(efforts.clone()),
            default_effort: None,
            source: Some(CLAUDE_CATALOGUE_SOURCE.to_owned()),
        })
        .collect()
}
