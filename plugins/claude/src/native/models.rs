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
    variables.retain(|(name, _)| !name.eq_ignore_ascii_case("ENABLE_CLAUDEAI_MCP_SERVERS"));
    variables.push(("ENABLE_CLAUDEAI_MCP_SERVERS".into(), "false".into()));
    let policy = SecretPolicy::new(mapped.secrets);

    let args = [
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--no-session-persistence",
        "--safe-mode",
        "--tools",
        "",
        "--strict-mcp-config",
        "--mcp-config",
        r#"{"mcpServers":{}}"#,
    ];
    let mut native = ClaudeProcess::spawn(
        NativeLaunch {
            program: OsString::from(cmd),
            args: args.into_iter().map(OsString::from).collect(),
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
            Instant::now() + Duration::from_secs(12),
        )
        .await;
    native
        .terminate(true, Instant::now() + Duration::from_secs(3))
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

const CLAUDE_DOCUMENTED_ALIASES: &[&str] = &[
    "best",
    "fable",
    "sonnet",
    "opus",
    "haiku",
    "sonnet[1m]",
    "opus[1m]",
    "opusplan",
    "opusplan[1m]",
];

const CLAUDE_DOCUMENTED_MODEL_IDS: &[&str] = &[
    "claude-fable-5-2",
    "claude-fable-5-1",
    "claude-fable-5",
    "claude-opus-5-5",
    "claude-opus-5",
    "claude-opus-4-8",
    "claude-opus-4-8[1m]",
    "claude-opus-4-6",
    "claude-opus-4-6[1m]",
    "claude-opus-4-1",
    "claude-sonnet-5",
    "claude-sonnet-4-6",
    "claude-sonnet-4-6[1m]",
    "claude-sonnet-4-5",
    "claude-sonnet-4-5-20250929",
    "claude-haiku-5-5",
    "claude-haiku-4-5",
];

pub(crate) fn documented_models() -> Vec<eliot_core::api::HarnessModelEntry> {
    let efforts: Vec<String> = crate::CLAUDE_EFFORT_LEVELS
        .iter()
        .map(|effort| (*effort).to_owned())
        .collect();
    CLAUDE_DOCUMENTED_ALIASES
        .iter()
        .chain(CLAUDE_DOCUMENTED_MODEL_IDS.iter())
        .map(|id| eliot_core::api::HarnessModelEntry {
            id: (*id).to_owned(),
            display_name: None,
            default: false,
            efforts: Some(efforts.clone()),
            default_effort: None,
            source: Some(CLAUDE_CATALOGUE_SOURCE.to_owned()),
        })
        .collect()
}
