//! The Qwen Code description for the shared ACP driver.

use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::{
    acp::{
        InitializeResult,
        vendor::{AcpSettings, AcpVendor, BoxFuture, FutureExt},
    },
    native_transport::NativeLabels,
    protocol::NativeDeleteParams,
    session::required_native_cmd,
};
use serde_json::{Value, json};

pub(crate) static VENDOR: AcpVendor = AcpVendor {
    harness: "qwen-code",
    label: "Qwen Code",
    client_name: "eliot-qwen-code",
    labels: NativeLabels {
        short: "Qwen Code",
        server: "Qwen Code ACP server",
    },
    id_prefix: "qwen",
    effort_in_model_name: false,
    background_open_tools: false,
    text_quota_hint: None,
    runtime_quota: None,
    prompt_failure: |_, _| None,
    owner_rules_meta,
    plan: crate::profile::plan,
    resolve_configure_target: crate::profile::resolve_configure_target,
    model_list,
    native_delete,
    quota_read: None,
    inventory: None,
    hooks: None,
    settings: driver_settings,
};

fn driver_settings() -> Result<AcpSettings> {
    let settings = crate::settings::load()?;
    let protocol = settings.protocol;
    Ok(AcpSettings {
        effort_option: protocol.effort_option,
        always_checked_efforts: protocol.always_checked_efforts,
        compact_command: Some(protocol.compact_command),
        file_edit_tools: protocol.file_edit_tools,
        steer_mechanism: None,
        steer_turn_refusal: None,
    })
}

/// Owner rules reach Qwen Code as the first input, never as session `_meta`.
fn owner_rules_meta(_: &InitializeResult, _: Option<&str>) -> Result<Option<Value>> {
    Ok(None)
}

/// The model catalogue from `qwen/status/workspace/providers`: every
/// configured provider's advertised model ids, read without a session.
fn model_list(snapshot: Value) -> BoxFuture<'static, Result<Value>> {
    async move {
        let settings = crate::settings::load()?;
        let program = required_native_cmd(
            &snapshot,
            "Qwen Code model.list requires a frozen native cmd",
        )?;
        let program = std::path::PathBuf::from(program);
        let entry = crate::install::entry_for(&program).ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Qwen Code cli-entry.js beside the pinned runtime is unavailable",
            )
        })?;
        let env = eliot_plugin::acp::env::reader_environment(&snapshot)?;
        let profile = env.variables;
        let same = |a: &std::ffi::OsStr, b: &std::ffi::OsStr| {
            a.to_string_lossy()
                .eq_ignore_ascii_case(&b.to_string_lossy())
        };
        let mut environment: Vec<_> = crate::install::platform_environment()
            .into_iter()
            .filter(|(name, _)| !profile.iter().any(|(key, _)| same(key, name)))
            .collect();
        environment.extend(profile);
        let mut probe_args = vec![entry.into_os_string()];
        probe_args.extend(settings.models.args.iter().map(std::ffi::OsString::from));
        let launch = eliot_plugin::native_transport::NativeLaunch {
            program: program.into_os_string(),
            args: probe_args,
            environment,
            cwd: std::env::temp_dir(),
        };
        let until = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        let (mut reader, _) = eliot_plugin::acp::probe::connect(
            launch,
            eliot_core::SecretPolicy::new(env.secrets),
            until,
        )
        .await?;
        let providers = reader
            .call(&settings.models.method, json!({}), until)
            .await?;
        let _ = reader.close(until).await;
        let mut models = Vec::new();
        for provider in providers["providers"].as_array().into_iter().flatten() {
            for model in provider["models"].as_array().into_iter().flatten() {
                let Some(id) = model["modelId"].as_str().filter(|id| !id.trim().is_empty()) else {
                    continue;
                };
                let mut entry = json!({
                    "id": id,
                    "display_name": model["name"].as_str().unwrap_or(id),
                    "default": model["isCurrent"].as_bool().unwrap_or(false),
                });
                let effort = model["configOptions"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|option| option["id"] == settings.protocol.effort_option);
                if let Some(effort) = effort {
                    let values: Vec<&str> = effort["options"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|option| option["value"].as_str())
                        .collect();
                    entry["efforts"] = json!(values);
                    if let Some(current) = effort["currentValue"].as_str() {
                        entry["default_effort"] = json!(current);
                    }
                }
                models.push(entry);
            }
        }
        Ok(json!({
            "models": models,
            "default": providers["current"]["modelId"].as_str(),
        }))
    }
    .boxed()
}

/// Qwen Code deletes sessions only within the native project of the process
/// cwd; Swarm does not yet bind that, so cleanup leaves native sessions.
fn native_delete(_: NativeDeleteParams, _: String) -> BoxFuture<'static, Result<Value>> {
    async {
        Err(Error::new(
            ErrorCode::Unsupported,
            "Qwen Code native session delete is not supported",
        ))
    }
    .boxed()
}
