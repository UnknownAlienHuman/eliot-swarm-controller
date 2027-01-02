//! The Antigravity description for the shared ACP driver.

use eliot_core::{Error, ErrorCode, Result, TurnOutcome};
use eliot_plugin::{
    acp::{
        InitializeResult,
        vendor::{
            AcpPlan, AcpSettings, AcpVendor, BoxFuture, Checkpoints, ConfigureTarget, FutureExt,
            HookStop, HookVendor, PlanInput, RuntimeQuota,
        },
    },
    native_transport::{NativeLabels, NativeLaunch},
    protocol::NativeDeleteParams,
    session::required_native_cmd,
};
use serde_json::{Value, json};
use tokio::time::Instant;

pub(crate) static VENDOR: AcpVendor = AcpVendor {
    harness: "antigravity",
    label: "Antigravity",
    client_name: "eliot-antigravity",
    labels: NativeLabels {
        short: "Antigravity",
        server: "Antigravity ACP server",
    },
    id_prefix: "agy",
    effort_in_model_name: true,
    background_open_tools: true,
    text_quota_hint: Some(quota_warning_hint),
    runtime_quota: Some(runtime_quota),
    prompt_failure: |_, _| None,
    owner_rules_meta: owner_rules_session_meta,
    plan,
    resolve_configure_target,
    model_list,
    inventory: Some(|env| {
        let launch = crate::settings::load()?.launch;
        let scope = crate::profile::config_scope(&env.variables, &launch)?;
        Ok((launch.args, scope))
    }),
    native_delete,
    quota_read: Some(quota_read),
    hooks: Some(HookVendor {
        checkpoints,
        stage: crate::hook_config::stage,
        stop: |input, policy| {
            let reason = input
                .termination_reason
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("unknown");
            let native_status = policy.redact_bounded(reason, 64);
            let error = input
                .error
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| json!({"message":policy.redact_bounded(s,2048),"truncated":s.len()>2048}));
            HookStop {
                outcome: stop_outcome(&native_status, error.is_some()),
                native_status,
                error,
            }
        },
    }),
    settings: driver_settings,
};

fn driver_settings() -> Result<AcpSettings> {
    let settings = crate::settings::load()?;
    let protocol = settings.protocol;
    Ok(AcpSettings {
        effort_option: settings.launch.thought_level_option,
        always_checked_efforts: protocol.always_checked_efforts,
        compact_command: Some(protocol.compact_command),
        file_edit_tools: protocol.file_edit_tools,
        steer_mechanism: Some(eliot_plugin::acp::vendor::Steer::standard(
            protocol.steer_mechanism,
        )),
        steer_turn_refusal: Some(protocol.steer_turn_refusal),
    })
}

fn checkpoints(path: &std::path::Path, first_step: u64) -> Option<Checkpoints> {
    use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};

    // PreInvocation runs before agy writes the checkpoint. Read only the
    // rows appended between invocations, including the final batch at Stop.
    let mut file = std::fs::File::open(path).ok()?;
    file.seek(SeekFrom::End(0)).ok()?;
    let mut reader = BufReader::new(file);
    let protocol = crate::settings::load_or_defaults().protocol;
    Some(Box::new(move || {
        reader
            .by_ref()
            .lines()
            .map_while(std::io::Result::ok)
            .filter_map(|line| {
                let row: Value = serde_json::from_str(&line).ok()?;
                let step = row["step_index"].as_u64()?;
                (step >= first_step
                    && row["source"] == protocol.checkpoint_source
                    && row["type"] == protocol.checkpoint_type
                    && row["status"] == protocol.checkpoint_status)
                    .then_some(step)
            })
            .collect()
    }))
}

/// agy 1.5.10 emits this complete assistant warning before `end_turn`, with
/// no structured quota error. Match the whole assembled answer only; never
/// search arbitrary model prose for this phrase.
fn quota_warning_hint(text: &str) -> Option<Value> {
    let protocol = crate::settings::load_or_defaults().protocol;
    let text = text.trim();
    let text = text
        .strip_prefix(&protocol.quota_warning_prefix)
        .unwrap_or(text);
    let suffix = text
        .strip_prefix(&protocol.quota_individual_text)
        .or_else(|| text.strip_prefix(&protocol.quota_third_party_text))?;
    let mut hint = json!({
        "kind": "quota_exhausted",
        "source": "text_warning",
    });
    if !suffix.is_empty() {
        let duration = suffix
            .strip_prefix(&protocol.quota_resets_prefix)?
            .strip_suffix('.')?;
        if let Some(delay) = reset_delay_ms(duration) {
            hint["retry_after_ms"] = json!(delay);
        }
    }
    Some(hint)
}

/// Parse the warning's restricted h/m/s duration form. Whitespace may
/// separate components; unit order and all other syntax stay exact.
fn reset_delay_ms(mut text: &str) -> Option<i64> {
    let mut delay = 0_i64;
    let mut found = false;
    for (unit, scale) in [('h', 3_600_000_i64), ('m', 60_000), ('s', 1_000)] {
        if let Some((number, rest)) = text.split_once(unit) {
            if number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            delay = delay.checked_add(number.parse::<i64>().ok()?.checked_mul(scale)?)?;
            text = rest.trim_start();
            found = true;
        }
    }
    (found && text.is_empty()).then_some(delay)
}

fn stop_outcome(reason: &str, has_error: bool) -> TurnOutcome {
    if has_error {
        return TurnOutcome::Failure;
    }
    let protocol = crate::settings::load_or_defaults().protocol;
    let reason = reason.to_ascii_uppercase();
    if protocol.stop_success_reasons.contains(&reason) {
        TurnOutcome::Success
    } else if !protocol.stop_interrupted_reasons.contains(&reason)
        && protocol.stop_failure_reasons.contains(&reason)
    {
        TurnOutcome::Failure
    } else {
        TurnOutcome::Interrupted
    }
}

/// Configured Swarm owner rules are distinct from Antigravity's native
/// workspace and user instruction files. Send only the frozen configured
/// text, and only through the exact extension value advertised by initialize.
fn owner_rules_session_meta(
    init: &InitializeResult,
    owner_rules: Option<&str>,
) -> Result<Option<Value>> {
    let Some(owner_rules) = owner_rules else {
        return Ok(None);
    };
    let protocol = crate::settings::load_or_defaults().protocol;
    if init
        .agent_capabilities
        .pointer(&protocol.owner_rules_pointer)
        != Some(&Value::Bool(true))
    {
        return Err(Error::new(
            ErrorCode::OwnerRulesUnavailable,
            "Antigravity did not advertise its system prompt append extension",
        ));
    }
    Ok(Some(json!({
        protocol.owner_rules_root.clone(): {
            protocol.owner_rules_section.clone(): {protocol.owner_rules_leaf.clone(): owner_rules}
        }
    })))
}

fn plan(input: PlanInput<'_>) -> Result<Box<dyn AcpPlan>> {
    Ok(Box::new(crate::profile::Plan::build(&input)?))
}

fn resolve_configure_target(
    args: &Value,
    current_base: &str,
    current_level: Option<&str>,
) -> Result<ConfigureTarget> {
    crate::profile::resolve_configure_target(args, current_base, current_level)
}

/// Read-only native model catalogue: the frozen snapshot `cmd` with exact
/// argv `models`, bounded by the settings models timeout and the
/// output cap, with the launch path's environment construction. `agy models`
/// names no default, so `default` stays null.
fn model_list(snapshot: Value) -> BoxFuture<'static, Result<Value>> {
    async move {
        let program = required_native_cmd(
            &snapshot,
            "Antigravity model.list requires a frozen native cmd",
        )?;
        let environment = eliot_plugin::acp::env::reader_environment(&snapshot)?;
        // The catalogue errors are static typed strings (stderr is discarded),
        // so there is no native text to redact.
        let timeout = std::time::Duration::from_secs(crate::settings::load()?.models.timeout_secs);
        let models = crate::native::run_models(
            std::ffi::OsStr::new(program),
            &environment.variables,
            Instant::now() + timeout,
        )
        .await?;
        Ok(json!({"models": models, "default": Value::Null}))
    }
    .boxed()
}

/// Delete one retained conversation through `agy conversations clean`. A
/// missing conversation counts as deleted so cleanup replays stay idempotent.
fn native_delete(
    params: NativeDeleteParams,
    credential: String,
) -> BoxFuture<'static, Result<Value>> {
    async move {
        if params.native_scope.as_deref().is_some_and(|scope| {
            scope.contains(
                crate::settings::load_or_defaults()
                    .launch
                    .isolated_scope_marker
                    .as_str(),
            )
        }) {
            // Isolated sessions live in a Swarm-managed `--gemini-dir` the
            // conversations CLI cannot address (no dir flag, home-scoped
            // store). Refuse before any native effect; the isolated data stays
            // resumable until instance reaping removes its directory.
            return Err(Error::new(
                ErrorCode::NativeDeleteRefused,
                "Antigravity session lives in an isolated store outside the shared conversations",
            ));
        }
        let program = required_native_cmd(
            &params.profile,
            "Antigravity native.delete requires a frozen native cmd",
        )?;
        let environment = eliot_plugin::acp::env::reader_environment(&params.profile)?;
        let timeout = std::time::Duration::from_secs(crate::settings::load()?.delete.timeout_secs);
        crate::native::run_conversation_clean(
            std::ffi::OsStr::new(program),
            &environment.variables,
            &params.native_ref,
            std::slice::from_ref(&credential),
            Instant::now() + timeout,
        )
        .await?;
        Ok(json!({"deleted": true}))
    }
    .boxed()
}

fn quota_read(raw: Value) -> BoxFuture<'static, Result<Value>> {
    async move { crate::install::quota_read(&raw).await }.boxed()
}

fn runtime_quota(launch: &NativeLaunch) -> Option<Box<dyn RuntimeQuota>> {
    crate::install::RuntimeQuotaReader::for_launch(launch)
        .map(|reader| Box::new(reader) as Box<dyn RuntimeQuota>)
}

impl RuntimeQuota for crate::install::RuntimeQuotaReader {
    fn confirm_exhaustion<'a>(
        &'a self,
        model: &'a str,
    ) -> BoxFuture<'a, Option<eliot_core::ProviderRestriction>> {
        crate::install::RuntimeQuotaReader::confirm_exhaustion(self, model).boxed()
    }
}

#[cfg(test)]
mod owner_rules_extension_tests {
    use super::*;

    #[test]
    fn append_requires_the_native_boolean_opt_in() {
        let mut init = InitializeResult {
            protocol_version: 1,
            agent_capabilities: json!({}),
            agent_info: None,
        };
        assert_eq!(owner_rules_session_meta(&init, None).unwrap(), None);
        assert_eq!(
            owner_rules_session_meta(&init, Some("fixture rules"))
                .unwrap_err()
                .code,
            ErrorCode::OwnerRulesUnavailable,
        );
        for invalid in [json!(false), json!("true")] {
            init.agent_capabilities =
                json!({"_meta":{"antigravity":{"systemPrompt":{"append":invalid}}}});
            assert_eq!(
                owner_rules_session_meta(&init, Some("fixture rules"))
                    .unwrap_err()
                    .code,
                ErrorCode::OwnerRulesUnavailable,
            );
        }
        init.agent_capabilities = json!({"_meta":{"antigravity":{"systemPrompt":{"append":true}}}});
        assert_eq!(
            owner_rules_session_meta(&init, Some("fixture rules")).unwrap(),
            Some(json!({"antigravity":{"systemPrompt":{"append":"fixture rules"}}})),
        );
    }
}

#[cfg(test)]
mod native_exit_config_tests {
    use crate::hook_config::{HookConfigGuard, OwnedHookConfig};
    use eliot_plugin::acp::vendor::OwnedNativeConfig;
    use std::{fs, path::PathBuf};

    #[test]
    fn owned_configs_follow_confirmed_exit_without_touching_retained_content() {
        struct Scratch(PathBuf);
        impl Drop for Scratch {
            fn drop(&mut self) {
                let mcp_file = crate::settings::defaults().files.mcp_config_file;
                for path in [
                    self.0.join("hooks").join("hook.json"),
                    self.0.join("mcp").join("config").join(mcp_file),
                    self.0.join("mcp").join("retained.json"),
                ] {
                    let _ = fs::remove_file(path);
                }
                for dir in ["hooks", "mcp/config", "mcp"] {
                    let _ = fs::remove_dir(self.0.join(dir));
                }
                let _ = fs::remove_dir(&self.0);
            }
        }

        let path =
            std::env::temp_dir().join(format!("swarm-exit-config-{}", ulid::Ulid::generate()));
        fs::create_dir(&path).unwrap();
        let root = Scratch(path);
        let hooks_root = root.0.join("hooks");
        let mcp_root = root.0.join("mcp");
        let hook_file = hooks_root.join("hook.json");
        let mcp_dir = mcp_root.join("config");
        let mcp_file = mcp_dir.join(crate::settings::defaults().files.mcp_config_file);
        let retained = mcp_root.join("retained.json");
        fs::create_dir(&hooks_root).unwrap();
        fs::create_dir_all(&mcp_dir).unwrap();
        for path in [&hook_file, &mcp_file, &retained] {
            fs::write(path, b"{}").unwrap();
        }
        let hooks = || -> Box<dyn OwnedNativeConfig> {
            Box::new(HookConfigGuard(Some(OwnedHookConfig {
                path: hook_file.clone(),
                root: hooks_root.clone(),
                remove_agents_dir: false,
                remove_root: true,
                skill_files: vec![],
                skill_dirs: vec![],
            })))
        };
        let mcp = || -> Box<dyn OwnedNativeConfig> {
            Box::new(crate::mcp::owned_config_fixture(mcp_root.clone()))
        };

        hooks().release(false);
        mcp().release(false);
        assert!(hook_file.is_file() && mcp_file.is_file());
        hooks().release(true);
        mcp().release(true);
        assert!(!hook_file.exists() && !mcp_file.exists());
        assert_eq!(fs::read(retained).unwrap(), b"{}");
    }
}
