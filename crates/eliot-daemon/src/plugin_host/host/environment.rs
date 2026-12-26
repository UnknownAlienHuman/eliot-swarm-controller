use super::*;

/// Freeze known execution values once, from the exact environment sent to this
/// source. Do not infer secrets from variable names or reread mutable process env.
pub(super) fn source_secret_snapshot(
    profile: &Value,
    environment: &Value,
    mut known: Vec<String>,
) -> Arc<[String]> {
    if let Some(environment) = environment.as_object() {
        let api_key = profile["api_key_env"].as_str();
        for (name, value) in environment {
            if (eliot_plugin::session::is_secret_name(name)
                || eliot_plugin::session::is_passed_env(name, profile.get("pass_env"))
                || api_key.is_some_and(|key| {
                    name == key || (cfg!(windows) && name.eq_ignore_ascii_case(key))
                }))
                && let Some(value) = value.as_str()
            {
                known.push(value.to_owned());
            }
        }
    }
    known.into()
}

pub(super) fn metadata_secret_snapshot(
    profile: &Value,
    environment: &Value,
    known: Vec<String>,
) -> Arc<[String]> {
    let mut policy_profile = profile.clone();
    if let Some(names) = policy_profile
        .get_mut("pass_env")
        .and_then(Value::as_array_mut)
    {
        // Exclude contributions by NAME, never subtract a matching secret value.
        names.retain(|name| {
            name.as_str().is_none_or(|name| {
                !crate::config::frozen_store_selectors()
                    .any(|selector| crate::config::native_store_selector(name) == Some(selector))
                    && !crate::config::native_model_selector(profile, name)
                    && !environment
                        .as_object()
                        .into_iter()
                        .flatten()
                        .any(|(key, value)| {
                            (key == name || (cfg!(windows) && key.eq_ignore_ascii_case(name)))
                                && crate::config::native_provider_mode_flag(profile, name, value)
                        })
            })
        });
    }
    source_secret_snapshot(&policy_profile, environment, known)
}

/// Scope only the daemon data root to a probe or a plugin-owned skill lookup.
pub(super) fn data_root_only_mcp_environment(environment: &Value) -> Result<Value> {
    let root = environment
        .as_object()
        .and_then(|values| values.get("ELIOT_HOME"))
        .and_then(Value::as_str)
        .filter(|path| Path::new(path).is_absolute() && Path::new(path).is_dir())
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "managed MCP data root is unavailable"))?;
    let mut scoped = Map::new();
    insert_environment(&mut scoped, "ELIOT_HOME", root.to_owned());
    Ok(Value::Object(scoped))
}

pub(super) fn start_wire_profile(agent: &Agent) -> Value {
    let mut profile = agent.profile_snapshot.clone();
    if let Some(values) = profile.as_object_mut() {
        values.remove(crate::command_guard::SNAPSHOT_FIELD);
        values.remove("pass_agent_identity_to_shell");
    }
    profile
}

fn validate_managed_start_profile(agent: &Agent) -> Result<Map<String, Value>> {
    let refusal = |message: String| {
        Error::new(ErrorCode::ProfileError, message)
            .with_where("plugin_host.start.profile")
            .with_origin(
                eliot_core::FailureOrigin::Swarm,
                "local frozen profile validation",
            )
    };
    if agent
        .profile_snapshot
        .get("harness")
        .and_then(Value::as_str)
        != Some(agent.harness.as_str())
    {
        return Err(refusal(
            "retained profile does not match its Agent harness".to_owned(),
        ));
    }
    if HarnessCapabilities::of(&agent.harness).requires_pass_env
        && !agent
            .profile_snapshot
            .get("pass_env")
            .is_some_and(Value::is_array)
    {
        return Err(refusal(
            "frozen profile pass_env must be an array of names".to_owned(),
        ));
    }
    build_process_environment(&agent.profile_snapshot).map_err(|error| {
        if error.code == ErrorCode::Invalid {
            refusal(*error.message)
        } else {
            error
        }
    })
}

fn checkout_evidence_hook_command(executable: &Path) -> Result<String> {
    let path = crate::git_monitor::git_path_argument(executable)?;
    if path.bytes().all(|byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b':' | b'/' | b'.' | b'-' | b'_')
    }) {
        return Ok(path);
    }
    // Git uses a shell to invoke command strings with metacharacters.
    // On Unix quote only the exact executable, with no hook script;
    // Git forwards its phase and stdin unchanged. Windows workspace
    // sandboxing still requires the direct-invocation path above.
    #[cfg(windows)]
    return Err(Error::new(
        ErrorCode::NativeNotDispatched,
        "Eliot executable path cannot be invoked directly by the Git checkout hook",
    ));
    #[cfg(not(windows))]
    Ok(format!("'{}'", path.replace(char::from(39), "'\\''")))
}

pub(super) fn add_checkout_evidence_environment(
    environment: &mut Map<String, Value>,
    workspace: &str,
    start: &str,
) -> Result<()> {
    // Bind the daemon image, including staged updates. The existing named
    // hook lets Git pass its phase and transaction stdin to the Rust entrypoint.
    let executable = std::env::current_exe().map_err(|error| {
        Error::new(
            ErrorCode::NativeNotDispatched,
            format!("locate Eliot executable for Git checkout hook: {error}"),
        )
    })?;
    let hook = checkout_evidence_hook_command(&executable)?;
    let count = environment
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("GIT_CONFIG_COUNT"));
    let index = match count {
        Some((_, value)) => match value.as_str().and_then(|count| count.parse::<u16>().ok()) {
            Some(index) if index <= u16::MAX - 2 => index,
            _ => return Ok(()),
        },
        None => 0,
    };
    insert_environment(
        environment,
        "ELIOT_CHECKOUT_WORKTREE",
        eliot_core::display_path(workspace),
    );
    insert_environment(
        environment,
        "ELIOT_CHECKOUT_START",
        eliot_core::api::inference::sha256_hex(start.as_bytes()),
    );
    insert_environment(environment, "GIT_CONFIG_COUNT", (index + 2).to_string());
    for (offset, key, value) in [
        (
            0,
            "hook.swarm-checkout-evidence.event",
            "reference-transaction",
        ),
        (1, "hook.swarm-checkout-evidence.command", hook.as_str()),
    ] {
        let entry = index + offset;
        insert_environment(
            environment,
            &format!("GIT_CONFIG_KEY_{entry}"),
            key.to_owned(),
        );
        insert_environment(
            environment,
            &format!("GIT_CONFIG_VALUE_{entry}"),
            value.to_owned(),
        );
    }
    Ok(())
}

pub(super) fn build_target_environment(
    data_root: &Path,
    stand_store_root: Option<&Path>,
    agent: &Agent,
    agent_token: &str,
    command_capable: bool,
) -> Result<(Value, Value)> {
    let mut environment = validate_managed_start_profile(agent)?;
    let mut mcp_environment = Map::new();
    let home = data_root
        .to_str()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "data directory path is not UTF-8"))?;
    insert_environment(&mut mcp_environment, "ELIOT_HOME", home.to_owned());
    let scope_dir = eliot_client::normalize_identity_data_dir(data_root);
    let scope_dir = scope_dir
        .to_str()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "data directory path is not UTF-8"))?;
    insert_environment(
        &mut mcp_environment,
        eliot_client::AGENT_DATA_DIR_ENV,
        scope_dir.to_owned(),
    );
    insert_environment(&mut mcp_environment, "ELIOT_AGENT_ID", agent.id.clone());
    insert_environment(
        &mut mcp_environment,
        "ELIOT_AGENT_GENERATION",
        agent.generation.to_string(),
    );
    insert_environment(
        &mut mcp_environment,
        "ELIOT_AGENT_TOKEN",
        agent_token.to_owned(),
    );
    let pass_identity = agent
        .profile_snapshot
        .get("pass_agent_identity_to_shell")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    // Codex's app-server supplies its MCP identity from named environment
    // variables and filters those variables from its shell tools. Data-root
    // values stay in the separate MCP environment for every harness.
    if pass_identity || HarnessCapabilities::of(&agent.harness).agent_identity_env {
        insert_environment(&mut environment, "ELIOT_AGENT_ID", agent.id.clone());
        insert_environment(
            &mut environment,
            "ELIOT_AGENT_GENERATION",
            agent.generation.to_string(),
        );
        insert_environment(
            &mut environment,
            "ELIOT_AGENT_TOKEN",
            agent_token.to_owned(),
        );
    }
    if pass_identity {
        insert_environment(
            &mut environment,
            eliot_client::AGENT_DATA_SCOPE_ENV,
            eliot_client::identity_data_scope(data_root),
        );
    }
    if !pass_identity {
        insert_environment(
            &mut environment,
            eliot_client::SHELL_IDENTITY_DISABLED_ENV,
            "1".to_owned(),
        );
    }
    prepare_target_path(
        &mut environment,
        command_capable.then_some(agent.harness.as_str()),
    )?;
    crate::config::verify_stand_native_route(
        stand_store_root,
        &agent.harness,
        &agent.profile_snapshot,
        Some(&environment),
    )?;
    Ok((Value::Object(environment), Value::Object(mcp_environment)))
}

pub(super) fn prepare_target_path(
    environment: &mut Map<String, Value>,
    _command_harness: Option<&str>,
) -> Result<()> {
    let executable = std::env::current_exe().map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("locate Eliot executable: {error}"),
        )
    })?;
    let controller_dir = executable.parent().ok_or_else(|| {
        Error::new(
            ErrorCode::PlatformIo,
            "Eliot executable has no parent directory",
        )
    })?;
    // A staged update image is hash-named. Its directory need not contain
    // a bare `swarm`, and a later PATH entry can be an older CLI.
    if environment.contains_key(eliot_client::AGENT_DATA_SCOPE_ENV)
        && let Some(path) = executable.to_str()
    {
        insert_environment(
            environment,
            "ELIOT_SWARM_CLI",
            eliot_core::display_path(path),
        );
    }
    // Native shells split PATH without quote awareness (Windows PowerShell
    // ignores the quotes join_paths emits), so a separator in the controller
    // directory can never resolve bare `swarm`. Reject before native spawn
    // instead of silently resolving a legacy binary. DataRoot is unaffected:
    // only the controller parent actually placed in PATH is gated.
    #[cfg(windows)]
    let separator_present = controller_dir
        .as_os_str()
        .as_encoded_bytes()
        .contains(&b';');
    #[cfg(not(windows))]
    let separator_present = controller_dir
        .as_os_str()
        .as_encoded_bytes()
        .contains(&b':');
    if separator_present {
        // Pre-effect gate (before instance/monitoring/spawn): native I/O
        // provably did not start, so the existing classifier settles Rejected.
        return Err(Error::new(
            ErrorCode::NativeNotDispatched,
            "controller directory path cannot be represented in native PATH",
        ));
    }
    #[cfg(windows)]
    let existing_path = environment
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("PATH"))
        .and_then(|(_, value)| value.as_str());
    #[cfg(not(windows))]
    let existing_path = environment.get("PATH").and_then(Value::as_str);
    let mut entries = vec![controller_dir.to_owned()];
    if let Some(existing) = existing_path.filter(|path| !path.is_empty()) {
        entries.extend(std::env::split_paths(existing));
    }
    let path = std::env::join_paths(entries).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "controller directory path cannot be represented in PATH",
        )
    })?;
    #[cfg(windows)]
    let path = if let Some(harness) = _command_harness {
        eliot_plugin::install::windows_command_path(
            &path,
            HarnessCapabilities::of(harness).windows_powershell_custody,
        )?
    } else {
        path
    };
    let path_value = path.into_string().map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "managed target PATH is not valid Unicode",
        )
    })?;
    insert_environment(environment, "PATH", path_value);
    Ok(())
}

pub(super) fn apply_runtime_environment(
    environment: &mut Map<String, Value>,
    workspace: &Path,
    temp: Option<&str>,
) {
    crate::update_backup::apply_runtime_temp_environment(environment, temp);
    // Native launchers can clear the plugin environment. Put the workspace
    // default in the harness environment, preserving any profile override.
    const TARGET: &str = "CARGO_TARGET_DIR";
    if !environment
        .keys()
        .any(|name| crate::config::env_name_matches(name, TARGET))
    {
        let target = workspace.join("target");
        insert_environment(environment, TARGET, target.to_string_lossy().into_owned());
    }
}
