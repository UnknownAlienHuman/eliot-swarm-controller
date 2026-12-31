use super::*;
use crate::owner_scan;
use eliot_core::{InjectPoint, McpPolicy, SecretPolicy};
use eliot_plugin::{
    native_cli::{WORKER_SWARM_MCP_SERVER_NAME, unique_environment_value},
    native_transport::NativeLaunch,
    skill,
};
use std::{ffi::OsString, path::PathBuf};

pub(super) struct Launch {
    pub native: NativeLaunch,
    pub policy: SecretPolicy,
    pub config: Option<ClaudeMcpConfigFile>,
    pub scope: String,
    pub id: String,
    pub resume: bool,
    pub requested: session::StartRequestedPlan,
    pub skill: PathBuf,
}

pub(super) fn prepare(
    init: &InitializeParams,
    params: &AgentStartParams,
    task: Option<&TaskAttemptStartParams>,
    validate_only: bool,
) -> Result<Launch> {
    let settings = crate::settings::load()?;
    let resume = match task {
        Some(task) => session::task_resume_subject(task),
        None => session::ensure_no_start_input(params, "Claude")
            .and_then(|()| session::agent_resume_subject(params, "Claude"))?,
    };
    let profile = session::frozen_start_profile(params, "Claude", "claude")?;
    let workspace = session::frozen_start_workspace(params, "Claude")?;
    let program = session::frozen_start_program(profile, "Claude")?;
    let session::FrozenLaunchModel { model, effort } =
        session::FrozenLaunchModel::read(profile, params.model_override.as_deref(), "Claude")?;
    let mode = session::optional_profile_text(profile, "permission_mode", "Claude")?;
    let policy = McpPolicy::parse_snapshot(profile)?;
    let allow = eliot_core::parse_snapshot_allow_list(profile)?;
    let session::TargetEnvironment {
        variables: mut environment,
        mut secrets,
    } = session::target_environment(
        params.target_environment.as_ref(),
        profile.get("pass_env"),
        "Claude",
    )?;
    let env = |key: &str| {
        environment
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(key))
            .and_then(|(_, value)| value.to_str())
    };
    let config_dir = env(&settings.files.config_dir_env);
    let scope = crate::history::claude_scope(config_dir);
    if resume
        .as_ref()
        .is_some_and(|subject| subject.native_scope != scope)
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Claude resume belongs to another configuration",
        ));
    }
    if let Some(level) = &effort
        && env(&settings.launch.effort_env).is_some_and(|v| !v.is_empty() && v != level)
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            format!(
                "Claude effort conflicts with {}",
                settings.launch.effort_env
            ),
        ));
    }
    let swarm_binary = std::env::current_exe()
        .map_err(|_| Error::new(ErrorCode::PlatformIo, "Cannot locate Eliot executable"))?;
    let hostname = eliot_core::parse_snapshot_cloud_hostname(profile);
    let mut args: Vec<OsString> = settings
        .launch
        .args
        .iter()
        .map(|arg| OsString::from(arg.as_str()))
        .collect();
    if policy == McpPolicy::Minimal {
        args.push(settings.launch.strict_mcp_flag.clone().into());
    } else {
        if !allow.is_empty() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Claude mcp_allow requires minimal MCP",
            ));
        }
        if let Some(host) = &hostname {
            let denied = json!({"deniedMcpServers":[{"serverUrl":format!("*://{host}:*/*")}]});
            args.extend([
                settings.launch.settings_flag.clone().into(),
                denied.to_string().into(),
            ]);
        }
    }
    let allowed = owner_scan::select(
        &workspace,
        config_dir,
        env(&settings.models.claudeai_mcp_env),
        &swarm_binary,
        hostname.as_deref(),
        (policy == McpPolicy::Minimal).then_some(allow.as_slice()),
    )?;
    let url = params.agent_mcp_url.as_deref().filter(|_| {
        task.is_none()
            && !["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"]
                .iter()
                .any(|key| env(key).is_some_and(|v| !v.is_empty()))
            && owner_scan::agent_http_allowed(&workspace, config_dir)
    });
    let (mcp_environment, data_root) = if let Some(task) = task {
        environment.push((
            settings.launch.disable_background_tasks_env.clone().into(),
            settings
                .launch
                .disable_background_tasks_value
                .clone()
                .into(),
        ));
        secrets.push(task.task_credential.clone());
        let identity = vec![
            (
                "ELIOT_TASK_CREDENTIAL".into(),
                task.task_credential.as_str().into(),
            ),
            (
                "ELIOT_TASK_DATA_SCOPE".into(),
                task.task_data_scope.as_str().into(),
            ),
        ];
        environment.push(("ELIOT_SHELL_IDENTITY_DISABLED".into(), "1".into()));
        if profile
            .get("pass_agent_identity_to_shell")
            .and_then(Value::as_bool)
            != Some(false)
        {
            environment.extend_from_slice(&identity);
            environment.push(("ELIOT_HOME".into(), task.task_data_root.as_str().into()));
        }
        (identity, PathBuf::from(&task.task_data_root))
    } else {
        let mcp_environment = session::agent_mcp_environment(
            params.mcp_environment.as_ref(),
            &params.agent_id,
            params.generation,
            "Claude",
        )?;
        secrets.extend(mcp_environment.secrets.iter().cloned());
        let data_root = PathBuf::from(
            unique_environment_value(&mcp_environment.variables, "ELIOT_HOME")
                .expect("agent_mcp_environment supplies the data root"),
        );
        (mcp_environment.variables, data_root)
    };
    let token = unique_environment_value(
        &mcp_environment,
        if task.is_some() {
            "ELIOT_TASK_CREDENTIAL"
        } else {
            "ELIOT_AGENT_TOKEN"
        },
    )
    .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "Claude MCP credential missing"))?;
    environment.push((settings.env.mcp_token.clone().into(), token.to_owned()));
    environment.extend(
        allowed
            .environment
            .into_iter()
            .map(|(k, v)| (k.into(), v.into())),
    );
    secrets.extend(allowed.secrets);
    secrets.push(init.credential.clone());
    let instance = Path::new(&init.instance_dir);
    let config = if validate_only {
        None
    } else {
        let file = ClaudeMcpConfigFile::create(
            instance,
            &swarm_binary,
            &data_root,
            &mcp_environment,
            url,
            task.is_some(),
            allowed.servers,
        )?;
        args.extend([
            settings.launch.mcp_config_flag.clone().into(),
            file.path().into(),
        ]);
        if let Some(rules) = &params.owner_rules {
            let path = file.owner_rules_path();
            std::fs::write(&path, rules).map_err(|_| {
                Error::new(ErrorCode::PlatformIo, "Cannot write Claude owner rules")
            })?;
            args.extend([
                settings.launch.append_system_prompt_flag.clone().into(),
                path.into(),
            ]);
        }
        Some(file)
    };
    let id = resume
        .as_ref()
        .map(|r| r.native_ref.clone())
        .unwrap_or_else(new_uuid);
    args.push(
        if resume.is_some() {
            settings.launch.resume_flag.clone()
        } else {
            settings.launch.session_id_flag.clone()
        }
        .into(),
    );
    args.push((&id).into());
    for (flag, value) in [
        (&settings.launch.model_flag, &model),
        (&settings.launch.effort_flag, &effort),
        (&settings.launch.permission_mode_flag, &mode),
    ] {
        if let Some(value) = value {
            args.extend([OsString::from(flag.as_str()), value.into()]);
        }
    }
    let mut deny: Vec<&str> = Vec::new();
    if profile.get("native_subagents").and_then(Value::as_str) != Some("allow") {
        deny.push(&settings.launch.subagent_tool);
    }
    if task.is_some() {
        deny.extend(settings.launch.task_deny_tools.iter().map(String::as_str));
        args.push(settings.launch.allowed_tools_flag.clone().into());
        for tool in ["swarm_run", "swarm_search", "swarm_read"] {
            args.push(format!("mcp__{WORKER_SWARM_MCP_SERVER_NAME}__{tool}").into());
        }
    }
    if !deny.is_empty() {
        args.extend([
            settings.launch.disallowed_tools_flag.clone().into(),
            deny.join(",").into(),
        ]);
    }
    let skill = skill::skill_root(&data_root);
    if !validate_only && !skill.is_dir() {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "Claude skill root is unavailable",
        ));
    }
    args.extend([
        settings.launch.plugin_dir_flag.clone().into(),
        skill.clone().into(),
    ]);
    let requested = session::StartRequestedPlan {
        model,
        effort,
        cwd: workspace.to_string_lossy().into_owned(),
        permission_mode: Some(mode),
        mcp_policy: Some(policy.as_str().into()),
        mcp_allow: Some(allow),
        ..Default::default()
    };
    Ok(Launch {
        native: NativeLaunch {
            program,
            args,
            cwd: workspace,
            environment,
        },
        policy: SecretPolicy::new(secrets),
        config,
        scope,
        id,
        resume: resume.is_some(),
        requested,
        skill,
    })
}

pub(super) async fn initialize(
    events: &mut Events,
    requested: &session::StartRequestedPlan,
    resume: bool,
) -> Result<Value> {
    let settings = crate::settings::load_or_defaults();
    let hooks = &settings.hooks;
    let callback = json!([{"hookCallbackIds":["tool"],"timeout":hooks.callback_timeout_secs}]);
    let request = if events.task.is_some() {
        json!({})
    } else {
        let mut map = serde_json::Map::new();
        map.insert(hooks.pre_tool_use_event.clone(), callback.clone());
        map.insert(hooks.post_tool_use_event.clone(), callback.clone());
        map.insert(hooks.post_tool_use_failure_event.clone(), callback);
        json!({"hooks": map})
    };
    let mut init = events
        .client
        .control("initialize", request, deadline())
        .await?;
    if events.task.is_none() && init["hooks_applied"] != true {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Claude did not install tool callbacks",
        ));
    }
    let mut mode = init["current_permission_mode"].take();
    if resume {
        if let Some(model) = &requested.model {
            events
                .client
                .control("set_model", json!({"model":model}), deadline())
                .await?;
        }
        if let Some(Some(mode_name)) = &requested.permission_mode {
            let wanted = if mode_name == &settings.protocol.manual_permission_mode {
                settings.protocol.default_permission_mode.as_str()
            } else {
                mode_name.as_str()
            };
            if mode.as_str() != Some(wanted) {
                mode = events
                    .client
                    .control("set_permission_mode", json!({"mode":wanted}), deadline())
                    .await?["mode"]
                    .take();
            }
        }
    }
    events.models = init["models"].take();
    events.auto_mode = mode.as_str() == Some(settings.protocol.auto_permission_mode.as_str());
    Ok(session::start_effective_readback(
        session::StartEffectiveReadback {
            mcp_servers: Some((Value::Null, false)),
            mcp_policy: requested.mcp_policy.clone(),
            catalogue_omits_model: requested
                .model
                .as_ref()
                .is_some_and(|id| events.model(id).is_none()),
            context_points: vec![InjectPoint::NextInput, InjectPoint::TurnSafePoint],
            steer_delivery: Some(InjectPoint::TurnSafePoint),
            extra: vec![
                ("permission_mode".into(), mode),
                ("session_state".into(), init["session_state"].take()),
                ("pid".into(), init["pid"].take()),
            ],
            ..Default::default()
        },
    ))
}
