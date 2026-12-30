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
    let config_dir = env("CLAUDE_CONFIG_DIR");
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
        && env("CLAUDE_CODE_EFFORT_LEVEL").is_some_and(|v| !v.is_empty() && v != level)
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Claude effort conflicts with CLAUDE_CODE_EFFORT_LEVEL",
        ));
    }
    let swarm_binary = std::env::current_exe()
        .map_err(|_| Error::new(ErrorCode::PlatformIo, "Cannot locate Eliot executable"))?;
    let hostname = eliot_core::parse_snapshot_cloud_hostname(profile);
    let mut args: Vec<OsString> = [
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
        "--permission-prompt-tool",
        "stdio",
    ]
    .into_iter()
    .map(Into::into)
    .collect();
    if policy == McpPolicy::Minimal {
        args.push("--strict-mcp-config".into());
    } else {
        if !allow.is_empty() {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Claude mcp_allow requires minimal MCP",
            ));
        }
        if let Some(host) = &hostname {
            let settings = json!({"deniedMcpServers":[{"serverUrl":format!("*://{host}:*/*")}]});
            args.extend(["--settings".into(), settings.to_string().into()]);
        }
    }
    let allowed = owner_scan::select(
        &workspace,
        config_dir,
        env("ENABLE_CLAUDEAI_MCP_SERVERS"),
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
        environment.push(("CLAUDE_CODE_DISABLE_BACKGROUND_TASKS".into(), "1".into()));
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
    environment.push((crate::native::MCP_TOKEN_ENV.into(), token.to_owned()));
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
        args.extend(["--mcp-config".into(), file.path().into()]);
        if let Some(rules) = &params.owner_rules {
            let path = instance.join("owner-rules.md");
            std::fs::write(&path, rules).map_err(|_| {
                Error::new(ErrorCode::PlatformIo, "Cannot write Claude owner rules")
            })?;
            args.extend(["--append-system-prompt-file".into(), path.into()]);
        }
        Some(file)
    };
    let id = resume
        .as_ref()
        .map(|r| r.native_ref.clone())
        .unwrap_or_else(new_uuid);
    args.push(
        if resume.is_some() {
            "--resume"
        } else {
            "--session-id"
        }
        .into(),
    );
    args.push((&id).into());
    for (flag, value) in [
        ("--model", &model),
        ("--effort", &effort),
        ("--permission-mode", &mode),
    ] {
        if let Some(value) = value {
            args.extend([flag.into(), value.into()]);
        }
    }
    let mut deny = Vec::new();
    if profile.get("native_subagents").and_then(Value::as_str) != Some("allow") {
        deny.push("Task");
    }
    if task.is_some() {
        deny.push("Monitor");
        args.push("--allowedTools".into());
        for tool in ["swarm_run", "swarm_search", "swarm_read"] {
            args.push(format!("mcp__{WORKER_SWARM_MCP_SERVER_NAME}__{tool}").into());
        }
    }
    if !deny.is_empty() {
        args.extend(["--disallowedTools".into(), deny.join(",").into()]);
    }
    let skill = skill::skill_root(&data_root);
    if !validate_only && !skill.is_dir() {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "Claude skill root is unavailable",
        ));
    }
    args.extend(["--plugin-dir".into(), skill.clone().into()]);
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
    let hooks = json!([{"hookCallbackIds":["tool"],"timeout":3}]);
    let request = if events.task.is_some() {
        json!({})
    } else {
        json!({"hooks":{
            "PreToolUse":hooks,"PostToolUse":hooks,"PostToolUseFailure":hooks
        }})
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
            let wanted = if mode_name == "manual" {
                "default"
            } else {
                mode_name
            };
            if mode != wanted {
                mode = events
                    .client
                    .control("set_permission_mode", json!({"mode":wanted}), deadline())
                    .await?["mode"]
                    .take();
            }
        }
    }
    events.models = init["models"].take();
    events.auto_mode = mode == "auto";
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
