use super::*;

pub(super) struct TargetEnvironment {
    pub(super) variables: Vec<(OsString, OsString)>,
    pub(super) secrets: Vec<String>,
    pub(super) metadata_secrets: Vec<String>,
}

/// Validated Codex start plan: every frozen-profile, workspace and launch
/// input the native-effect phases need, checked before any native I/O.
/// A refusal here is proven-no-effect: no child was spawned.
pub(super) struct ValidatedStartPlan {
    pub(super) resume_subject: Option<eliot_plugin::session::ResumeSubject>,
    pub(super) route: CodexRoute,
    pub(super) frozen_store: NativeStoreBinding,
    pub(super) catalogue_digest: Option<String>,
    pub(super) requested_model: Option<String>,
    pub(super) daemon_model: Option<String>,
    pub(super) requested_effort: Option<String>,
    pub(super) cyber_access_program: Option<CyberAccessProgram>,
    pub(super) collaboration_mode: Option<NativeCollaborationModeKind>,
    pub(super) permissions: String,
    pub(super) approval_policy: String,
    pub(super) sandbox_mode: NativeSandboxMode,
    pub(super) mcp_policy: McpPolicy,
    pub(super) mcp_allow: Vec<String>,
    pub(super) mcp_cloud_hostname: Option<String>,
    pub(super) workspace: PathBuf,
    pub(super) program: OsString,
    pub(super) environment: Vec<(OsString, OsString)>,
    pub(super) secrets: Vec<String>,
    pub(super) metadata_secrets: Vec<String>,
    pub(super) data_dir: PathBuf,
    pub(super) swarm_executable: PathBuf,
    pub(super) mcp_cwd: PathBuf,
    pub(super) mcp_server_name: String,
    pub(super) agent_mcp_url: Option<String>,
    pub(super) provider_probe: bool,
    pub(super) native_subagents: Option<String>,
    pub(super) credential: String,
    pub(super) profile: serde_json::Map<String, Value>,
}

pub(super) fn start_fields(profile: &Value) -> Result<ProfileFields> {
    let mut fields: ProfileFields = serde_json::from_value(profile.clone()).map_err(|error| {
        local_start_plan_profile_error(format!("Codex frozen profile is invalid: {error}"))
    })?;
    for field in [
        &mut fields.model,
        &mut fields.daemon_model,
        &mut fields.effort,
    ] {
        if field
            .as_deref()
            .is_some_and(|value| value.trim().is_empty())
        {
            *field = None;
        }
    }
    // A daemon freeze fills an omitted request. It never replaces one.
    if let (Some(requested), Some(frozen)) = (&fields.model, &fields.daemon_model)
        && requested != frozen
    {
        return Err(local_start_plan_profile_error(
            "Codex frozen daemon model does not match the requested model",
        ));
    }
    Ok(fields)
}

/// Validate the frozen Codex start plan before any native I/O: resume
/// subject, source plan, profile, route, store binding, workspace, program
/// and launch environment. No child is spawned on this path.
pub(super) fn validate_start_plan(
    params: &AgentStartParams,
    initialized: &Initialized,
) -> Result<ValidatedStartPlan> {
    if params.initial.is_some() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Codex start does not accept input; send it as a separate command",
        ));
    }
    let resume_subject = params
        .resume_from
        .as_ref()
        .map(|resume| {
            parse_resume_subject(
                resume,
                params.source_state.as_ref(),
                &params.agent_id,
                params.generation,
                "Codex",
            )
        })
        .transpose()
        .map_err(|mut error| {
            if error.code == ErrorCode::Unknown {
                error.code = ErrorCode::NativeReadback;
            }
            error
        })?;
    validate_source_plan(
        "Codex",
        &["session", "turn", "message", "tool", "request"],
        params.source_plan.as_ref(),
    )?;
    let frozen_profile = params
        .profile
        .as_ref()
        .ok_or_else(|| local_start_plan_profile_error("Codex requires a frozen profile object"))?;
    let profile = frozen_profile
        .as_object()
        .ok_or_else(|| local_start_plan_profile_error("Codex requires a frozen profile object"))?;
    if profile.get("harness").and_then(Value::as_str) != Some("codex") {
        return Err(local_start_plan_profile_error(
            "Codex plugin received a profile for another harness",
        ));
    }
    let route = CodexRoute::from_profile(frozen_profile)?;
    let frozen_store = frozen_store_binding(profile)?;
    let catalogue_digest = profile
        .get("native_launch_metadata")
        .and_then(|metadata| metadata.get("catalogue_digest"))
        .map(|digest| {
            digest
                .as_str()
                .filter(|digest| eliot_core::is_lowercase_hex(digest, 64))
                .map(str::to_owned)
                .ok_or_else(|| {
                    local_start_plan_profile_error("Codex frozen catalogue digest is malformed")
                })
        })
        .transpose()?;
    let fields = start_fields(frozen_profile)?;
    let native_subagents = fields.native_subagents;
    let requested_model = fields.model;
    let daemon_model = fields.daemon_model;
    let requested_effort = fields.effort;
    let collaboration_mode = fields.collaboration_mode.map(|mode| match mode {
        CollaborationMode::Default => NativeCollaborationModeKind::Default,
        CollaborationMode::Plan => NativeCollaborationModeKind::Plan,
    });
    let sandbox_mode = match fields.permissions {
        SandboxPermissions::ReadOnly => NativeSandboxMode::ReadOnly,
        SandboxPermissions::WorkspaceWrite => NativeSandboxMode::WorkspaceWrite,
        SandboxPermissions::DangerFullAccess => NativeSandboxMode::DangerFullAccess,
    };
    let permissions = fields.permissions.as_str().to_owned();
    let approval_policy = fields.approval_policy.as_str().to_owned();
    let (mcp_policy, mcp_allow) = policy_from_profile(profile)?;
    let mcp_cloud_hostname = cloud_hostname_from_profile(profile);
    let provider_probe =
        profile.get(eliot_core::PROVIDER_PROBE_LAUNCH_ARG) == Some(&Value::Bool(true));
    if provider_probe
        && (resume_subject.is_some()
            || permissions != "read-only"
            || approval_policy != "never"
            || native_subagents.as_deref() != Some("deny")
            || mcp_policy != McpPolicy::Minimal
            || !mcp_allow.is_empty())
    {
        return Err(local_start_plan_profile_error(
            "Codex provider probe permissions are invalid",
        ));
    }
    let workspace = params
        .workspace
        .as_deref()
        .filter(|path| !path.trim().is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| local_start_plan_profile_error("Codex requires an existing workspace"))?;
    if !workspace.is_dir() {
        return Err(local_start_plan_profile_error(
            "Codex workspace must be an existing directory",
        ));
    }
    let program = profile
        .get("cmd")
        .map(|value| {
            value
                .as_str()
                .filter(|program| !program.trim().is_empty())
                .map(OsString::from)
                .ok_or_else(|| {
                    local_start_plan_profile_error("Codex profile cmd must be one executable path")
                })
        })
        .transpose()?
        .unwrap_or_else(|| OsString::from("codex"));
    let TargetEnvironment {
        variables: mut environment,
        mut secrets,
        mut metadata_secrets,
    } = target_environment(params.target_environment.as_ref(), profile.get("pass_env"))?;
    let agent_mcp_url = if !provider_probe {
        let mcp_environment = eliot_plugin::session::agent_mcp_environment(
            params.mcp_environment.as_ref(),
            params.target_environment.as_ref(),
            params.pass_agent_identity_to_shell,
            &params.agent_id,
            params.generation,
            "Codex",
        )?;
        secrets.extend(mcp_environment.secrets);
        eliot_plugin::native_cli::shared_agent_mcp_url(
            params.agent_mcp_url.as_deref(),
            &environment,
        )?
        .map(str::to_owned)
    } else {
        None
    };
    if provider_probe {
        environment.retain(|(name, _)| {
            !name
                .to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("ELIOT_AGENT_")
        });
    }
    route.capture_client_secret(&environment, &mut secrets, &mut metadata_secrets, true)?;
    secrets.push(initialized.credential.clone());
    metadata_secrets.push(initialized.credential.clone());
    // Provider probes carry only this root in mcp_environment; managed
    // Agent credentials are absent from that scoped input.
    let data_dir = params
        .mcp_environment
        .as_ref()
        .and_then(Value::as_object)
        .and_then(|environment| environment.get("ELIOT_HOME"))
        .and_then(Value::as_str)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute() && path.is_dir())
        .ok_or_else(|| {
            local_start_plan_profile_error(
                "Codex Agent MCP requires an absolute owned Eliot data directory",
            )
        })?;
    let swarm_executable = std::env::current_exe().map_err(|_| {
        Error::new(
            ErrorCode::PlatformIo,
            "active Swarm executable could not be resolved for the Codex Agent MCP",
        )
    })?;
    let mcp_cwd = std::fs::canonicalize(&workspace).map_err(|_| {
        local_start_plan_profile_error(
            "Codex Agent workspace could not be resolved for its MCP cwd",
        )
    })?;
    let start_command = ulid::Ulid::from_string(&params.command_id)
        .map_err(|_| Error::new(ErrorCode::Invalid, "Codex start command id is not a ULID"))?
        .to_string()
        .to_ascii_lowercase();
    let mcp_server_name = format!("eliot_swarm_{start_command}");
    Ok(ValidatedStartPlan {
        resume_subject,
        route,
        frozen_store,
        catalogue_digest,
        requested_model,
        daemon_model,
        requested_effort,
        cyber_access_program: profile_cyber_access_program(profile.get("cyber_access_program"))?,
        collaboration_mode,
        permissions,
        approval_policy,
        sandbox_mode,
        mcp_policy,
        mcp_allow,
        mcp_cloud_hostname,
        workspace,
        program,
        environment,
        secrets,
        metadata_secrets,
        data_dir,
        swarm_executable,
        mcp_cwd,

        mcp_server_name,
        agent_mcp_url,
        provider_probe,
        native_subagents,
        credential: initialized.credential.clone(),
        profile: profile.clone(),
    })
}

pub(super) fn local_start_plan_profile_error(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::ProfileError, message).with_origin(
        eliot_core::FailureOrigin::Swarm,
        "local Codex start-plan validation",
    )
}

impl CodexPlugin {
    pub(super) fn validate_start(&self, raw: &Value) -> Result<Value> {
        let params: AgentStartParams = decode(raw, "Codex agent.start params are invalid")?;
        params.validate()?;
        validate_identity(
            &params.agent_id,
            params.generation,
            &params.command_id,
            "Codex",
        )?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Codex"))?;
        validate_start_plan(&params, initialized)?;
        Ok(json!({"validated": true}))
    }
}

pub(super) fn target_environment(
    environment: Option<&Value>,
    pass_env: Option<&Value>,
) -> Result<TargetEnvironment> {
    let shared = shared_target_environment(environment, pass_env, "Codex")?;
    // Only selector contributions are public store metadata. Never
    // remove by value: a credential may have the same bytes as a path.
    let mut metadata_secrets = Vec::new();
    for (name, value) in &shared.variables {
        let name = name.to_string_lossy();
        let selector = ["CODEX_HOME", "CODEX_SQLITE_HOME"]
            .into_iter()
            .any(|selector| {
                if cfg!(windows) {
                    name.eq_ignore_ascii_case(selector)
                } else {
                    name.as_ref() == selector
                }
            });
        if !selector
            && !value.is_empty()
            && (is_secret_name(name.as_ref()) || is_passed_env(name.as_ref(), pass_env))
        {
            metadata_secrets.push(value.to_string_lossy().into_owned());
        }
    }
    Ok(TargetEnvironment {
        variables: shared.variables,
        secrets: shared.secrets,
        metadata_secrets,
    })
}

pub(super) fn frozen_store_binding(
    profile: &serde_json::Map<String, Value>,
) -> Result<NativeStoreBinding> {
    let binding = profile
        .get("native_store_binding")
        .filter(|value| value.is_object())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeScopeUnverified,
                "Codex controlled start requires its admitted native store binding",
            )
        })?;
    serde_json::from_value(binding.clone()).map_err(|_| {
        Error::new(
            ErrorCode::NativeScopeUnverified,
            "Codex admitted native store binding is malformed",
        )
    })
}

pub(crate) fn native_scope(codex_home: &str) -> String {
    let canonical_home = if cfg!(windows) {
        codex_home.to_lowercase()
    } else {
        codex_home.to_owned()
    };
    let hash = eliot_core::fnv1a64(&canonical_home);
    format!("codex-home:{hash:016x}")
}
