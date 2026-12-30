use super::*;
use std::ffi::OsStr;

pub(super) struct TargetEnvironment {
    pub(super) variables: Vec<(OsString, OsString)>,
    pub(super) secrets: Vec<String>,
    pub(super) metadata_secrets: Vec<String>,
}

pub(super) struct Worker {
    pub fields: ProfileFields,
    pub route: CodexRoute,
    pub store: NativeStoreBinding,
    pub cyber_access_program: Option<CyberAccessProgram>,
    pub mcp_policy: McpPolicy,
    pub mcp_allow: Vec<String>,
    pub workspace: PathBuf,
    pub target: TargetEnvironment,
    pub executable: PathBuf,
    program: OsString,
    cloud: Option<String>,
    doc_limit: Option<u64>,
}
impl Worker {
    pub fn new(
        profile: &Value,
        environment: Option<&Value>,
        workspace: PathBuf,
        init: &Initialized,
    ) -> Result<Self> {
        let fields: ProfileFields = decode(profile, "Invalid Codex profile")?;
        let route = CodexRoute::from_profile(profile)?;
        let store = decode(&profile["native_store_binding"], "Missing Codex store")?;
        let program = OsString::from(
            profile["cmd"]
                .as_str()
                .unwrap_or(&crate::settings::load_or_defaults().install.default_program),
        );
        let profile = profile
            .as_object()
            .ok_or_else(|| local_start_plan_profile_error("Missing Codex profile"))?;
        let (mcp_policy, mcp_allow) = policy_from_profile(profile)?;
        let mut target = target_environment(environment, profile.get("pass_env"))?;
        route.capture_client_secret(
            &target.variables,
            &mut target.secrets,
            &mut target.metadata_secrets,
            true,
        )?;
        target.secrets.push(init.credential.clone());
        Ok(Self {
            fields,
            route,
            store,
            program,
            mcp_policy,
            mcp_allow,
            workspace,
            target,
            cyber_access_program: profile_cyber_access_program(
                profile.get("cyber_access_program"),
            )?,
            executable: std::env::current_exe()
                .map_err(|e| Error::new(ErrorCode::PlatformIo, e.to_string()))?,
            cloud: eliot_core::parse_snapshot_cloud_hostname(profile),
            doc_limit: crate::instructions::project_doc_override(profile),
        })
    }
    pub async fn launch(&self, server: &str) -> Result<NativeLaunch> {
        let base = NativeLaunch {
            program: self.program.clone(),
            args: self
                .route
                .args_with_native_subagents(self.fields.native_subagents.as_deref())?,
            cwd: self.workspace.clone(),
            environment: self.target.variables.clone(),
        };
        let mut launch = crate::discovery::pinned_launch_for_binding(&base, &self.store)?;
        // Codex validates MCP transports when it reads CLI overrides. Inspect its
        // effective config before giving the worker its private bridge.
        let mut reader = launch.clone();
        self.route.strip_client_key(&mut reader.environment);
        let probe = crate::discovery::Reader::open(reader, &self.target.secrets).await?;
        let config = probe.config(&self.workspace).await?;
        probe.finish().await?;
        let (servers, plugins) = crate::mcp::worker_disables(
            &crate::discovery::surface(&config),
            (self.mcp_policy == McpPolicy::Minimal).then_some(self.mcp_allow.as_slice()),
            server,
            &self.target.metadata_secrets,
            self.executable.to_str(),
            self.cloud.as_deref(),
        )?;
        launch.args.splice(
            ..0,
            crate::route::worker_overrides(&servers, &plugins, self.doc_limit)?,
        );
        Ok(launch)
    }
}
pub(super) struct ValidatedStartPlan {
    pub worker: Worker,
    pub resume_subject: Option<eliot_plugin::session::ResumeSubject>,
    pub data_dir: PathBuf,
    pub mcp_server_name: String,
    pub agent_mcp_url: Option<String>,
    pub task_stop: Option<(OsString, Value)>,
}
pub(super) fn validate_start_plan(
    params: &AgentStartParams,
    init: &Initialized,
) -> Result<ValidatedStartPlan> {
    use eliot_plugin::session::{agent_resume_subject, ensure_no_start_input};
    ensure_no_start_input(params, "Codex")?;
    let resume_subject = agent_resume_subject(params, "Codex")?;
    frozen_start_profile(params, "Codex", "codex")?;
    let mut worker = Worker::new(
        params.profile.as_ref().expect("validated profile"),
        params.target_environment.as_ref(),
        frozen_start_workspace(params, "Codex")?,
        init,
    )?;
    if resume_subject
        .as_ref()
        .is_some_and(|s| s.native_scope != worker.store.native_scope)
    {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "Codex thread belongs to another store",
        ));
    }
    let env = eliot_plugin::session::agent_mcp_environment(
        params.mcp_environment.as_ref(),
        &params.agent_id,
        params.generation,
        "Codex",
    )?;
    worker.target.secrets.extend(env.secrets);
    let agent_mcp_url = eliot_plugin::native_cli::shared_agent_mcp_url(
        params.agent_mcp_url.as_deref(),
        &worker.target.variables,
    )?
    .map(str::to_owned);
    let data_dir = params
        .mcp_environment
        .as_ref()
        .and_then(|env| env["ELIOT_HOME"].as_str())
        .map(PathBuf::from)
        .ok_or_else(|| local_start_plan_profile_error("Missing Agent data directory"))?;
    // Keep the hook secret out of the discovery probe and the MCP server.
    let task_stop = worker
        .target
        .variables
        .iter()
        .position(|(name, _)| name == OsStr::new("ELIOT_TASK_STOP_SECRET"))
        .and_then(|index| {
            let (_, secret) = worker.target.variables.remove(index);
            crate::task_hooks::stop_hook(&worker.executable, &data_dir).map(|hook| (secret, hook))
        });
    let mcp_server_name = format!("eliot_swarm_{}", params.command_id.to_ascii_lowercase());
    Ok(ValidatedStartPlan {
        worker,
        resume_subject,
        data_dir,
        mcp_server_name,
        agent_mcp_url,
        task_stop,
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
        eliot_plugin::session::validate_start_identity(&params, "Codex")?;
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
        let files = crate::settings::load_or_defaults().files;
        let selector = [files.home_env.as_str(), files.sqlite_home_env.as_str()]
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

pub(crate) fn native_scope(codex_home: &str) -> String {
    let canonical_home = if cfg!(windows) {
        codex_home.to_lowercase()
    } else {
        codex_home.to_owned()
    };
    let hash = eliot_core::fnv1a64(&canonical_home);
    format!(
        "{}{hash:016x}",
        crate::settings::load_or_defaults()
            .protocol
            .home_scope_prefix
    )
}
