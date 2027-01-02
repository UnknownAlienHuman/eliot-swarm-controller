use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    time::Duration,
};

use eliot_core::{Error, ErrorCode, McpPolicy, Result, SecretPolicy};
use eliot_plugin::{
    acp::{
        InitializeResult, SessionResult,
        mcp::SwarmMcp,
        vendor::{
            AcpPlan, AcpSettings, AcpVendor, BoxFuture, ConfigureTarget, FutureExt,
            OwnedNativeConfig, PlanInput,
        },
    },
    native_cli::{BoundedReadLabels, run_bounded_utf8, unique_environment_value, valid_model_id},
    native_transport::{NativeLabels, NativeLaunch},
    session::{
        frozen_start_program, frozen_start_workspace, optional_profile_text, required_native_cmd,
        target_environment,
    },
};
use serde_json::{Value, json};

pub(crate) static VENDOR: AcpVendor = AcpVendor {
    harness: "muse",
    label: "Muse",
    client_name: "eliot-muse",
    labels: NativeLabels {
        short: "Muse",
        server: "Muse ACP server",
    },
    id_prefix: "muse",
    effort_in_model_name: false,
    background_open_tools: false,
    text_quota_hint: None,
    runtime_quota: None,
    inventory: Some(|env| {
        let launch = crate::settings::load()?.launch;
        Ok((
            launch.args,
            session_scope(&env.variables, &launch.scope_prefix)?,
        ))
    }),
    prompt_failure: |error, policy| {
        let quota_settings = crate::settings::load_or_defaults().quota;
        let quota = &error["data"]["error"]["quota"];
        let restriction = eliot_core::ProviderRestriction {
            kind: eliot_core::ProviderRestrictionKind::Quota,
            retry_after: quota[quota_settings.resets_at_field.as_str()].as_i64(),
            code: Some(
                quota[quota_settings.limit_kind_field.as_str()]
                    .as_str()?
                    .into(),
            ),
            http_status: None,
        };
        let mut fields = json!({});
        eliot_plugin::session::attach_provider_restriction(&mut fields, restriction, policy);
        eliot_plugin::session::attach_failure_origin(
            &mut fields,
            "muse",
            eliot_core::FailureOrigin::Provider,
            "Muse ACP model quota",
            policy,
        );
        Some(fields)
    },
    owner_rules_meta: |_, _| Ok(None),
    plan,
    resolve_configure_target: |args, _, _| {
        let base = args["model"]
            .as_str()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Muse configure requires a model"))?
            .to_owned();
        Ok(ConfigureTarget {
            effective_model: base.clone(),
            base,
            level: None,
        })
    },
    model_list,
    native_delete: |_, _| {
        async {
            Err(Error::new(
                ErrorCode::Unsupported,
                "Muse ACP has no session delete",
            ))
        }
        .boxed()
    },
    quota_read: Some(|raw| {
        async move { crate::quota::read(eliot_plugin::quota::decode(&raw)?).await }.boxed()
    }),
    hooks: None,
    settings: driver_settings,
};

fn driver_settings() -> Result<AcpSettings> {
    let settings = crate::settings::load()?;
    let protocol = settings.protocol;
    Ok(AcpSettings {
        effort_option: settings.launch.effort_config_key,
        always_checked_efforts: protocol.always_checked_efforts,
        compact_command: Some(protocol.compact_command),
        file_edit_tools: protocol.file_edit_tools,
        steer_mechanism: None,
        steer_turn_refusal: None,
    })
}

struct Plan {
    launch: NativeLaunch,
    policy: SecretPolicy,
    scope: String,
    resume: Option<String>,
    mcp: SwarmMcp,
    mcp_policy: McpPolicy,
    mcp_allow: Vec<String>,
    mcp_config: Option<McpConfigPlan>,
    model: Option<String>,
    effort: Option<String>,
    approval: Option<String>,
    permissions: String,
}

struct McpConfigPlan {
    path: PathBuf,
    disabled: Vec<String>,
    replace: bool,
}

struct OwnedMcpConfig(Option<PathBuf>);

impl OwnedNativeConfig for OwnedMcpConfig {
    fn session_opened(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }

    fn release(mut self: Box<Self>, process_exit_observed: bool) {
        if !process_exit_observed {
            self.0 = None;
        }
    }
}

impl Drop for OwnedMcpConfig {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

// Same data directory and scope as existing Muse sessions, without opening a session.
fn home(env: &[(OsString, OsString)]) -> Result<PathBuf> {
    home_with(env, &crate::settings::load()?.files)
}

fn home_with(env: &[(OsString, OsString)], files: &crate::settings::Files) -> Result<PathBuf> {
    let get = |key: &str| {
        unique_environment_value(env, key)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
    };
    get(&files.data_home_env)
        .or_else(|| {
            get(&files.home_env)
                .or_else(|| get(&files.userprofile_env))
                .map(|p| {
                    files
                        .local_share_path
                        .iter()
                        .fold(p, |path, segment| path.join(segment))
                })
        })
        .map(|p| p.join(&files.muse_dir))
        .ok_or_else(|| Error::new(ErrorCode::ProfileError, "Muse data directory unavailable"))
}

fn session_scope(env: &[(OsString, OsString)], prefix: &str) -> Result<String> {
    let mut path = home(env)?.to_string_lossy().into_owned();
    if cfg!(windows) {
        path = path.to_lowercase();
    }
    Ok(format!("{prefix}{:016x}", eliot_core::fnv1a64(&path)))
}

fn plan(input: PlanInput<'_>) -> Result<Box<dyn AcpPlan>> {
    let settings = crate::settings::load()?;
    let profile = input.profile()?;
    let field = |name| optional_profile_text(profile, name, "Muse");
    let model = input.params.model_override.clone().or(field("model")?);
    let effort = input.params.effort_override.clone().or(field("effort")?);
    let approval = field("approval")?;
    let permissions =
        field("permissions")?.unwrap_or_else(|| settings.launch.default_permissions.clone());
    let mcp_policy = McpPolicy::parse_snapshot(profile)?;
    let mcp_allow = eliot_core::parse_snapshot_allow_list(profile)?;
    let (mut env, mcp) = input.environment(profile.get("pass_env"))?;
    let scope = session_scope(&env.variables, &settings.launch.scope_prefix)?;
    let resume = input.resume()?;
    if resume.as_ref().is_some_and(|r| r.native_scope != scope) {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Muse session belongs to a different native home",
        ));
    }
    if let Some(task) = input.task {
        env.variables.push((
            settings.launch.shell_identity_disabled_env.clone().into(),
            settings.launch.shell_identity_disabled_value.clone().into(),
        ));
        if profile.get("pass_agent_identity_to_shell") != Some(&Value::Bool(false)) {
            env.variables.extend_from_slice(&mcp.environment);
            env.variables.push((
                settings.launch.eliot_home_env.clone().into(),
                task.task_data_root.clone().into(),
            ));
        }
    }

    let mut args: Vec<OsString> = settings.launch.args.iter().map(OsString::from).collect();
    if let Some(id) = model.as_deref() {
        args.extend([
            settings.launch.model_flag.clone().into(),
            OsString::from(id),
        ]);
        if id.ends_with(&settings.launch.contributor_suffix) {
            args.extend([
                settings.launch.contributor_mode_flag.clone().into(),
                settings.launch.contributor_mode_value.clone().into(),
            ]);
        }
    }
    if let Some(value) = effort.as_deref() {
        if !settings
            .dictionaries
            .efforts
            .iter()
            .any(|known| known == value)
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Invalid Muse reasoning effort",
            ));
        }
        args.extend([
            settings.launch.effort_config_flag.clone().into(),
            format!("{}={}", settings.launch.effort_config_key, json!(value)).into(),
        ]);
    }
    if permissions == settings.launch.full_access_permissions {
        args.push(settings.launch.disable_sandbox_flag.clone().into());
    }
    let cwd = eliot_plugin::acp::env::without_verbatim_prefix(&frozen_start_workspace(
        input.params,
        "Muse",
    )?);
    let mcp_config = if mcp_policy == McpPolicy::Minimal {
        Some(plan_mcp_config(
            &cwd,
            &env.variables,
            &settings,
            &mcp_allow,
        )?)
    } else {
        None
    };
    Ok(Box::new(Plan {
        launch: NativeLaunch {
            program: frozen_start_program(profile, "Muse")?,
            args,
            cwd,
            environment: env.variables,
        },
        policy: SecretPolicy::new(env.secrets),
        scope,
        resume: resume.map(|r| r.native_ref),
        mcp,
        mcp_policy,
        mcp_allow,
        mcp_config,
        model,
        effort,
        approval,
        permissions,
    }))
}

fn plan_mcp_config(
    cwd: &Path,
    environment: &[(OsString, OsString)],
    settings: &crate::settings::MuseSettings,
    allow: &[String],
) -> Result<McpConfigPlan> {
    let path = cwd.join(&settings.mcp.file);
    let replace = match std::fs::read(&path) {
        Ok(bytes) => {
            if !is_owned_mcp_file(&bytes, &settings.mcp.owner_key) {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    format!(
                        "Muse minimal cannot replace the project file {}; set mcp = \"inherit\" in the profile",
                        path.display()
                    ),
                ));
            }
            true
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!(
                    "Muse minimal cannot read {}; set mcp = \"inherit\" in the profile",
                    path.display()
                ),
            ));
        }
    };
    let disabled = disabled_servers(environment, settings, allow)?;
    Ok(McpConfigPlan {
        path,
        disabled,
        replace,
    })
}

fn is_owned_mcp_file(bytes: &[u8], owner_key: &str) -> bool {
    serde_json::from_slice::<Value>(bytes)
        .ok()
        .and_then(|document| document.get(owner_key).and_then(Value::as_bool))
        == Some(true)
}

fn disabled_servers(
    environment: &[(OsString, OsString)],
    settings: &crate::settings::MuseSettings,
    allow: &[String],
) -> Result<Vec<String>> {
    let Some(path) = crate::install::settings_path_for_vars(environment) else {
        return Ok(Vec::new());
    };
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!("Muse settings file {} is unreadable", path.display()),
            ));
        }
    };
    let document: Value = serde_json::from_slice(&bytes).map_err(|_| {
        Error::new(
            ErrorCode::ProfileError,
            format!("Muse settings file {} is not valid JSON", path.display()),
        )
    })?;
    let Some(servers) = document
        .get(&settings.mcp.servers_key)
        .and_then(Value::as_object)
    else {
        return Ok(Vec::new());
    };
    Ok(servers
        .keys()
        .filter(|name| !allow.iter().any(|allowed| allowed == *name))
        .cloned()
        .collect())
}

impl AcpPlan for Plan {
    fn launch(&self) -> &NativeLaunch {
        &self.launch
    }
    fn policy(&self) -> &SecretPolicy {
        &self.policy
    }
    fn scope(&self) -> &str {
        &self.scope
    }
    fn resume(&self) -> Option<&str> {
        self.resume.as_deref()
    }
    fn mode(&self) -> Option<&str> {
        self.approval.as_deref()
    }
    fn mcp(&self) -> Option<&SwarmMcp> {
        Some(&self.mcp)
    }
    fn install_native_config(
        &self,
        _instance: &Path,
    ) -> Result<Option<Box<dyn OwnedNativeConfig>>> {
        let Some(mcp) = &self.mcp_config else {
            return Ok(None);
        };
        if mcp.disabled.is_empty() {
            if mcp.replace {
                std::fs::remove_file(&mcp.path).map_err(|_| {
                    Error::new(
                        ErrorCode::PlatformIo,
                        "could not remove the Swarm Muse MCP file",
                    )
                })?;
            }
            return Ok(None);
        }
        let settings = crate::settings::load()?;
        let mut servers = serde_json::Map::new();
        for name in &mcp.disabled {
            let mut entry = serde_json::Map::new();
            entry.insert(settings.mcp.enabled_key.clone(), Value::Bool(false));
            servers.insert(name.clone(), Value::Object(entry));
        }
        let mut document = serde_json::Map::new();
        document.insert(settings.mcp.owner_key.clone(), Value::Bool(true));
        document.insert(settings.mcp.servers_key.clone(), Value::Object(servers));
        let bytes = serde_json::to_vec(&Value::Object(document)).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "could not encode the Swarm Muse MCP file",
            )
        })?;
        std::fs::write(&mcp.path, bytes).map_err(|_| {
            Error::new(
                ErrorCode::PlatformIo,
                "could not write the Swarm Muse MCP file",
            )
        })?;
        Ok(Some(Box::new(OwnedMcpConfig(Some(mcp.path.clone())))))
    }
    fn effective_target(&self) -> (String, Option<String>) {
        (self.model.clone().unwrap_or_default(), self.effort.clone())
    }
    fn requested(&self) -> Value {
        json!({"model":self.model,"effort":self.effort,"approval":self.approval,
               "permissions":self.permissions,"cwd":self.launch.cwd,"transport":"acp",
               "mcp":self.mcp_policy.as_str(),"mcp_allow":self.mcp_allow})
    }
    fn check_session(&self, init: &InitializeResult, session: &SessionResult) -> Result<Value> {
        let model = session
            .config_options
            .iter()
            .flatten()
            .find(|o| o.id == "model")
            .and_then(|o| o.current_value_str());
        Ok(json!({
            "model":model, "effort":self.effort, "effort_verified":false,
            "context_points":[eliot_core::InjectPoint::NextInput],
            "mode":session.modes.as_ref().map(|m| &m.current_mode_id),
            "permissions":self.permissions, "cwd":self.launch.cwd,
            "native_version":init.agent_info.as_ref().and_then(|i| i.get("version")),
            "swarm_mcp_offered":true,"mcp":self.mcp_policy.as_str(),"mcp_allow":self.mcp_allow
        }))
    }
    fn config_writes(&self) -> Vec<(String, String)> {
        self.model
            .iter()
            .filter(|_| self.resume.is_some())
            .map(|m| ("model".into(), m.clone()))
            .collect()
    }
}

fn model_list(snapshot: Value) -> BoxFuture<'static, Result<Value>> {
    async move {
        let settings = crate::settings::load()?;
        let cmd = required_native_cmd(&snapshot, "Muse model.list requires a native executable")?;
        let env = target_environment(
            snapshot.get("target_environment"),
            snapshot.get("pass_env"),
            "Muse",
        )?;
        #[expect(clippy::disallowed_types, reason = "Owned one-shot catalogue reader")]
        #[expect(
            clippy::disallowed_methods,
            reason = "Run the pinned Muse model listing through the bounded CLI reader"
        )]
        let mut command = tokio::process::Command::new(cmd);
        command
            .env_clear()
            .envs(env.variables.iter().cloned())
            .args(&settings.models.args);
        let output = run_bounded_utf8(
            command,
            settings.models.max_output_bytes,
            tokio::time::Instant::now() + Duration::from_secs(settings.models.timeout_secs),
            &BoundedReadLabels {
                start: "Cannot start Muse",
                deadline: "Muse model list timed out",
                unreadable: "Unreadable Muse model list",
                status: "Muse exec --list-models failed",
            },
        )
        .await?;
        // The CLI lists public ids only. Its Meta/TBH catalogue also contains
        // contributor selectors, display labels and per-model effort choices.
        let cache = home_with(&env.variables, &settings.files)?
            .join(&settings.models.catalog_dir)
            .join(&settings.models.catalog_file);
        let cache: Value = std::fs::read(cache)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        let rows = cache[settings.models.rows_field.as_str()]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let mut ids: Vec<_> = output
            .lines()
            .map(str::trim)
            .filter(|id| valid_model_id(id))
            .collect();
        for id in rows
            .iter()
            .filter_map(|r| r[settings.models.model_id_field.as_str()].as_str())
        {
            if id.ends_with(&settings.launch.contributor_suffix) && !ids.contains(&id) {
                ids.push(id);
            }
        }
        let mut default = None;
        let mut models = Vec::new();
        for id in ids {
            let row = rows
                .iter()
                .find(|r| r[settings.models.model_id_field.as_str()] == id)
                .unwrap_or(&Value::Null);
            let marked = row[settings.models.default_field.as_str()] == true;
            if marked {
                default = Some(id);
            }
            let efforts = row[settings.models.effort_variants_field.as_str()]
                .as_array()
                .map(|v| {
                    v.iter()
                        .filter_map(|e| e[settings.models.effort_tier_field.as_str()].as_str())
                        .collect::<Vec<_>>()
                });
            let label = id
                .strip_suffix(settings.launch.contributor_suffix.as_str())
                .map(|base| format!("{base}{}", settings.models.contributor_label_suffix))
                .or_else(|| {
                    row[settings.models.display_label_field.as_str()]
                        .as_str()
                        .map(str::to_owned)
                });
            models.push(json!({"id":id,"display_name":label,"default":marked,"efforts":efforts}));
        }
        Ok(json!({"models":models,"default":default}))
    }
    .boxed()
}
