use std::{ffi::OsString, path::PathBuf, time::Duration};

use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use eliot_plugin::{
    acp::{
        InitializeResult, SessionResult,
        mcp::SwarmMcp,
        vendor::{AcpPlan, AcpVendor, BoxFuture, ConfigureTarget, FutureExt, PlanInput},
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
    effort_option: "reasoning_effort",
    always_checked_efforts: &[],
    effort_in_model_name: false,
    compact_command: Some("/compact"),
    file_edit_tools: &["apply_patch", "delete_file", "edit_file", "write_file"],
    background_open_tools: false,
    text_quota_hint: None,
    runtime_quota: None,
    prompt_failure: |error, policy| {
        let quota = &error["data"]["error"]["quota"];
        let restriction = eliot_core::ProviderRestriction {
            kind: eliot_core::ProviderRestrictionKind::Quota,
            retry_after: quota["resetsAtMs"].as_i64(),
            code: Some(quota["limitKind"].as_str()?.into()),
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
};

struct Plan {
    launch: NativeLaunch,
    policy: SecretPolicy,
    scope: String,
    resume: Option<String>,
    mcp: SwarmMcp,
    model: Option<String>,
    effort: Option<String>,
    approval: Option<String>,
    permissions: String,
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

fn plan(input: PlanInput<'_>) -> Result<Box<dyn AcpPlan>> {
    let settings = crate::settings::load()?;
    let profile = input.profile()?;
    let field = |name| optional_profile_text(profile, name, "Muse");
    let model = input.params.model_override.clone().or(field("model")?);
    let effort = input.params.effort_override.clone().or(field("effort")?);
    let approval = field("approval")?;
    let permissions =
        field("permissions")?.unwrap_or_else(|| settings.launch.default_permissions.clone());
    let (mut env, mcp) = input.environment(profile.get("pass_env"))?;
    let path = home(&env.variables)?.to_string_lossy().into_owned();
    let path = if cfg!(windows) {
        path.to_lowercase()
    } else {
        path
    };
    let scope = format!(
        "{}{:016x}",
        settings.launch.scope_prefix,
        eliot_core::fnv1a64(&path)
    );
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
            env.variables.extend_from_slice(mcp.environment());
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
    Ok(Box::new(Plan {
        launch: NativeLaunch {
            program: frozen_start_program(profile, "Muse")?,
            args,
            cwd: eliot_plugin::acp::env::without_verbatim_prefix(&frozen_start_workspace(
                input.params,
                "Muse",
            )?),
            environment: env.variables,
        },
        policy: SecretPolicy::new(env.secrets),
        scope,
        resume: resume.map(|r| r.native_ref),
        mcp,
        model,
        effort,
        approval,
        permissions,
    }))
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
    fn mcp_server_entry(&self) -> Result<Value> {
        self.mcp.entry()
    }
    fn effective_target(&self) -> (String, Option<String>) {
        (self.model.clone().unwrap_or_default(), self.effort.clone())
    }
    fn requested(&self) -> Value {
        json!({"model":self.model,"effort":self.effort,"approval":self.approval,
               "permissions":self.permissions,"cwd":self.launch.cwd,"transport":"acp","mcp":"inherit"})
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
            "swarm_mcp_offered":true,"mcp":"inherit"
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
