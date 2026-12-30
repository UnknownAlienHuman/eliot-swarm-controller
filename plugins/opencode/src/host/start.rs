use super::{mcp, models};
use crate::native::{
    login::SessionStore,
    models::ReaderContext,
    server::{provider_config, stable_store_dir, validate_local_provider_environment},
};
use eliot_core::{Error, ErrorCode, InjectPoint, McpPolicy, Result, SecretPolicy};
use eliot_plugin::{
    acp::{
        InitializeResult, SessionResult,
        env::without_verbatim_prefix,
        mcp::SwarmMcp,
        vendor::{AcpPlan, BoxFuture, PlanInput},
    },
    native_transport::NativeLaunch,
    session::{
        agent_mcp_environment, agent_resume_subject, ensure_no_start_input, frozen_start_profile,
        frozen_start_program, frozen_start_workspace, optional_profile_text, split_provider_model,
        target_environment, validate_source_plan,
    },
    skill,
};
use serde_json::{Value, json};
use std::{fs, path::PathBuf};
use tokio::time::Instant;

struct Plan {
    settings: crate::settings::OpencodeSettings,
    launch: NativeLaunch,
    policy: SecretPolicy,
    model: Option<String>,
    effort: Option<String>,
    agent: Option<String>,
    store: SessionStore,
    scope: String,
    resume: Option<String>,
    config_root: PathBuf,
    data_dir: PathBuf,
    database: Option<PathBuf>,
    config: Value,
    rules: Option<String>,
    swarm_root: PathBuf,
    mcp: Value,
    proof: Option<mcp::Proof>,
    mcp_policy: McpPolicy,
    task: bool,
    // None preserves native delegation. A deny must cover the modes ACP offers.
    guarded_modes: Option<Vec<String>>,
    cloud_hostname: Option<String>,
    audit: bool,
}

const LABEL: &str = "OpenCode";
fn invalid(message: &str) -> Error {
    Error::new(ErrorCode::ProfileError, message.to_owned())
}

pub(super) fn plan(input: PlanInput<'_>) -> Result<Box<dyn AcpPlan>> {
    let settings = crate::settings::load()?;
    let params = input.params;
    ensure_no_start_input(params, LABEL)?;
    let task = input.task.is_some();
    if !task {
        validate_source_plan(
            LABEL,
            eliot_plugin::acp::FAMILIES,
            params.source_plan.as_ref(),
        )?;
    }
    let profile = frozen_start_profile(params, LABEL, &settings.auth.integration)?;
    let program = frozen_start_program(profile, LABEL)?;
    let cwd = without_verbatim_prefix(&frozen_start_workspace(params, LABEL)?);
    let mcp_policy = mcp::policy_from_snapshot(profile)?;
    let deny = profile.get("native_subagents").and_then(Value::as_str) != Some("allow");
    let audit = match profile.get("goal_audit_read_only") {
        Some(Value::Bool(flag)) => *flag,
        None => false,
        _ => return Err(invalid("OpenCode read-only policy must be boolean")),
    };
    if audit
        && (task
            || params.resume_from.is_some()
            || profile.get("native_subagents").and_then(Value::as_str) != Some("deny")
            || mcp_policy != McpPolicy::Minimal
            || profile
                .get("setup")
                .is_some_and(|v| !v.as_array().is_some_and(Vec::is_empty)))
    {
        return Err(invalid(
            "OpenCode read-only audit needs a fresh Agent, no setup, minimal MCP and no delegation",
        ));
    }
    let model = params
        .model_override
        .clone()
        .or(optional_profile_text(profile, "model", LABEL)?);
    let effort = if params.model_override.is_some() || params.effort_override.is_some() {
        params.effort_override.clone()
    } else {
        optional_profile_text(profile, "effort", LABEL)?
    };
    if model
        .as_deref()
        .is_some_and(|m| split_provider_model(m).is_none())
        || (task || effort.is_some()) && model.is_none()
    {
        return Err(invalid(
            "OpenCode requires an exact provider/model for Task or effort",
        ));
    }
    let provider = models::start_local_provider(profile)?;
    let pass = profile.get("pass_env");
    if eliot_plugin::session::is_passed_env(&settings.env.config_content, pass) {
        return Err(invalid(
            "OpenCode pass_env cannot include OPENCODE_CONFIG_CONTENT; Swarm owns the isolated configuration",
        ));
    }
    let mut env = target_environment(params.target_environment.as_ref(), pass, LABEL)?;
    if let Some(local) = &provider {
        validate_local_provider_environment(local, pass, &env.variables)?;
        if !model
            .as_deref()
            .and_then(split_provider_model)
            .is_some_and(|(id, m)| {
                local.contains_model(id, m)
                    && effort
                        .as_ref()
                        .is_none_or(|level| local.declares_effort(id, m, level))
            })
        {
            return Err(invalid(
                "OpenCode model or effort is outside the local provider",
            ));
        }
    }
    let store_root = input
        .store_root
        .ok_or_else(|| invalid("OpenCode requires its private store root"))?;
    let swarm_root = store_root
        .parent()
        .ok_or_else(|| invalid("OpenCode store root has no data directory"))?
        .to_owned();
    let data_dir = stable_store_dir(store_root, &params.agent_id)?;
    let config_root = input.root.join(&settings.files.private_config_dir);
    let retained = agent_resume_subject(params, LABEL)?;
    let (scope, resume) = input
        .task
        .and_then(|t| t.native_session.as_ref())
        .map(|s| (s.native_scope.clone(), Some(s.native_ref.clone())))
        .or_else(|| retained.map(|s| (s.native_scope, Some(s.native_ref))))
        .unwrap_or_default();
    let store = if resume.is_some() {
        SessionStore::retained(&scope, &data_dir)?
    } else if provider.is_some() {
        SessionStore::Isolated
    } else {
        SessionStore::fresh(pass)
    };
    if provider.is_some() && store != SessionStore::Isolated {
        return Err(invalid(
            "OpenCode local provider requires its isolated store",
        ));
    }
    let database = store.legacy_database(store_root)?;
    let executable =
        std::env::current_exe().map_err(|_| invalid("Swarm executable unavailable"))?;
    mcp::refuse_owner_project_mcp(
        &cwd,
        &executable,
        eliot_core::parse_snapshot_cloud_hostname(profile).as_deref(),
    )?;
    env.secrets.push(input.credential.into());
    let mcp = if let Some(t) = input.task {
        if PathBuf::from(&t.task_data_root).join("plugins") != store_root {
            return Err(invalid("OpenCode Attempt data root mismatch"));
        }
        env.secrets.push(t.task_credential.clone());
        let bridge = SwarmMcp::for_task(t)?;
        env.variables.retain(|(key, _)| {
            !key.to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("ELIOT_")
        });
        env.variables.extend_from_slice(bridge.environment());
        env.variables
            .push(("ELIOT_HOME".into(), t.task_data_root.clone().into()));
        bridge.entry()?
    } else if audit {
        Value::Null
    } else {
        let bridge = agent_mcp_environment(
            params.mcp_environment.as_ref(),
            &params.agent_id,
            params.generation,
            LABEL,
        )?;
        env.secrets.extend(bridge.secrets);
        SwarmMcp::require(&bridge.variables, &params.agent_id, params.generation)?.entry()?
    };
    let config = provider_config(model.as_deref(), provider.as_ref());
    let e = &settings.env;
    env.variables.retain(|(k, _)| {
        let key = k.to_string_lossy().to_ascii_uppercase();
        !(key == e.xdg_config_home
            || (store != SessionStore::Native && (key == e.xdg_data_home || key == e.database))
            || key == e.config
            || key == e.config_dir
            || key == e.config_content
            || key == e.project_disable)
    });
    env.variables
        .push((e.xdg_config_home.clone().into(), config_root.clone().into()));
    if let Some(home) = store.data_home(&data_dir) {
        env.variables
            .push((e.xdg_data_home.clone().into(), home.into()));
    }
    if let Some(db) = &database {
        env.variables.push((e.database.clone().into(), db.into()));
        env.variables.push((
            e.xdg_state_home.clone().into(),
            db.with_extension(&settings.files.store_state_extension)
                .into(),
        ));
    }
    if provider.is_some() || audit {
        env.variables.push((
            e.project_disable.clone().into(),
            e.project_disable_value.clone().into(),
        ));
    }
    if deny {
        // Inline permissions follow the project layer.
        let mut guard =
            json!({"permissions":[{"action":"subagent","resource":"*","effect":"deny"}]});
        if audit {
            guard["permissions"] = json!([{"action":"*","resource":"*","effect":"deny"},{"action":"read","resource":".","effect":"allow"}]);
        }
        env.variables.push((
            settings.env.config_content.clone().into(),
            guard.to_string().into(),
        ));
    }
    let launch = NativeLaunch {
        program,
        args: settings
            .launch
            .args
            .iter()
            .map(|arg| arg.as_str().into())
            .collect(),
        cwd,
        environment: env.variables,
    };
    Ok(Box::new(Plan {
        settings,
        launch,
        policy: SecretPolicy::new(env.secrets),
        model,
        effort,
        agent: optional_profile_text(profile, "agent", LABEL)?,
        store,
        scope,
        resume,
        config_root,
        data_dir,
        database,
        config,
        rules: params.owner_rules.clone(),
        swarm_root,
        mcp,
        proof: None,
        mcp_policy,
        task,
        guarded_modes: deny.then(Vec::new),
        cloud_hostname: eliot_core::parse_snapshot_cloud_hostname(profile),
        audit,
    }))
}

impl AcpPlan for Plan {
    fn model_scope(&self) -> Option<Vec<String>> {
        let providers = self.config["providers"].as_object()?;
        let (id, provider) = providers.iter().next()?;
        Some(
            provider["models"]
                .as_object()?
                .keys()
                .map(|m| format!("{id}/{m}"))
                .collect(),
        )
    }
    fn prepare(&mut self, deadline: Instant) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let config = self.config_root.join(&self.settings.files.config_dir_name);
            let io = |_| {
                Error::new(
                    ErrorCode::NativeSpawn,
                    "OpenCode private configuration could not be prepared",
                )
            };
            fs::create_dir_all(&config).map_err(io)?;
            fs::create_dir_all(&self.data_dir).map_err(io)?;
            fs::write(
                config.join(&self.settings.files.config_file),
                self.config.to_string(),
            )
            .map_err(io)?;
            if !self.audit {
                if let Some(rules) = &self.rules {
                    fs::write(config.join(&self.settings.files.agents_file), rules).map_err(io)?;
                }
                let target = config
                    .join(&self.settings.files.skills_dir)
                    .join(skill::SKILL_NAME);
                fs::create_dir_all(&target).map_err(io)?;
                for file in [skill::SKILL_FILE, skill::SKILL_REFERENCE_FILE] {
                    let text =
                        skill::read_skill_file(&skill::skill_dir(&self.swarm_root).join(file))
                            .map_err(|_| invalid("OpenCode coordination skill unavailable"))?;
                    fs::write(target.join(file), text).map_err(io)?;
                }
                if self.task || self.mcp_policy == McpPolicy::Minimal {
                    self.proof = Some(mcp::Proof::issue(&mut self.mcp)?);
                }
            }
            let context = ReaderContext {
                workspace: &self.launch.cwd,
                environment: &self.launch.environment,
                config_home: Some(&self.config_root),
                data_home: self.store.data_home(&self.data_dir),
                database: self.database.as_deref(),
                local_provider: false,
            };
            self.scope = self
                .store
                .bind_scope(
                    &self.launch.program,
                    &context,
                    &self.data_dir,
                    self.resume.as_ref().map(|_| self.scope.as_str()),
                    deadline,
                )
                .await?;
            self.verify_configuration(&context, deadline).await?;
            if let Some(modes) = &mut self.guarded_modes {
                let agents = read_policy(
                    &context,
                    &self.launch.program,
                    &self.settings.launch.debug_group,
                    &self.settings.launch.agents_operation,
                    deadline,
                )
                .await?;
                for agent in agents {
                    if agent["mode"] == "subagent" || agent["hidden"] == true {
                        continue;
                    }
                    let id = agent["id"]
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .ok_or_else(|| invalid("OpenCode agent has no identity"))?;
                    if !agent["permissions"]
                        .as_array()
                        .is_some_and(|rules| guarded(rules, self.audit))
                    {
                        return Err(invalid(
                            "OpenCode resolved agent permissions override the frozen deny",
                        ));
                    }
                    modes.push(id.to_owned());
                }
                if modes.is_empty() {
                    return Err(invalid("OpenCode returned no selectable agents to verify"));
                }
            }
            Ok(())
        })
    }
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
    fn mcp_server_entry(&self) -> Result<Value> {
        Ok(self.mcp.clone())
    }
    fn verify_mcp(&self, until: Instant) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if let Some(proof) = &self.proof {
                // This is a local admission refusal, not a lost ACP reply. No
                // prompt has been sent and no Task session has been published.
                proof.verify(until).await.map_err(|error| {
                    if self.task {
                        error.with_code(ErrorCode::ProfileError)
                    } else {
                        error
                    }
                })?;
            }
            Ok(())
        })
    }
    fn check_session(&self, _: &InitializeResult, session: &SessionResult) -> Result<Value> {
        if session.session_id.trim().is_empty() {
            return Err(invalid("OpenCode omitted the session id"));
        }
        let options = session.config_options.as_deref().unwrap_or_default();
        let current = |id: &str| {
            options
                .iter()
                .find(|o| o.id == id)
                .and_then(|o| o.current_value_str())
        };
        let model = current(&self.settings.launch.model_option)
            .ok_or_else(|| invalid("OpenCode omitted the model selector"))?;
        let deny_verified = if let Some(verified) = &self.guarded_modes {
            let mode = options
                .iter()
                .find(|option| option.id == self.settings.launch.mode_option)
                .ok_or_else(|| invalid("OpenCode omitted the agent selector"))?;
            let offered = mode.option_values();
            if offered.is_empty()
                || offered.iter().any(|(id, _)| !verified.contains(id))
                || mode
                    .current_value_str()
                    .is_none_or(|id| !verified.iter().any(|v| v == id))
                || self.agent.as_ref().is_some_and(|id| !verified.contains(id))
            {
                return Err(invalid(
                    "OpenCode agent selection differs from the verified permissions",
                ));
            }
            true
        } else {
            false
        };
        let points = if self.audit {
            vec![]
        } else {
            vec![InjectPoint::NextInput]
        };
        Ok(
            json!({"model":model,"thought_level":current(&self.settings.launch.effort_option),"cwd":self.launch.cwd,
            "context_points":points,"native_subagents":if deny_verified{"deny"}else{"allow"},
            "goal_audit_read_only":self.audit,"goal_audit_read_only_verified":self.audit && deny_verified,
            "native_subagents_verified":deny_verified,"mcp_policy":self.mcp_policy.as_str(),
            "mcp_servers_verified":self.proof.is_some(),
            "mcp_servers":self.proof.as_ref().map(|_|json!([{"name":eliot_plugin::native_cli::WORKER_SWARM_MCP_SERVER_NAME,"status":"connected"}]))}),
        )
    }
    fn config_writes(&self) -> Vec<(String, String)> {
        [
            (self.settings.launch.model_option.as_str(), &self.model),
            (self.settings.launch.effort_option.as_str(), &self.effort),
            (self.settings.launch.mode_option.as_str(), &self.agent),
        ]
        .into_iter()
        .filter_map(|(k, v)| v.clone().map(|x| (k.to_owned(), x)))
        .collect()
    }
    fn mode(&self) -> Option<&str> {
        None
    }
    fn requested(&self) -> Value {
        json!({"model":self.model,"effort":self.effort,"cwd":self.launch.cwd})
    }
    fn effective_target(&self) -> (String, Option<String>) {
        (self.model.clone().unwrap_or_default(), self.effort.clone())
    }
}

impl Plan {
    // ACP accepts extra servers but has no inventory of the layers already
    // loaded by OpenCode. Check the same CLI and frozen paths before attaching.
    async fn verify_configuration(
        &self,
        context: &ReaderContext<'_>,
        until: Instant,
    ) -> Result<()> {
        let docs = read_policy(
            context,
            &self.launch.program,
            &self.settings.launch.api_group,
            &self.settings.launch.config_get_operation,
            until,
        )
        .await?;
        let executable =
            std::env::current_exe().map_err(|_| invalid("Swarm executable unavailable"))?;
        let mut own_config = false;
        for doc in &docs {
            if doc["type"] != "document" {
                continue;
            }
            own_config |= doc["path"].as_str().is_some_and(|path| {
                eliot_plugin::session::paths_equal(
                    std::path::Path::new(path),
                    &self
                        .config_root
                        .join(&self.settings.files.config_dir_name)
                        .join(&self.settings.files.config_file),
                )
            });
            let info = &doc["info"];
            let entries =
                crate::project_mcp::project_entries(info, "effective configuration".into())?;
            // Owner identities stay refused even when disabled; foreign
            // servers are refused only when enabled, for minimal and Task.
            if !crate::project_mcp::find_owner_entries(
                &entries,
                executable.to_str(),
                self.cloud_hostname.as_deref(),
            )
            .is_empty()
                || entries.iter().any(|entry| {
                    !entry.disabled
                        && (self.task
                            || self.mcp_policy == McpPolicy::Minimal
                            || eliot_core::is_swarm_reserved_server_name(&entry.name))
                })
            {
                return Err(invalid(
                    "OpenCode effective configuration contains an unapproved MCP server",
                ));
            }
        }
        if !own_config {
            return Err(invalid("OpenCode did not load its private configuration"));
        }
        Ok(())
    }
}

// OpenCode 2.5.1 appends agent permissions after the root layer. A later
// narrow grant or ask can reopen a single child; a narrow deny cannot.
fn guarded(rules: &[Value], audit: bool) -> bool {
    for rule in rules.iter().rev() {
        let Some(action) = rule["action"].as_str() else {
            return false;
        };
        if rule["effect"] == "deny" {
            if rule["resource"] == "*" && (action == "*" || !audit && action == "subagent") {
                return true;
            }
        } else if audit {
            if action != "read" || rule["resource"] != "." || rule["effect"] != "allow" {
                return false;
            }
        } else if action.eq_ignore_ascii_case("subagent") || action.contains(['*', '?']) {
            // Do not guess whether a vendor wildcard excludes subagent.
            return false;
        }
    }
    false
}

async fn read_policy(
    context: &ReaderContext<'_>,
    program: &std::ffi::OsStr,
    group: &str,
    operation: &str,
    until: Instant,
) -> Result<Vec<Value>> {
    use eliot_plugin::native_cli::{BoundedReadLabels, run_bounded_utf8};
    let settings = crate::settings::load()?;
    let mut command = context.command(program);
    command.args([group, operation, settings.launch.standalone_flag.as_str()]);
    let raw = run_bounded_utf8(
        command,
        eliot_plugin::owner_scan::MAX_SCAN_BYTES,
        until,
        &BoundedReadLabels {
            start: "OpenCode configuration reader could not start",
            deadline: "OpenCode configuration read did not finish",
            unreadable: "OpenCode configuration unreadable",
            status: "OpenCode configuration refused",
        },
    )
    .await?;
    serde_json::from_str(&raw).map_err(|_| invalid("OpenCode configuration readback is invalid"))
}
