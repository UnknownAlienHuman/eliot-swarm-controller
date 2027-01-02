use std::{ffi::OsString, path::PathBuf};

use eliot_core::{Error, ErrorCode, McpPolicy, Result, SecretPolicy};
use eliot_plugin::{
    acp::{
        InitializeResult, SessionResult,
        env::without_verbatim_prefix,
        mcp::SwarmMcp,
        vendor::{AcpPlan, BoxFuture, PlanInput},
    },
    native_cli::WORKER_SWARM_MCP_SERVER_NAME,
    native_transport::NativeLaunch,
    session::{frozen_start_program, frozen_start_workspace, optional_profile_text},
};
use serde_json::{Value, json};

use crate::{LABEL, capabilities, settings};

/// Login, readers and resumed sessions share one native store per Swarm data root.
pub(crate) fn home() -> Result<PathBuf> {
    eliot_plugin::harness_settings::config_file()
        .map(|path| without_verbatim_prefix(&path.with_file_name(crate::NAME)))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Missing Swarm data root for Grok Build",
            )
        })
}

pub(crate) fn environment(home: PathBuf) -> [(OsString, OsString); 2] {
    [
        ("GROK_HOME".into(), home.into_os_string()),
        // Otherwise Grok's personal-account cleanup removes our MCP policy.
        ("GROK_MANAGED_CONFIG".into(), "false".into()),
    ]
}

pub(crate) fn agent_args(full: bool) -> Result<Vec<OsString>> {
    let mut args: Vec<_> = settings::load()?
        .agent_args
        .into_iter()
        .map(OsString::from)
        .collect();
    if full {
        args.push("--always-approve".into());
    }
    args.push("stdio".into());
    Ok(args)
}

struct Plan {
    launch: NativeLaunch,
    policy: SecretPolicy,
    scope: String,
    resume: Option<String>,
    mcp: SwarmMcp,
    model: Option<String>,
    effort: Option<String>,
    full: bool,
}

pub(crate) fn plan(input: PlanInput<'_>) -> Result<Box<dyn AcpPlan>> {
    let profile = input.profile()?;
    if McpPolicy::parse_snapshot(profile)? != McpPolicy::Minimal {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Grok Build requires mcp = \"minimal\"",
        ));
    }
    let home = home()?;
    let scope = format!("grok-home:{}", home.display());
    let resume = input.resume()?;
    if resume
        .as_ref()
        .is_some_and(|subject| subject.native_scope != scope)
    {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Grok Build session belongs to another native home",
        ));
    }
    let (mut env, mcp) = input.environment(profile.get("pass_env"))?;
    env.variables.extend(environment(home));
    let full = capabilities::full(profile);
    let params = input.params;
    Ok(Box::new(Plan {
        launch: NativeLaunch {
            program: frozen_start_program(profile, LABEL)?,
            args: agent_args(full)?,
            cwd: without_verbatim_prefix(&frozen_start_workspace(params, LABEL)?),
            environment: env.variables,
        },
        policy: SecretPolicy::new(env.secrets),
        scope,
        resume: resume.map(|subject| subject.native_ref),
        mcp,
        model: params
            .model_override
            .clone()
            .or(optional_profile_text(profile, "model", LABEL)?),
        effort: params
            .effort_override
            .clone()
            .or(optional_profile_text(profile, "effort", LABEL)?),
        full,
    }))
}

impl AcpPlan for Plan {
    fn prepare(&mut self, _: tokio::time::Instant) -> BoxFuture<'_, Result<()>> {
        Box::pin(async {
            // Grok merges the client's list with project, plugin and imported MCP.
            // Its native policy filters the merged list, including on resume.
            let dir = home()?;
            let policy = dir.join("managed_config.toml");
            let failure = || {
                Error::new(
                    ErrorCode::PlatformIo,
                    "Cannot install Grok Build MCP policy",
                )
            };
            std::fs::create_dir_all(dir).map_err(|_| failure())?;
            if !policy.exists() {
                let contents = format!(
                    r#"allow_managed_mcp_servers_only = true
allowed_mcp_servers = [{{ server_name = "{WORKER_SWARM_MCP_SERVER_NAME}" }}]
[managed_mcps]
enabled = false
gateway_tools_enabled = false
"#
                );
                eliot_plugin::install::write_new_file(
                    &policy,
                    contents.as_bytes(),
                    failure,
                    failure,
                )?;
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
    fn mcp(&self) -> Option<&SwarmMcp> {
        Some(&self.mcp)
    }
    fn mode(&self) -> Option<&str> {
        None
    }

    fn requested(&self) -> Value {
        json!({"model": self.model, "effort": self.effort, "cwd": self.launch.cwd,
               "mode": if self.full { "always-approve" } else { "ask" },
               "transport": "acp", "mcp": "minimal"})
    }

    fn effective_target(&self) -> (String, Option<String>) {
        (self.model.clone().unwrap_or_default(), self.effort.clone())
    }

    fn check_session(&self, init: &InitializeResult, session: &SessionResult) -> Result<Value> {
        let model = session
            .selector("model", "model", "select")?
            .and_then(|option| option.current_value_str());
        let effort = session
            .selector(
                &eliot_plugin::acp::vendor::settings().effort_option,
                "thought_level",
                "select",
            )?
            .and_then(|option| option.current_value_str());
        Ok(json!({
            "protocol_version": init.protocol_version, "session_id": session.session_id,
            "model": model, "thought_level": effort, "cwd": self.launch.cwd,
            "mcp": "minimal", "swarm_mcp_offered": true,
        }))
    }

    // Use the same ACP selectors for fresh and resumed sessions. The driver
    // checks the advertised levels after switching model and verifies both echoes.
    fn config_writes(&self) -> Vec<(String, String)> {
        let mut writes = Vec::new();
        if let Some(model) = &self.model {
            writes.push(("model".into(), model.clone()));
        }
        if let Some(level) = &self.effort {
            writes.push((
                eliot_plugin::acp::vendor::settings().effort_option.clone(),
                level.clone(),
            ));
        }
        writes
    }
}
