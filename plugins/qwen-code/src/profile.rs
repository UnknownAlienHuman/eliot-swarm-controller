//! The frozen Qwen Code launch plan and its session checks.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

use eliot_core::{Error, ErrorCode, McpPolicy, Result, SecretPolicy};
use eliot_plugin::{
    acp::{
        InitializeResult, SessionResult,
        mcp::SwarmMcp,
        vendor::{AcpPlan, ConfigureTarget, PlanInput},
    },
    native_cli::WORKER_SWARM_MCP_SERVER_NAME,
    native_transport::NativeLaunch,
    session::{frozen_start_workspace, optional_profile_text},
};
use serde_json::{Value, json};

/// "must be a, b, or c" for a settings dictionary.
pub(crate) fn must_be(values: &[String]) -> String {
    match values {
        [] => "must be set".to_owned(),
        [only] => format!("must be {only}"),
        _ => format!(
            "must be {}, or {}",
            values[..values.len() - 1].join(", "),
            values[values.len() - 1]
        ),
    }
}

pub(crate) const EFFORT_OPTION: &str = "reasoning_effort";
const LABEL: &str = "Qwen Code";

pub(crate) struct Plan {
    settings: crate::settings::QwenSettings,
    launch: NativeLaunch,
    policy: SecretPolicy,
    model: Option<String>,
    effort: Option<String>,
    effective_base: String,
    effective_level: Option<String>,
    scope: String,
    resume: Option<String>,
    swarm_mcp: SwarmMcp,
    mcp_policy: McpPolicy,
    mcp_allow: Vec<String>,
    mode: Option<String>,
}

pub(crate) fn plan(input: PlanInput<'_>) -> Result<Box<dyn AcpPlan>> {
    Ok(Box::new(Plan::build(&input)?))
}

impl Plan {
    fn build(input: &PlanInput<'_>) -> Result<Self> {
        let settings = crate::settings::load()?;
        let dictionaries = &settings.dictionaries;
        let params = input.params;
        let task = input.task;
        let profile = input.profile()?;
        let model = optional_profile_text(profile, "model", LABEL)?;
        let effort = optional_profile_text(profile, "effort", LABEL)?;
        if effort
            .as_deref()
            .is_some_and(|effort| !dictionaries.efforts.iter().any(|known| known == effort))
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!("Qwen Code effort {}", must_be(&dictionaries.efforts)),
            ));
        }
        let mode = optional_profile_text(profile, "mode", LABEL)?;
        if mode
            .as_deref()
            .is_some_and(|mode| !dictionaries.modes.iter().any(|known| known == mode))
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!("Qwen Code mode {}", must_be(&dictionaries.modes)),
            ));
        }
        let mcp_policy = McpPolicy::parse_snapshot(profile)?;
        let mcp_allow = eliot_core::parse_snapshot_allow_list(profile)?;
        let program = optional_profile_text(profile, "cmd", LABEL)?.ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Qwen Code requires an explicit JavaScript runtime as cmd",
            )
        })?;
        let program = PathBuf::from(program);
        let entry_extension = Path::new(&settings.files.entry_file)
            .extension()
            .and_then(|extension| extension.to_str());
        if program
            .file_stem()
            .and_then(|stem| stem.to_str())
            .is_some_and(|stem| stem.eq_ignore_ascii_case(&settings.install.exe_stem))
            || program
                .extension()
                .and_then(|extension| extension.to_str())
                .is_some_and(|extension| {
                    entry_extension.is_some_and(|known| extension.eq_ignore_ascii_case(known))
                })
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Qwen Code cmd must name the JavaScript runtime (node or bun) that runs cli-entry.js, not the qwen shim or the script",
            ));
        }
        let entry = crate::install::entry_for(&program).ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Qwen Code cli-entry.js beside the pinned runtime is unavailable",
            )
        })?;
        // Node cannot resolve a Windows verbatim working directory.
        let cwd = eliot_plugin::acp::env::without_verbatim_prefix(&frozen_start_workspace(
            params, LABEL,
        )?);
        let (environment, swarm_mcp) = input.environment(profile.get("pass_env"))?;
        let scope = native_scope(&settings, &environment.variables)?;
        let resume = input.resume()?;
        if resume
            .as_ref()
            .is_some_and(|subject| subject.native_scope != scope)
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Qwen Code resume scope differs from the selected native home",
            ));
        }
        let resume = resume.map(|subject| subject.native_ref);
        let args = native_args(&settings, &entry, task.is_some(), mcp_policy, &mcp_allow);
        // A retained configure overlay realigns a resumed session; otherwise
        // the frozen profile values apply. Advertised values pass verbatim.
        let effective_base = params
            .model_override
            .clone()
            .or_else(|| model.clone())
            .unwrap_or_default();
        let effective_level = params.effort_override.clone().or_else(|| effort.clone());
        if effective_level
            .as_deref()
            .is_some_and(|level| !dictionaries.efforts.iter().any(|known| known == level))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Qwen Code retained configure effort is not a reasoning effort",
            ));
        }
        Ok(Self {
            settings,
            launch: NativeLaunch {
                program: program.into_os_string(),
                args,
                cwd,
                environment: environment.variables,
            },
            policy: SecretPolicy::new(environment.secrets),
            model,
            effort,
            effective_base,
            effective_level,
            scope,
            resume,
            swarm_mcp,
            mcp_policy,
            mcp_allow,
            mode,
        })
    }
}

/// `<cli-entry.js> --acp`. A Task records its chat so the same native session
/// can be resumed after a stop or daemon restart. Minimal MCP keeps only the
/// scoped Swarm server and the profile's allow list.
fn native_args(
    settings: &crate::settings::QwenSettings,
    entry: &Path,
    task: bool,
    mcp: McpPolicy,
    allow: &[String],
) -> Vec<OsString> {
    let mut args = vec![entry.as_os_str().to_owned()];
    args.extend(
        settings
            .launch
            .args
            .iter()
            .map(|arg| OsString::from(arg.as_str())),
    );
    if task {
        args.push(OsString::from(&settings.launch.chat_recording_flag));
    }
    if mcp == McpPolicy::Minimal {
        for name in
            std::iter::once(WORKER_SWARM_MCP_SERVER_NAME).chain(allow.iter().map(String::as_str))
        {
            args.push(OsString::from(
                &settings.launch.allowed_mcp_server_names_flag,
            ));
            args.push(OsString::from(name));
        }
    }
    args
}

/// The native session store: `QWEN_HOME`, else `~/.qwen`.
fn native_scope(
    settings: &crate::settings::QwenSettings,
    environment: &[(OsString, OsString)],
) -> Result<String> {
    let lookup = |name: &str| {
        environment
            .iter()
            .find(|(key, _)| {
                if cfg!(windows) {
                    key.to_string_lossy().eq_ignore_ascii_case(name)
                } else {
                    key.as_os_str() == std::ffi::OsStr::new(name)
                }
            })
            .map(|(_, value)| value.clone())
            .or_else(|| std::env::var_os(name))
            .filter(|value| !value.is_empty())
    };
    let files = &settings.files;
    let home = lookup(&files.home_env)
        .map(PathBuf::from)
        .or_else(|| {
            files
                .home_fallback_envs
                .iter()
                .find_map(|name| lookup(name))
                .map(|home| PathBuf::from(home).join(&files.home_dir))
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Qwen Code native home is unavailable",
            )
        })?;
    let home = std::fs::canonicalize(&home).unwrap_or(home);
    let home = eliot_plugin::acp::env::without_verbatim_prefix(&home)
        .to_string_lossy()
        .into_owned();
    Ok(format!(
        "{}{}",
        files.scope_prefix,
        if cfg!(windows) {
            home.to_lowercase()
        } else {
            home
        }
    ))
}

fn advertised_current(session: &SessionResult, id: &str) -> Option<(String, Vec<String>)> {
    let option = session
        .config_options
        .as_ref()?
        .iter()
        .find(|option| option.id == id)?;
    let values = option
        .option_values()
        .into_iter()
        .map(|(value, _)| value)
        .collect();
    Some((option.current_value_str()?.to_owned(), values))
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

    fn mcp_server_entry(&self) -> Result<Value> {
        self.swarm_mcp.entry()
    }

    /// Prove the exact session and the model selector. The effort selector
    /// is optional: a model without reasoning control advertises none.
    fn check_session(&self, init: &InitializeResult, session: &SessionResult) -> Result<Value> {
        if session.session_id.trim().is_empty()
            || self
                .resume
                .as_ref()
                .is_some_and(|expected| expected != &session.session_id)
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Qwen Code ACP session did not prove the requested session",
            ));
        }
        let options = session.config_options.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Qwen Code ACP session advertised no config options",
            )
        })?;
        let protocol = &self.settings.protocol;
        for (id, category) in [
            (&protocol.model_option, &protocol.model_category),
            (&protocol.effort_option, &protocol.effort_category),
        ] {
            if let Some(option) = options.iter().find(|option| &option.id == id)
                && (option.category.as_deref() != Some(category.as_str())
                    || option.kind != protocol.select_kind)
            {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Qwen Code ACP selector did not match its advertised category",
                ));
            }
        }
        let (current_model, models) =
            advertised_current(session, &self.settings.protocol.model_option).ok_or_else(|| {
                Error::new(
                    ErrorCode::Unknown,
                    "Qwen Code ACP session did not prove its model selector",
                )
            })?;
        let model = if self.effective_base.is_empty() {
            if !models.contains(&current_model) {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Qwen Code native default model is not advertised",
                ));
            }
            current_model
        } else {
            self.effective_base.clone()
        };
        let thought_level = self.effective_level.clone().or_else(|| {
            advertised_current(session, &self.settings.protocol.effort_option)
                .map(|(current, _)| current)
        });
        Ok(json!({
            "protocol_version": init.protocol_version,
            "native_version": init.agent_info.as_ref().and_then(|info| info.get("version")),
            "model": model,
            "requested_model": self.model,
            "thought_level": thought_level,
            "cwd": self.launch.cwd,
            "session_id": session.session_id,
            "mode": session.modes.as_ref().map(|modes| modes.current_mode_id.clone()),
            "mcp_servers": null,
            "mcp_servers_verified": false,
            "swarm_mcp_offered": true,
            "mcp": self.mcp_policy.as_str(),
            "mcp_allow": self.mcp_allow,
        }))
    }

    fn config_writes(&self) -> Vec<(String, String)> {
        let mut writes = Vec::new();
        if !self.effective_base.is_empty() {
            writes.push((
                self.settings.protocol.model_option.clone(),
                self.effective_base.clone(),
            ));
        }
        if let Some(level) = self.effective_level.clone() {
            writes.push((self.settings.protocol.effort_option.clone(), level));
        }
        writes
    }

    fn mode(&self) -> Option<&str> {
        self.mode.as_deref()
    }

    fn requested(&self) -> Value {
        json!({"model": self.model, "effort": self.effort, "cwd": self.launch.cwd,
            "mode": self.mode, "transport": "acp", "mcp": self.mcp_policy.as_str(),
            "mcp_allow": self.mcp_allow})
    }

    fn effective_target(&self) -> (String, Option<String>) {
        (self.effective_base.clone(), self.effective_level.clone())
    }
}

/// Resolve one `configure` request. Model ids pass verbatim: a Qwen model
/// is a provider, protocol and base URL, so no suffix is parsed.
pub(crate) fn resolve_configure_target(
    args: &Value,
    current_base: &str,
    current_level: Option<&str>,
) -> Result<ConfigureTarget> {
    let settings = crate::settings::load()?;
    let args = args.as_object().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Qwen Code configure args must be a JSON object",
        )
    })?;
    for key in args.keys() {
        if !matches!(key.as_str(), "model" | "effort") {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("configure does not support {key}"),
            ));
        }
    }
    let base = match args.get("model") {
        None | Some(Value::Null) => current_base.to_owned(),
        Some(Value::String(model)) if !model.trim().is_empty() => model.clone(),
        _ => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Qwen Code configure requires a non-empty model",
            ));
        }
    };
    let level = match args.get("effort") {
        None | Some(Value::Null) => current_level.map(str::to_owned),
        Some(Value::String(effort))
            if settings
                .dictionaries
                .efforts
                .iter()
                .any(|known| known == effort) =>
        {
            Some(effort.clone())
        }
        _ => {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!(
                    "Qwen Code configure effort {}",
                    must_be(&settings.dictionaries.efforts)
                ),
            ));
        }
    };
    if args.get("model").is_none_or(Value::is_null) && args.get("effort").is_none_or(Value::is_null)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Qwen Code configure requires model and/or effort",
        ));
    }
    if base.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Qwen Code configure requires a non-empty model",
        ));
    }
    Ok(ConfigureTarget {
        effective_model: base.clone(),
        base,
        level,
    })
}

/// Named profile settings for Qwen Code.
pub(crate) const MAPPING: eliot_core::api::native_profile::NativeProfileMapping =
    eliot_core::api::native_profile::NativeProfileMapping {
        name: LABEL,
        model: None,
        effort: eliot_core::api::native_profile::ProfileEffort::Adapter,
        fields: profile_fields,
        route: None,
        mcp_minimal: true,
        mcp_allow: true,
        control_before_mcp: false,
    };

fn profile_fields(
    entry: &eliot_core::api::native_profile::NativeProfileInput<'_>,
    snapshot: &mut serde_json::Map<String, Value>,
) -> eliot_core::api::native_profile::NativeProfileResult<()> {
    use eliot_plugin::capabilities::{reject_unmapped_native_fields, validated_native_choice};
    // The dictionaries are settings: a mode or effort the owner added
    // under [harness.qwen-code] validates here without a rebuild. On a
    // broken override the original dictionary keeps working and the
    // fallible reads report the bad key.
    let dictionaries = crate::settings::load_or_defaults().dictionaries;
    let efforts: Vec<&str> = dictionaries.efforts.iter().map(String::as_str).collect();
    let modes: Vec<&str> = dictionaries.modes.iter().map(String::as_str).collect();
    let effort = validated_native_choice(
        "effort",
        entry.effort,
        &efforts,
        &must_be(&dictionaries.efforts),
        ErrorCode::ProfileError,
    )?;
    let mode = validated_native_choice(
        "mode",
        entry.mode,
        &modes,
        &must_be(&dictionaries.modes),
        ErrorCode::ProfileError,
    )?;
    let no_mapping = "Qwen Code has no mapping for this preset; use mode";
    reject_unmapped_native_fields(&[
        ("approval", entry.approval.is_some(), no_mapping),
        (
            "collaboration_mode",
            entry.collaboration_mode.is_some(),
            no_mapping,
        ),
        ("permissions", entry.permissions.is_some(), no_mapping),
        (
            "approval_policy",
            entry.approval_policy.is_some(),
            no_mapping,
        ),
        (
            "auth_integration",
            entry.auth_integration.is_some(),
            no_mapping,
        ),
        (
            "dangerously_skip_permissions",
            entry.dangerously_skip_permissions.is_some(),
            no_mapping,
        ),
    ])?;
    if let Some(mode) = mode {
        snapshot.insert("mode".to_owned(), Value::String(mode.to_owned()));
    }
    if let Some(effort) = effort {
        snapshot.insert("effort".to_owned(), Value::String(effort.to_owned()));
    }
    Ok(())
}
