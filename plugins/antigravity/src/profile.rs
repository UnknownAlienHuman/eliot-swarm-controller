use eliot_core::ErrorCode;
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

use eliot_core::{Error, Result, SecretPolicy};
use eliot_plugin::{
    native_transport::NativeLaunch,
    session::{frozen_start_workspace, optional_profile_text},
};
use serde_json::{Value, json};

use eliot_plugin::acp::env::without_verbatim_prefix;
use eliot_plugin::acp::{
    InitializeResult, SessionResult,
    vendor::{AcpPlan, ConfigureTarget, OwnedNativeConfig, PlanInput},
};

pub(crate) struct Plan {
    pub launch: NativeLaunch,
    pub policy: SecretPolicy,
    pub model: Option<String>,
    requested_effort: Option<String>,
    /// Native realignment target: the inherited overlay's effective base
    /// model and thought level on a resume that carries them, else the
    /// frozen profile translation. `requested()` stays frozen; these drive
    /// the ACP writes, the readback, and the Session's tracked selectors.
    effective_base: String,
    effective_level: Option<String>,
    pub scope: String,
    pub resume: Option<String>,
    pub hook_discovery: PathBuf,
    pub swarm_mcp: eliot_plugin::acp::mcp::SwarmMcp,
    pub mcp_policy: eliot_core::McpPolicy,
    pub mcp_allow: Vec<String>,
    pub mcp_root: Option<PathBuf>,
    mode: Option<String>,
    skip_permissions: bool,
    settings: crate::settings::AntigravitySettings,
}

impl Plan {
    pub(crate) fn build(input: &PlanInput<'_>) -> Result<Self> {
        let params = input.params;
        let task = input.task;
        if task.is_some() && input.hook_token.is_none() {
            return Err(Error::new(
                ErrorCode::Internal,
                "Antigravity Task start has no hook token",
            ));
        }
        let settings = crate::settings::load()?;
        let hook_discovery_dir = without_verbatim_prefix(input.root);
        let profile = input.profile()?;
        let model = optional_profile_text(profile, "model", "Antigravity")?;
        let effort = optional_profile_text(profile, "effort", "Antigravity")?;
        if effort.as_deref().is_some_and(|effort| {
            !settings
                .dictionaries
                .efforts
                .iter()
                .any(|known| known == effort)
        }) {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!(
                    "Antigravity effort {}",
                    crate::profile_config::must_be(&settings.dictionaries.efforts)
                ),
            ));
        }
        let mcp_policy = eliot_core::McpPolicy::parse_snapshot(profile)?;
        let mcp_allow = eliot_core::parse_snapshot_allow_list(profile)?;
        let program = optional_profile_text(profile, "cmd", "Antigravity")?.ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Antigravity requires an explicit executable",
            )
        })?;
        let cwd = frozen_start_workspace(params, "Antigravity")?;
        let mode = optional_profile_text(profile, "mode", "Antigravity")?;
        if mode.as_deref().is_some_and(|mode| {
            !settings
                .dictionaries
                .modes
                .iter()
                .any(|known| known == mode)
        }) {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!(
                    "Antigravity mode {}",
                    crate::profile_config::must_be(&settings.dictionaries.modes)
                ),
            ));
        }
        let skip_permissions = match profile.get("dangerously_skip_permissions") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(value)) => *value,
            _ => {
                return Err(Error::new(
                    ErrorCode::ProfileError,
                    "Antigravity dangerously_skip_permissions must be boolean",
                ));
            }
        };
        let (environment, swarm_mcp) = input.environment(profile.get("pass_env"))?;
        let resume = input.resume()?;
        let mut scope = config_scope(&environment.variables, &settings.launch)?;
        let mcp_root = if mcp_policy == eliot_core::McpPolicy::Minimal {
            if !params
                .agent_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "Antigravity Agent id cannot name a config directory",
                ));
            }
            let parent = hook_discovery_dir.parent().ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "Antigravity config parent is unavailable",
                )
            })?;
            let root = if task.is_some() {
                // A replacement Task Runtime retains the Attempt and its
                // generation. The namespace comparison below also binds the
                // resumed session to this exact derived private location.
                parent.join(format!(
                    "{}-g{}{}",
                    params.agent_id, params.generation, settings.launch.isolated_suffix
                ))
            } else {
                isolated_gemini_root(
                    parent,
                    &params.agent_id,
                    params.generation,
                    &scope,
                    resume.as_ref().map(|subject| subject.native_scope.as_str()),
                    &settings.launch.isolated_suffix,
                )?
            };
            Some(root)
        } else {
            None
        };
        if let Some(root) = &mcp_root {
            let root = root.to_string_lossy();
            scope.push_str(&format!(
                "{}{}",
                settings.launch.isolated_scope_marker,
                if cfg!(windows) {
                    root.to_lowercase()
                } else {
                    root.into_owned()
                }
            ));
        }
        if resume
            .as_ref()
            .is_some_and(|subject| subject.native_scope != scope)
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Antigravity resume scope differs from the selected config namespace",
            ));
        }
        let resume = resume.map(|subject| subject.native_ref);
        if !hook_discovery_dir.is_absolute() || !hook_discovery_dir.is_dir() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity hook discovery directory is unavailable",
            ));
        }
        let mut args = native_args(skip_permissions, &hook_discovery_dir, &settings.launch);
        if let Some(root) = &mcp_root {
            args.extend([
                OsString::from(&settings.launch.gemini_dir_flag),
                without_verbatim_prefix(root).into_os_string(),
            ]);
        }
        // The native realignment target: the inherited overlay's effective
        // values on a resume that carries them (the retained session
        // already runs them), else the frozen profile translation. A
        // carried effort names a thought level it must spell exactly;
        // retained data that does not is corruption, never guessed.
        let (effective_base, effective_level) = if params.model_override.is_none()
            && params.effort_override.is_none()
        {
            let (base, suffix_level) = model.as_deref().map(translate_model).unwrap_or_default();
            (base, effort.clone().or(suffix_level))
        } else {
            let base = params
                .model_override
                .as_deref()
                .map(|model| translate_model(model).0)
                .unwrap_or_else(|| model.as_deref().map(translate_model).unwrap_or_default().0);
            let level = params
                .effort_override
                .clone()
                .or_else(|| {
                    params
                        .model_override
                        .as_deref()
                        .and_then(|model| translate_model(model).1)
                })
                .or_else(|| effort.clone());
            if level.as_deref().is_some_and(|level| {
                !settings
                    .dictionaries
                    .efforts
                    .iter()
                    .any(|known| known == level)
            }) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Antigravity retained configure effort is not a thought level",
                ));
            }
            if base.trim().is_empty() {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Antigravity retained configure model is empty",
                ));
            }
            (base, level)
        };
        Ok(Self {
            launch: NativeLaunch {
                program: program.into(),
                args,
                cwd,
                environment: environment.variables,
            },
            policy: SecretPolicy::new(environment.secrets),
            model,
            requested_effort: effort,
            effective_base,
            effective_level,
            scope,
            resume,
            hook_discovery: hook_discovery_dir,
            swarm_mcp,
            mcp_policy,
            mcp_allow,
            mcp_root,
            mode,
            skip_permissions,
            settings,
        })
    }

    fn native_roots(&self) -> Value {
        json!({"workspace": self.launch.cwd, "hook_discovery": self.hook_discovery})
    }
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

    fn hook_discovery(&self) -> Option<&Path> {
        Some(&self.hook_discovery)
    }

    fn install_native_config(&self, instance: &Path) -> Result<Option<Box<dyn OwnedNativeConfig>>> {
        Ok(crate::mcp::install(self, instance)?
            .map(|config| Box::new(config) as Box<dyn OwnedNativeConfig>))
    }

    /// Verify the ACP `initialize` + `session/new|load` facts against the
    /// frozen plan: a non-empty session id (the exact retained id on resume),
    /// and the model/thought-level selectors the translation below depends
    /// on. The reported protocol version is metadata, not an equality gate.
    /// Permissions and cwd are launch facts (the ACP
    /// server is spawned in the workspace with the profile environment);
    /// the session object itself echoes neither, so cwd is proven by the
    /// launch, not by a response field.
    fn check_session(&self, init: &InitializeResult, session: &SessionResult) -> Result<Value> {
        if session.session_id.trim().is_empty()
            || self
                .resume
                .as_ref()
                .is_some_and(|expected| expected != &session.session_id)
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Antigravity ACP session did not prove the requested conversation",
            ));
        }
        let options = session.config_options.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Antigravity ACP session advertised no config options",
            )
        })?;
        for (required, category) in [
            (
                self.settings.launch.model_option.as_str(),
                self.settings.launch.model_option.as_str(),
            ),
            (
                self.settings.launch.thought_level_option.as_str(),
                self.settings.launch.thought_level_option.as_str(),
            ),
        ] {
            let Some(option) = options.iter().find(|option| option.id == required) else {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Antigravity ACP session did not prove the requested model selectors",
                ));
            };
            if option.category.as_deref() != Some(category)
                || option.kind != self.settings.launch.selector_kind
            {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Antigravity ACP model selector did not match its advertised category",
                ));
            }
        }
        // The reported effective selectors are the realignment target
        // (overlay or frozen); `requested_model` stays the frozen profile
        // id so the original request is never rewritten.
        let (base_model, thought_level) = if self.effective_base.is_empty() {
            // ACP session-open currentValue is the native default. Require a
            // nonblank, advertised selector instead of choosing a catalogue entry.
            let current = |id: &str| -> Result<String> {
                let option = options
                    .iter()
                    .find(|option| option.id == id)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Unknown,
                            "Antigravity native default selector is missing",
                        )
                    })?;
                let value = option
                    .current_value_str()
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Unknown,
                            "Antigravity native default selector is empty",
                        )
                    })?;
                if !option
                    .option_values()
                    .iter()
                    .any(|(advertised, _)| advertised == value)
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "Antigravity native default selector is not advertised",
                    ));
                }
                Ok(value.to_owned())
            };
            (
                current(&self.settings.launch.model_option)?,
                match self.effective_level.clone() {
                    Some(level) => Some(level),
                    None => Some(current(&self.settings.launch.thought_level_option)?),
                },
            )
        } else {
            (self.effective_base.clone(), self.effective_level.clone())
        };
        // ACP exposes no MCP inventory on any checked surface (the
        // `session/new` / `session/load` results and `session/update`
        // stream carry no server list), so the effective server set stays
        // unknown (null, unverified) at readiness instead of echoing the
        // requested entry. Proof that the Agent can reach swarm is
        // behavioral: its tool calls through the session.
        Ok(json!({
            "protocol_version": init.protocol_version,
            "model": base_model,
            "requested_model": self.model,
            "thought_level": thought_level,
            "permission_mode": self.skip_permissions,
            "cwd": self.launch.cwd,
            "native_roots": self.native_roots(),
            "session_id": session.session_id,
            "mode": session.modes.as_ref().map(|modes| modes.current_mode_id.clone()),
            "mcp_servers": null,
            "mcp_servers_verified": false,
            "swarm_mcp_offered": true,
            "mcp": self.mcp_policy.as_str(),
            "mcp_allow": self.mcp_allow,
            "mcp_config_root": self.mcp_root,
        }))
    }

    /// The `session/set_config_option` pairs this plan requires, in wire
    /// order: base model first, then thought level when the realignment
    /// target carries one (an explicit effort, a model suffix, or the
    /// inherited overlay level).
    fn config_writes(&self) -> Vec<(String, String)> {
        let mut writes = Vec::new();
        if !self.effective_base.is_empty() {
            writes.push((
                self.settings.launch.model_option.clone(),
                self.effective_base.clone(),
            ));
        }
        if let Some(level) = self.effective_level.clone() {
            writes.push((self.settings.launch.thought_level_option.clone(), level));
        }
        writes
    }

    /// The native realignment target: the inherited overlay's effective
    /// base model and thought level on a resume that carries them, else
    /// the frozen profile translation.
    fn effective_target(&self) -> (String, Option<String>) {
        (self.effective_base.clone(), self.effective_level.clone())
    }

    fn resume(&self) -> Option<&str> {
        self.resume.as_deref()
    }

    /// The exact ACP `McpServer` stdio entry for this generation's
    /// `session/new` / `session/load` call.
    fn mcp_server_entry(&self) -> Result<Value> {
        self.swarm_mcp.entry()
    }

    fn mode(&self) -> Option<&str> {
        self.mode.as_deref()
    }

    fn requested(&self) -> Value {
        json!({"model": self.model, "effort": self.requested_effort,
            "cwd": self.launch.cwd, "mode": self.mode,
            "dangerously_skip_permissions": self.skip_permissions, "transport": "acp",
            "mcp": self.mcp_policy.as_str(), "mcp_allow": self.mcp_allow,
            "mcp_config_root": self.mcp_root,
            "native_roots": self.native_roots()})
    }
}

/// Bind the actual inherited/overridden config namespace. This names the
/// canonical environment selectors, not an invented native database root.
fn config_scope(
    environment: &[(OsString, OsString)],
    launch: &crate::settings::Launch,
) -> Result<String> {
    let mut paths = std::collections::BTreeMap::new();
    for name in launch.config_scope_env.iter().map(String::as_str) {
        let selected = environment
            .iter()
            .find(|(key, _)| {
                if cfg!(windows) {
                    key.to_string_lossy().eq_ignore_ascii_case(name)
                } else {
                    key.as_os_str() == std::ffi::OsStr::new(name)
                }
            })
            .map(|(_, value)| value.clone())
            .or_else(|| std::env::var_os(name));
        if let Some(selected) = selected.filter(|value| !value.is_empty()) {
            let path = PathBuf::from(selected);
            let path = std::fs::canonicalize(&path).unwrap_or(path);
            let text = path.to_string_lossy().into_owned();
            paths.insert(
                name,
                if cfg!(windows) {
                    text.to_lowercase()
                } else {
                    text
                },
            );
        }
    }
    if paths.is_empty() {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "Antigravity config namespace is unavailable",
        ));
    }
    serde_json::to_string(&paths)
        .map(|paths| format!("{}{paths}", launch.config_scope_prefix))
        .map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Could not encode Antigravity config namespace",
            )
        })
}

/// Fresh generations own new roots. Resume selects only an earlier root for
/// this Agent under the current private parent. The plan then verifies the
/// full scope, including the environment and private parent.
fn isolated_gemini_root(
    parent: &Path,
    agent: &str,
    generation: i64,
    base_scope: &str,
    retained_scope: Option<&str>,
    suffix: &str,
) -> Result<PathBuf> {
    let Some(retained_scope) = retained_scope else {
        return Ok(parent.join(format!("{agent}-g{generation}{suffix}")));
    };
    let mismatch = || {
        Error::new(
            ErrorCode::ProfileError,
            "Antigravity resume scope differs from the selected config namespace",
        )
    };
    let root = retained_scope
        .strip_prefix(base_scope)
        .and_then(|scope| {
            scope.strip_prefix(
                crate::settings::load_or_defaults()
                    .launch
                    .isolated_scope_marker
                    .as_str(),
            )
        })
        .ok_or_else(mismatch)?;
    let name = Path::new(root)
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(mismatch)?;
    let scope_agent = if cfg!(windows) {
        agent.to_ascii_lowercase()
    } else {
        agent.to_owned()
    };
    let generation_suffix = name
        .strip_prefix(&scope_agent)
        .and_then(|name| name.strip_suffix(suffix))
        .ok_or_else(mismatch)?;
    if generation_suffix.is_empty() {
        // Legacy isolated sessions used the Agent ID without a generation.
        return Ok(parent.join(format!("{agent}{suffix}")));
    }
    let origin = generation_suffix
        .strip_prefix("-g")
        .and_then(|number| number.parse::<i64>().ok())
        .filter(|origin| (1..generation).contains(origin))
        .ok_or_else(mismatch)?;
    Ok(parent.join(format!("{agent}-g{origin}{suffix}")))
}

/// Resolve one `configure` request against the session's tracked
/// selectors. Pure and natively ignorant: the caller proves the resolved
/// values against the advertised options, writes them, and verifies the
/// echo before the Router stores anything.
pub(crate) fn resolve_configure_target(
    args: &Value,
    current_base: &str,
    current_level: Option<&str>,
) -> Result<ConfigureTarget> {
    let args = args.as_object().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Antigravity configure args must be a JSON object",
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
    let requested_model = match args.get("model") {
        None | Some(Value::Null) => None,
        Some(Value::String(model)) if !model.trim().is_empty() => Some(model.clone()),
        _ => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity configure requires a non-empty model",
            ));
        }
    };
    let efforts = crate::settings::load_or_defaults().dictionaries.efforts;
    let requested_effort = match args.get("effort") {
        None | Some(Value::Null) => None,
        Some(Value::String(effort)) if efforts.iter().any(|known| known == effort) => {
            Some(effort.clone())
        }
        Some(Value::String(_)) => {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!(
                    "Antigravity configure effort {}",
                    crate::profile_config::must_be(&efforts)
                ),
            ));
        }
        _ => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity configure effort must be a string",
            ));
        }
    };
    if requested_model.is_none() && requested_effort.is_none() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Antigravity configure requires model and/or effort",
        ));
    }
    let (base, suffix_level) = match requested_model.as_deref() {
        Some(model) => translate_model(model),
        None => (current_base.to_owned(), None),
    };
    if base.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Antigravity configure requires a non-empty model",
        ));
    }
    let level = requested_effort
        .clone()
        .or(suffix_level)
        .or_else(|| current_level.map(ToOwned::to_owned));
    let effective_model = match level.as_deref() {
        Some(level) => format!("{base}-{level}"),
        None => base.clone(),
    };
    Ok(ConfigureTarget {
        base,
        level,
        effective_model,
    })
}

/// Translate a requested CLI model id into the ACP session vocabulary.
/// The ACP `model` selector carries base family ids only (observed:
/// `gemini-3.8-flash`, `gemini-4-argon`, …); the effort suffix lives in
/// the separate `thought_level` selector. The live model's capabilities
/// govern which levels can actually be selected.
pub(crate) fn translate_model(model: &str) -> (String, Option<String>) {
    let efforts = crate::settings::load_or_defaults().dictionaries.efforts;
    for level in &efforts {
        if let Some(base) = model.strip_suffix(&format!("-{level}"))
            && !base.is_empty()
        {
            return (base.to_owned(), Some(level.clone()));
        }
    }
    (model.to_owned(), None)
}

fn native_args(
    skip_permissions: bool,
    hook_discovery_dir: &Path,
    launch: &crate::settings::Launch,
) -> Vec<OsString> {
    // One ACP stdio server per generation. Model, thought level, session
    // mode and resume are ACP session facts now (set_config_option /
    // set_mode / session load), not CLI flags. Permission posture and the
    // hook-discovery directory are process launch flags. The only
    // `--add-dir` root is the dedicated hook-only directory: it holds
    // nothing but `.agents/hooks.json`, so the private instance directory
    // (tokens, logs, state, sockets) is never a writable native work root.
    let mut args: Vec<OsString> = launch.args.iter().map(OsString::from).collect();
    args.push(format!("{}={skip_permissions}", launch.skip_permissions_flag).into());
    args.push(OsString::from(&launch.add_dir_flag));
    args.push(hook_discovery_dir.as_os_str().to_owned());
    args
}
