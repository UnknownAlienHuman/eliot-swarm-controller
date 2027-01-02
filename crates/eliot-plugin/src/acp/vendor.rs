//! The vendor description an ACP v1 harness gives the shared ACP driver.
//!
//! The driver (session setup, prompt fences, permission bridge, cancel,
//! configure, Task source and host RPC) is one implementation for every ACP
//! harness. A vendor contributes only what differs: its names, its launch
//! plan, its settings, optional command hooks, and its read-only side
//! commands. One plugin process serves exactly one harness, so the vendor is
//! installed once, at the plugin entry, before any request is read. Its
//! settings are read once at initialize, after config.toml is known.

use std::{path::Path, sync::OnceLock};

use eliot_core::{Error, ErrorCode, Result, SecretPolicy, TaskAttemptStartParams, TurnOutcome};
pub use futures_util::future::{BoxFuture, FutureExt};
use serde_json::Value;

use crate::{
    AgentStartParams,
    native_transport::{NativeLabels, NativeLaunch},
    protocol::NativeDeleteParams,
    session::{self, TargetEnvironment},
};

use super::{InitializeResult, SessionResult};

/// The refusal for a cancel whose turn is not the healthy exact native turn.
pub const CANCEL_TURN_REFUSAL: &str = "cancel does not match a healthy exact native turn";

/// Native files the plugin installed for one generation. Dropping the box
/// before the native process starts removes them.
pub trait OwnedNativeConfig: Send + Sync {
    /// Remove the owned files once the native session has read them.
    fn session_opened(&mut self) {}

    /// Remove the owned files when the native process exit is confirmed;
    /// otherwise leave them, because the native process may still read them.
    fn release(self: Box<Self>, process_exit_observed: bool);

    /// The directory the native process discovers this config from, if any.
    fn root(&self) -> Option<&Path> {
        None
    }
}

/// The frozen launch plan of one generation, built by the vendor.
pub trait AcpPlan: Send + Sync {
    /// Perform native store checks only on real starts, never in validate_start.
    fn prepare(&mut self, _until: tokio::time::Instant) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    /// A provider fragment can restrict model switches more narrowly than ACP.
    fn model_scope(&self) -> Option<Vec<String>> {
        None
    }
    fn launch(&self) -> &NativeLaunch;
    fn policy(&self) -> &SecretPolicy;
    fn scope(&self) -> &str;
    fn resume(&self) -> Option<&str>;
    /// The hook-discovery root the vendor staged, for vendors with hooks.
    fn hook_discovery(&self) -> Option<&Path> {
        None
    }
    /// The exact ACP `McpServer` stdio entry for session setup.
    fn mcp(&self) -> Option<&super::mcp::SwarmMcp>;
    /// A required bridge can finish connecting after the native session reply.
    fn verify_mcp(&self, _until: tokio::time::Instant) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    /// Verify `initialize` and the opened session against the frozen plan.
    /// The result is the readiness `effective` object; it carries `model`
    /// and, when known, `thought_level` (the effort selector's value).
    fn check_session(&self, init: &InitializeResult, session: &SessionResult) -> Result<Value>;
    /// `session/set_config_option` writes in wire order, by native id.
    fn config_writes(&self) -> Vec<(String, String)>;
    fn mode(&self) -> Option<&str>;
    fn requested(&self) -> Value;
    /// The effective base model and effort the session starts from.
    fn effective_target(&self) -> (String, Option<String>);
    /// Install vendor-owned native configuration (for example a prepared MCP
    /// file) under the private instance directory.
    fn install_native_config(
        &self,
        _instance: &Path,
    ) -> Result<Option<Box<dyn OwnedNativeConfig>>> {
        Ok(None)
    }
}

/// Inputs for one vendor launch plan.
pub struct PlanInput<'a> {
    pub params: &'a AgentStartParams,
    pub credential: &'a str,
    /// The private hook token, for vendors with command hooks.
    pub hook_token: Option<&'a str>,
    /// The staged hook-discovery root, or the private instance directory
    /// when only validating a start.
    pub root: &'a Path,
    pub store_root: Option<&'a Path>,
    pub task: Option<&'a TaskAttemptStartParams>,
}

impl PlanInput<'_> {
    pub fn profile(&self) -> Result<&serde_json::Map<String, Value>> {
        session::ensure_no_start_input(self.params, label())?;
        if self.task.is_none() {
            session::validate_source_plan(
                label(),
                super::FAMILIES,
                self.params.source_plan.as_ref(),
            )?;
        }
        let profile = session::frozen_start_profile(self.params, label(), vendor().harness)?;
        if profile.get("native_subagents").and_then(Value::as_str) != Some("allow") {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!(
                    "{} cannot disable native subagents; set native_subagents = \"allow\" explicitly to launch",
                    label()
                ),
            ));
        }
        Ok(profile)
    }

    pub fn environment(
        &self,
        pass_env: Option<&Value>,
    ) -> Result<(TargetEnvironment, super::mcp::SwarmMcp)> {
        use super::mcp::SwarmMcp;
        let params = self.params;
        let mut env =
            session::target_environment(params.target_environment.as_ref(), pass_env, label())?;
        #[cfg(windows)]
        super::env::prepend_system32_to_path(&mut env.variables)?;
        let mcp = if let Some(task) = self.task {
            env.secrets.push(task.task_credential.clone());
            SwarmMcp::for_task(task)?
        } else {
            SwarmMcp::for_agent(params, &mut env)?
        };
        env.secrets.push(self.credential.to_owned());
        env.secrets.extend(self.hook_token.map(str::to_owned));
        Ok((env, mcp))
    }

    pub fn resume(&self) -> Result<Option<session::ResumeSubject>> {
        match self.task {
            Some(task) => Ok(session::task_resume_subject(task)),
            None => session::agent_resume_subject(self.params, label()),
        }
    }
}

/// A resolved `configure` target: the effective native selectors the session
/// must prove (an explicit effort wins over a model suffix; either falls back
/// to the tracked session level, and the base falls back to the tracked
/// session base for an effort-only change). The verbatim request stays in the
/// retained command args; the Router records it from there.
#[derive(Debug)]
pub struct ConfigureTarget {
    pub base: String,
    pub level: Option<String>,
    pub effective_model: String,
}

type SplitModel = fn(&str) -> (String, Option<String>);

impl ConfigureTarget {
    pub fn resolve(
        args: &Value,
        current: &str,
        effort: Option<&str>,
        levels: &[String],
        split: Option<SplitModel>,
    ) -> Result<Self> {
        let invalid = || {
            Error::new(
                ErrorCode::Invalid,
                "Configure requires a model or supported effort",
            )
        };
        let fields = args.as_object().ok_or_else(invalid)?;
        if let Some(key) = fields
            .keys()
            .find(|k| !matches!(k.as_str(), "model" | "effort"))
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("configure does not support {key}"),
            ));
        }
        let field = |name: &str| {
            fields
                .get(name)
                .filter(|v| !v.is_null())
                .map(|v| v.as_str().ok_or_else(invalid))
                .transpose()
        };
        let model = field("model")?;
        let requested = field("effort")?;
        if model.is_none() && requested.is_none()
            || requested.is_some_and(|v| !levels.iter().any(|l| l == v))
        {
            return Err(invalid());
        }
        let (base, suffix) = match (model, split) {
            (Some(id), Some(split)) => split(id),
            _ => (model.unwrap_or(current).to_owned(), None),
        };
        if base.trim().is_empty() {
            return Err(invalid());
        }
        let level = requested
            .or(suffix.as_deref())
            .or(effort)
            .map(str::to_owned);
        let effective_model = match (&level, split) {
            (Some(level), Some(_)) => format!("{base}-{level}"),
            _ => base.clone(),
        };
        Ok(Self {
            base,
            level,
            effective_model,
        })
    }
}

/// Confirms a text quota warning against structured native evidence.
pub trait RuntimeQuota: Send + Sync {
    fn confirm_exhaustion<'a>(
        &'a self,
        model: &'a str,
    ) -> BoxFuture<'a, Option<eliot_core::ProviderRestriction>>;
}

/// Reads newly completed checkpoint steps in this run's transcript.
pub type Checkpoints = Box<dyn FnMut() -> Vec<u64> + Send + Sync>;

#[derive(Debug)]
pub struct HookStop {
    pub outcome: TurnOutcome,
    pub native_status: String,
    pub error: Option<Value>,
}

/// Vendor command hooks: the native CLI runs the Eliot helper on its
/// `PreInvocation` and `Stop` events, and the helper queries the plugin over
/// private IPC ([`super::hooks`]).
pub struct HookVendor {
    pub checkpoints: fn(&Path, u64) -> Option<Checkpoints>,
    /// Stage the hook-discovery root for one generation.
    pub stage: fn(
        instance: &Path,
        workspace: &Path,
        data_dir: &Path,
    ) -> Result<Box<dyn OwnedNativeConfig>>,
    /// Map a native `Stop` reason to a turn outcome.
    pub stop: fn(&super::hooks::HookInput, &SecretPolicy) -> HookStop,
}

/// Standard prompt-shaped steering or a vendor's mid-turn RPC.
#[derive(Debug)]
pub struct Steer {
    pub method: String,
    pub supported: fn(&Value) -> bool,
    pub params: fn(&str, &str, bool) -> Value,
    pub accepted: fn(&Value) -> Option<bool>,
}

impl Steer {
    pub fn standard(method: String) -> Self {
        Self {
            method,
            supported: |init| init.pointer("/_meta/steering/supported") == Some(&Value::Bool(true)),
            params: super::prompt_params,
            accepted: |reply| match reply["outcome"].as_str() {
                Some("injected") => Some(true),
                Some("promptRequired") => Some(false),
                _ => None,
            },
        }
    }
}

/// Native vocabulary the shared ACP driver reads from the plugin settings.
#[derive(Debug)]
pub struct AcpSettings {
    /// The ACP config option id of the effort selector.
    pub effort_option: String,
    /// Effort values that must be advertised even when the selected model is
    /// absent from the catalogue.
    pub always_checked_efforts: Vec<String>,
    /// The native prompt text that asks for manual compaction.
    pub compact_command: Option<String>,
    /// Native tool names that mutate files.
    pub file_edit_tools: Vec<String>,
    /// The native steer mechanism named in receipts and used as the request
    /// method when ACP steering is enabled.
    pub steer_mechanism: Option<Steer>,
    /// The refusal for a steer that does not match the live prompt.
    pub steer_turn_refusal: Option<String>,
}

/// A bounded read-only native command over a frozen profile snapshot.
pub type NativeRead = fn(Value) -> BoxFuture<'static, Result<Value>>;

/// Builds the quota confirmation reader for one accepted launch.
pub type RuntimeQuotaReader = fn(&NativeLaunch) -> Option<Box<dyn RuntimeQuota>>;

pub type Inventory = fn(&TargetEnvironment) -> Result<(Vec<String>, String)>;

/// Everything the shared ACP driver needs from one vendor.
pub struct AcpVendor {
    /// The harness id, also the plugin subcommand.
    pub harness: &'static str,
    /// The display name used in messages.
    pub label: &'static str,
    /// The ACP `clientInfo.name`.
    pub client_name: &'static str,
    pub labels: NativeLabels,
    /// Prefix of native request ids and Swarm turn ids.
    pub id_prefix: &'static str,
    /// Whether the effective model id carries the effort as `<base>-<level>`.
    pub effort_in_model_name: bool,
    /// Whether tool calls left open at a turn end become native background tasks.
    pub background_open_tools: bool,
    /// Text quota warning in a complete assistant answer.
    pub text_quota_hint: Option<fn(&str) -> Option<Value>>,
    pub runtime_quota: Option<RuntimeQuotaReader>,
    pub prompt_failure: fn(&Value, &SecretPolicy) -> Option<Value>,
    /// Owner rules sent in session setup `_meta`, when the vendor delivers them there.
    pub owner_rules_meta: fn(&InitializeResult, Option<&str>) -> Result<Option<Value>>,
    pub plan: fn(PlanInput<'_>) -> Result<Box<dyn AcpPlan>>,
    pub resolve_configure_target: fn(&Value, &str, Option<&str>) -> Result<ConfigureTarget>,
    pub model_list: NativeRead,
    pub inventory: Option<Inventory>,
    /// Delete one retained native session; `credential` is redacted from output.
    pub native_delete: fn(NativeDeleteParams, String) -> BoxFuture<'static, Result<Value>>,
    pub quota_read: Option<NativeRead>,
    pub hooks: Option<HookVendor>,
    /// Read the native vocabulary from this plugin's settings.
    pub settings: fn() -> Result<AcpSettings>,
}

/// Manual compaction marker: opaque message ID, lifecycle status, and the
/// failed marker's error object when it carries one.
pub type ManualCompactionMarkerFn =
    for<'a> fn(&'a Value) -> Option<(&'a str, &'a str, Option<&'a Value>)>;

/// Additional methods exposed by an ACP implementation beyond the base driver.
pub struct Extensions {
    pub verbs: &'static [&'static str],
    pub reader:
        for<'a> fn(&'a crate::InitializeParams, &'a str, &'a Value) -> BoxFuture<'a, Result<Value>>,
    pub catalogue: fn(&[super::ConfigOption]) -> Vec<eliot_core::api::HarnessModelEntry>,
    pub child_update: fn(&Value) -> bool,
    /// Manual compaction only: opaque message ID, lifecycle status, and the
    /// failed marker's error object when it carries one.
    pub manual_compaction: ManualCompactionMarkerFn,
    pub notice: fn(&Value, &str, &SecretPolicy) -> Option<Value>,
}
static VENDOR: OnceLock<(&'static AcpVendor, Option<&'static Extensions>)> = OnceLock::new();
static SETTINGS: OnceLock<AcpSettings> = OnceLock::new();

pub(crate) fn extensions() -> Option<&'static Extensions> {
    VENDOR.get().and_then(|(_, extensions)| *extensions)
}

/// Install the plugin process's vendor. A second, different vendor is refused.
pub fn install(vendor: &'static AcpVendor) -> Result<()> {
    install_with(vendor, None)
}

pub fn install_with(
    vendor: &'static AcpVendor,
    extensions: Option<&'static Extensions>,
) -> Result<()> {
    let (installed, _) = VENDOR.get_or_init(|| (vendor, extensions));
    if std::ptr::eq(*installed, vendor) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::BadState,
            "this plugin process already serves another ACP harness",
        ))
    }
}

/// The vendor of this plugin process.
///
/// # Panics
/// Before [`install`]: every driver entry point installs the vendor first.
pub fn vendor() -> &'static AcpVendor {
    VENDOR
        .get()
        .map(|(vendor, _)| *vendor)
        .expect("ACP vendor is installed at the plugin entry")
}

/// Read this plugin's ACP settings once, after the config path is known.
pub(crate) fn load_settings() -> Result<()> {
    if SETTINGS.get().is_some() {
        return Ok(());
    }
    let settings = (vendor().settings)()?;
    let _ = SETTINGS.set(settings);
    Ok(())
}

/// The settings of this plugin process.
///
/// # Panics
/// Before [`load_settings`]: every driver entry point loads them in `initialize`.
pub fn settings() -> &'static AcpSettings {
    SETTINGS
        .get()
        .expect("ACP vendor settings are loaded at initialize")
}

pub(crate) fn error(code: ErrorCode, message: impl std::fmt::Display) -> Error {
    Error::new(code, format!("{} {message}", label()))
}

/// The vendor's display name.
pub fn label() -> &'static str {
    vendor().label
}

/// A `plugin.<harness>.<site>` failure location.
pub fn site(site: &str) -> String {
    format!("plugin.{}.{site}", vendor().harness)
}
