//! The vendor description an ACP v1 harness gives the shared ACP driver.
//!
//! The driver (session setup, prompt fences, permission bridge, cancel,
//! configure, Task source and host RPC) is one implementation for every ACP
//! harness. A vendor contributes only what differs: its names, its launch
//! plan, its session-option ids, optional command hooks, and its read-only
//! side commands. One plugin process serves exactly one harness, so the
//! vendor is installed once, at the plugin entry, before any request is read.

use std::{path::Path, sync::OnceLock};

use eliot_core::{Error, ErrorCode, Result, SecretPolicy, TaskAttemptStartParams, TurnOutcome};
pub use futures_util::future::{BoxFuture, FutureExt};
use serde_json::Value;

use crate::{
    AgentStartParams,
    native_transport::{NativeLabels, NativeLaunch},
    protocol::NativeDeleteParams,
};

use super::{InitializeResult, SessionResult};

/// The refusal for a cancel whose turn is not the healthy exact native turn.
pub const CANCEL_TURN_REFUSAL: &str = "cancel does not match a healthy exact native turn";

/// Native files the plugin installed for one generation. Dropping the box
/// before the native process starts removes them.
pub trait OwnedNativeConfig: Send + Sync {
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
    fn launch(&self) -> &NativeLaunch;
    fn policy(&self) -> &SecretPolicy;
    fn scope(&self) -> &str;
    fn resume(&self) -> Option<&str>;
    /// The hook-discovery root the vendor staged, for vendors with hooks.
    fn hook_discovery(&self) -> Option<&Path> {
        None
    }
    /// The exact ACP `McpServer` stdio entry for session setup.
    fn mcp_server_entry(&self) -> Result<Value>;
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
    pub task: Option<&'a TaskAttemptStartParams>,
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

/// Confirms a text quota warning against structured native evidence.
pub trait RuntimeQuota: Send + Sync {
    fn confirm_exhaustion<'a>(
        &'a self,
        model: &'a str,
    ) -> BoxFuture<'a, Option<eliot_core::ProviderRestriction>>;
}

/// Vendor command hooks: the native CLI runs the Eliot helper on its
/// `PreInvocation` and `Stop` events, and the helper queries the plugin over
/// private IPC ([`super::hooks`]).
pub struct HookVendor {
    /// Stage the hook-discovery root for one generation.
    pub stage: fn(
        instance: &Path,
        workspace: &Path,
        data_dir: &Path,
    ) -> Result<Box<dyn OwnedNativeConfig>>,
    /// Map a native `Stop` reason to a turn outcome.
    pub stop_outcome: fn(reason: &str, has_error: bool) -> TurnOutcome,
    /// The steer mechanism named in steer receipts.
    pub steer_mechanism: &'static str,
    /// The refusal for a steer that does not match the live prompt.
    pub steer_turn_refusal: &'static str,
}

/// A bounded read-only native command over a frozen profile snapshot.
pub type NativeRead = fn(Value) -> BoxFuture<'static, Result<Value>>;

/// Builds the quota confirmation reader for one accepted launch.
pub type RuntimeQuotaReader = fn(&NativeLaunch) -> Option<Box<dyn RuntimeQuota>>;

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
    /// The ACP config option id of the effort selector.
    pub effort_option: &'static str,
    /// Effort values that must be advertised even when the selected model is
    /// absent from the catalogue.
    pub always_checked_efforts: &'static [&'static str],
    /// Whether the effective model id carries the effort as `<base>-<level>`.
    pub effort_in_model_name: bool,
    /// The native prompt text that asks for manual compaction.
    pub compact_command: Option<&'static str>,
    /// Native tool names that mutate files.
    pub file_edit_tools: &'static [&'static str],
    /// Whether tool calls left open at a turn end become native background tasks.
    pub background_open_tools: bool,
    /// Text quota warning in a complete assistant answer.
    pub text_quota_hint: Option<fn(&str) -> Option<Value>>,
    pub runtime_quota: Option<RuntimeQuotaReader>,
    /// Owner rules sent in session setup `_meta`, when the vendor delivers them there.
    pub owner_rules_meta: fn(&InitializeResult, Option<&str>) -> Result<Option<Value>>,
    pub plan: fn(PlanInput<'_>) -> Result<Box<dyn AcpPlan>>,
    pub resolve_configure_target: fn(&Value, &str, Option<&str>) -> Result<ConfigureTarget>,
    pub model_list: NativeRead,
    /// Delete one retained native session; `credential` is redacted from output.
    pub native_delete: fn(NativeDeleteParams, String) -> BoxFuture<'static, Result<Value>>,
    pub quota_read: Option<NativeRead>,
    pub hooks: Option<HookVendor>,
}

static VENDOR: OnceLock<&'static AcpVendor> = OnceLock::new();

/// Install the plugin process's vendor. A second, different vendor is refused.
pub fn install(vendor: &'static AcpVendor) -> Result<()> {
    let installed = VENDOR.get_or_init(|| vendor);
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
        .copied()
        .expect("ACP vendor is installed at the plugin entry")
}

/// The vendor's display name.
pub fn label() -> &'static str {
    vendor().label
}

/// A `plugin.<harness>.<site>` failure location.
pub fn site(site: &str) -> String {
    format!("plugin.{}.{site}", vendor().harness)
}

/// A vendor message for an API that keeps `&'static str`. Each call site
/// runs once per plugin process, so the text is retained for its lifetime.
pub(crate) fn static_text(text: String) -> &'static str {
    Box::leak(text.into_boxed_str())
}
