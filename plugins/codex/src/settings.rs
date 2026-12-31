//! Everything this plugin knows about Codex, as settings.
//!
//! The original values live in `harness-defaults.toml` next to this
//! file; the owner overrides individual keys under `[harness.codex]`
//! in `config.toml`. Every load re-reads the file, so an edit applies
//! to the next agent start, model read or quota read. A bad key fails
//! the load with an error naming `harness.codex.<key>`.

use eliot_core::Result;
use serde::Deserialize;
use std::time::Duration;

const DEFAULTS: &str = include_str!("harness-defaults.toml");

#[derive(Clone, Debug, Deserialize)]
pub struct CodexSettings {
    pub launch: Launch,
    pub route: Route,
    pub protocol: Protocol,
    pub readback: Readback,
    pub timeouts: Timeouts,
    pub files: Files,
    pub dictionaries: Dictionaries,
    pub models: Models,
    pub env: Env,
    pub install: Install,
    pub hooks: Hooks,
    pub agent_mcp: AgentMcp,
    pub mcp: Mcp,
    pub errors: Errors,
    pub instructions: Instructions,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Launch {
    pub args: Vec<String>,
    pub config_flag: String,
    pub model_provider_key: String,
    pub openai_base_url_key: String,
    pub model_providers_key: String,
    pub agents_enabled_key: String,
    pub multi_agent_v2_key: String,
    pub project_doc_max_bytes_key: String,
    pub plugins_enabled_suffix: String,
    pub mcp_servers_prefix: String,
    pub disabled_value: String,
    pub native_subagents_allow: String,
    pub reasoning_effort_key: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Route {
    pub chatgpt_base_url: String,
    pub direct_provider: String,
    pub wire_api: String,
    pub requires_openai_auth: bool,
    pub models_suffix: String,
    pub reserved_providers: Vec<String>,
    pub catalogue_provider: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Protocol {
    pub initialize_method: String,
    pub initialized_notification: String,
    pub config_read_method: String,
    pub model_list_method: String,
    pub rate_limits_method: String,
    pub usage_method: String,
    pub thread_list_method: String,
    pub thread_read_method: String,
    pub thread_turns_list_method: String,
    pub thread_start_method: String,
    pub thread_resume_method: String,
    pub thread_archive_method: String,
    pub thread_delete_method: String,
    pub thread_unarchive_method: String,
    pub thread_compact_start_method: String,
    pub turn_start_method: String,
    pub turn_steer_method: String,
    pub turn_interrupt_method: String,
    pub mcp_status_method: String,
    pub thread_deleted_event: String,
    pub client_name: String,
    pub caller_identity_meta: String,
    pub store_scope_prefix: String,
    pub store_scope_domain: String,
    pub home_scope_prefix: String,
    pub ignored_notifications: Vec<String>,
    pub best_effort_notification: String,
    pub approval_decisions: [String; 2],
}

#[derive(Clone, Debug, Deserialize)]
pub struct Readback {
    pub turns_limit: u64,
    pub turns_items_view: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Timeouts {
    pub rpc_secs: u64,
    pub initialize_deadline_secs: u64,
    pub reader_finish_secs: u64,
    pub interrupt_confirm_secs: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Files {
    pub home_env: String,
    pub sqlite_home_env: String,
    pub home_dir: String,
    pub guard_file: String,
    pub private_directory: String,
    pub sqlite_home_key: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Dictionaries {
    pub permissions: Vec<String>,
    pub approval_policies: Vec<String>,
    pub efforts: Vec<String>,
    pub sandbox_types: [String; 3],
    pub source_kinds: Vec<String>,
    pub active_waiting_flags: Vec<String>,
    pub sort_key: String,
    pub sort_direction: String,
    pub collaboration_modes: [String; 2],
}

#[derive(Clone, Debug, Deserialize)]
pub struct Models {
    pub list_limit: u64,
    pub include_hidden: bool,
    pub status_detail: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Install {
    pub name: String,
    pub exe_stem: String,
    pub version_prefixes: Vec<String>,
    pub searched: String,
    pub default_program: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Hooks {
    pub source: String,
    pub timeout_secs: u64,
    pub powershell_candidates: Vec<String>,
    pub stop_event: [String; 3],
    pub post_tool_use_event: [String; 3],
    pub source_unix: String,
    pub invoke_windows: String,
    pub invoke_unix: String,
    pub stop_hook_command_suffix: String,
    pub hook_type: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct AgentMcp {
    pub token_env: String,
    pub data_dir_env: String,
    pub agent_id_env: String,
    pub generation_env: String,
    pub agent_token_env: String,
    pub id_header: String,
    pub generation_header: String,
    pub subcommand: String,
    pub require_agent_flag: String,
    pub require_attempt_flag: String,
    pub data_dir_flag: String,
    pub tool: String,
    pub approval_mode: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Mcp {
    pub disabled_command: String,
    pub suppressed_server: String,
    pub bundled_plugin_ids: Vec<String>,
    pub bundled_server_names: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Errors {
    pub workspace_routing_message: String,
    pub workspace_routing_code: i64,
    pub method_not_found_code: i64,
    pub no_rollout_prefix: String,
    pub reauthentication_reason: String,
    pub cyber_policy_code: String,
    pub http_failure_kinds: Vec<String>,
    pub provider_error_codes: Vec<String>,
    pub rate_limit_code: String,
    pub usage_limit_code: String,
    pub unauthorized_code: String,
    pub model_not_found_code: String,
    pub stream_disconnected_kind: String,
    pub too_many_attempts_kind: String,
    pub history_missing_prefix: String,
    pub withheld_suffix: String,
    pub archive_refusal_message: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Instructions {
    pub default_max_bytes: u64,
    pub agents_file: String,
    pub override_file: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Env {
    pub thread_id: String,
}

pub fn load() -> Result<CodexSettings> {
    let settings = read_settings()?;
    crate::instructions::validate_local(&settings)?;
    crate::instructions::validate_duplicates(&settings)?;
    Ok(settings)
}

fn read_settings() -> Result<CodexSettings> {
    eliot_plugin::harness_settings::load("codex", DEFAULTS)
}

/// The built-in original values only, for call sites that cannot fail
/// (statics and per-event paths). A broken override is reported by the
/// fallible reads; here the original values keep working.
pub fn defaults() -> CodexSettings {
    toml::from_str(DEFAULTS).expect("harness-defaults.toml is valid")
}

pub fn load_or_defaults() -> CodexSettings {
    read_settings()
        .ok()
        .filter(|settings| crate::instructions::validate_local(settings).is_ok())
        .unwrap_or_else(defaults)
}

pub fn rpc_timeout() -> Duration {
    Duration::from_secs(load_or_defaults().timeouts.rpc_secs)
}

pub const DECLARATION: eliot_plugin::harness_settings::Declaration =
    eliot_plugin::harness_settings::Declaration::new::<CodexSettings>("codex", DEFAULTS);
