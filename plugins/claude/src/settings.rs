//! Everything this plugin knows about Claude Code, as settings.
//!
//! The original values live in `harness-defaults.toml` next to this
//! file; the owner overrides individual keys under `[harness.claude]`
//! in `config.toml`. Every load re-reads the file, so an edit applies
//! to the next agent start, model read or quota read. A bad key fails
//! the load with an error naming `harness.claude.<key>`.

use eliot_core::Result;
use eliot_core::api::local_settings::decode;
use eliot_plugin::harness_settings::Declaration;
use serde::Deserialize;

const DEFAULTS: &str = include_str!("harness-defaults.toml");

#[derive(Clone, Debug, Deserialize)]
pub struct ClaudeSettings {
    pub launch: Launch,
    pub models: Models,
    pub dictionaries: Dictionaries,
    pub hooks: Hooks,
    pub errors: Errors,
    pub files: Files,
    pub env: Env,
    pub protocol: Protocol,
    pub install: Install,
    pub instructions: Instructions,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Launch {
    pub args: Vec<String>,
    pub strict_mcp_flag: String,
    pub settings_flag: String,
    pub mcp_config_flag: String,
    pub append_system_prompt_flag: String,
    pub resume_flag: String,
    pub session_id_flag: String,
    pub model_flag: String,
    pub effort_flag: String,
    pub permission_mode_flag: String,
    pub plugin_dir_flag: String,
    pub allowed_tools_flag: String,
    pub disallowed_tools_flag: String,
    pub subagent_tool: String,
    pub task_deny_tools: Vec<String>,
    pub disable_background_tasks_env: String,
    pub disable_background_tasks_value: String,
    pub effort_env: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Models {
    pub args: Vec<String>,
    pub initialize_timeout_secs: u64,
    pub terminate_timeout_secs: u64,
    pub catalogue_provider: String,
    pub claudeai_mcp_env: String,
    pub documented_aliases: Vec<String>,
    pub documented_ids: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Dictionaries {
    pub permission_modes: Vec<String>,
    pub efforts: Vec<String>,
    pub read_only_mode: String,
    pub ask_modes: Vec<String>,
    pub auto_modes: Vec<String>,
    pub full_modes: Vec<String>,
    pub adhoc_modes: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Hooks {
    pub default_timeout_ms: u64,
    pub max_timeout_ms: u64,
    pub callback_timeout_secs: u64,
    pub pre_tool_use_event: String,
    pub post_tool_use_event: String,
    pub post_tool_use_failure_event: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Errors {
    pub quota: Vec<String>,
    pub auth_failed: Vec<String>,
    pub oauth_org: Vec<String>,
    pub account_hold: Vec<String>,
    pub rate: Vec<String>,
    pub overload: Vec<String>,
    pub model_missing: Vec<String>,
    pub server: Vec<String>,
    pub cloud_credential: Vec<String>,
    pub invalid: Vec<String>,
    pub max_output: Vec<String>,
    pub api: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Files {
    pub config_dir_env: String,
    pub home_env_windows: String,
    pub home_env_unix: String,
    pub home_dir: String,
    pub user_config_file: String,
    pub settings_file: String,
    pub settings_local_file: String,
    pub project_settings_dir: String,
    pub project_mcp_file: String,
    pub projects_dir: String,
    pub installed_plugins_file: String,
    pub remote_settings_file: String,
    pub managed_files: Vec<String>,
    pub managed_dir_windows: String,
    pub managed_dir_macos: String,
    pub managed_dir_linux: String,
    pub history_timeout_secs: u64,
    pub skill_plugin_dir: String,
    pub skill_plugin_manifest: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Env {
    pub mcp_token: String,
    pub route_values: Vec<String>,
    pub binary_modes: Vec<String>,
    pub credential_presence: Vec<String>,
    pub model_pins: Vec<String>,
    pub external_route_markers: Vec<String>,
    pub route_scope_secret_names: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Protocol {
    pub rate_limit_rejected_status: String,
    pub rate_limit_ok_statuses: Vec<String>,
    pub compact_command: String,
    pub manual_permission_mode: String,
    pub auto_permission_mode: String,
    pub default_permission_mode: String,
    pub compact_trigger_manual: String,
    pub compact_trigger_auto: String,
    pub read_tools: Vec<String>,
    pub file_read_tools: Vec<String>,
    pub write_tools: Vec<String>,
    pub shell_tools: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Install {
    pub exe_stem: String,
    pub version_prefixes: Vec<String>,
    pub roaming_versioned: Vec<String>,
    pub home_versioned: Vec<String>,
    pub extra_candidates_windows: Vec<String>,
    pub extra_candidates_unix: Vec<String>,
    pub home_bin: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Instructions {
    pub agents_file: String,
    pub claude_md: String,
    pub claude_local_md: String,
}

pub fn load() -> Result<ClaudeSettings> {
    let settings = read_settings()?;
    validate(&settings)?;
    Ok(settings)
}

fn validate(settings: &ClaudeSettings) -> Result<()> {
    crate::instructions::validate_local(settings)?;
    crate::instructions::validate_duplicates(settings)
}

fn read_settings() -> Result<ClaudeSettings> {
    eliot_plugin::harness_settings::load("claude", DEFAULTS)
}

/// The built-in original values only, for call sites that cannot fail
/// (the documented-catalogue fallback). A broken override is reported
/// by the fallible reads; here the original values keep working.
pub fn defaults() -> ClaudeSettings {
    toml::from_str(DEFAULTS).expect("harness-defaults.toml is valid")
}

pub fn load_or_defaults() -> ClaudeSettings {
    read_settings()
        .ok()
        .filter(|settings| crate::instructions::validate_local(settings).is_ok())
        .unwrap_or_else(defaults)
}

pub const DECLARATION: Declaration = Declaration::with_check("claude", DEFAULTS, |path, value| {
    validate(&decode(path, value)?)
});
