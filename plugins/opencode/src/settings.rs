//! Everything this plugin knows about OpenCode, as settings.
//!
//! The original values live in `harness-defaults.toml` next to this
//! file; the owner overrides individual keys under `[harness.opencode]`
//! in `config.toml`. Every load re-reads the file, so an edit applies
//! to the next agent start, model read or quota read. A bad key fails
//! the load with an error naming `harness.opencode.<key>`.

use eliot_core::Result;
use serde::Deserialize;

const DEFAULTS: &str = include_str!("harness-defaults.toml");

#[derive(Clone, Debug, Deserialize)]
pub struct OpencodeSettings {
    pub launch: Launch,
    pub auth: Auth,
    pub models: Models,
    pub usage: Usage,
    pub archive: Archive,
    pub files: Files,
    pub env: Env,
    pub protocol: Protocol,
    pub install: Install,
    pub local_provider: LocalProvider,
    pub instructions: Instructions,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Launch {
    pub args: Vec<String>,
    pub standalone_flag: String,
    pub debug_group: String,
    pub agents_operation: String,
    pub api_group: String,
    pub config_get_operation: String,
    pub session_list_method: String,
    pub session_delete_method: String,
    pub effort_option: String,
    pub model_option: String,
    pub mode_option: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Auth {
    pub args: Vec<String>,
    pub credential_type: String,
    pub integration: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Models {
    pub canonical_args: Vec<String>,
    pub list_args: Vec<String>,
    pub read_timeout_secs: u64,
    pub canonical_max_bytes: usize,
    pub list_max_bytes: usize,
    pub max_models: usize,
    pub provider_id_field: String,
    pub data_field: String,
    pub name_field: String,
    pub variants_field: String,
    pub variant_id_field: String,
    pub max_variant_id_bytes: usize,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Usage {
    pub args: Vec<String>,
    pub deadline_secs: u64,
    pub max_bytes: usize,
    pub max_budgets: usize,
    pub rolling_label: String,
    pub rolling_minutes: i64,
    pub weekly_label: String,
    pub weekly_minutes: i64,
    pub monthly_label: String,
    pub monthly_minutes: i64,
    pub budget_label_prefix: String,
    pub scoped_budget_label: String,
    pub default_budget_period: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Archive {
    pub envelope_secs: u64,
    pub max_session_id_bytes: usize,
    pub database_path_args: Vec<String>,
    pub database_path_max_bytes: usize,
    pub native_scope_prefix: String,
    pub isolated_scope_prefix: String,
    pub environment_scope_prefix: String,
    pub login_scope_prefix: String,
    pub legacy_database_dir: String,
    pub legacy_database_subdir: String,
    pub legacy_database_file: String,
    pub stable_dir_prefix: String,
    pub stable_data_dir: String,
    pub max_agent_id_bytes: usize,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Files {
    pub config_dir_name: String,
    pub config_file: String,
    pub schema_url: String,
    pub agents_file: String,
    pub skills_dir: String,
    pub private_config_dir: String,
    pub config_fallback_dir: String,
    pub plugins_dir: String,
    pub project_config_files: Vec<String>,
    pub project_dir: String,
    pub max_project_ancestors: usize,
    pub store_state_extension: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Env {
    pub config: String,
    pub config_dir: String,
    pub config_content: String,
    pub project_disable: String,
    pub project_disable_value: String,
    pub database: String,
    pub password: String,
    pub session_id: String,
    pub xdg_config_home: String,
    pub xdg_data_home: String,
    pub xdg_state_home: String,
    pub xdg_cache_home: String,
    pub local_provider_overrides: Vec<String>,
    pub mcp_credential_names: Vec<String>,
    pub mcp_challenge: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Protocol {
    pub session_id_meta: String,
    pub child_session_meta: String,
    pub compaction_meta: String,
    pub retry_meta: String,
    pub provider_prefix: String,
    pub provider_auth: String,
    pub provider_rate_limit: String,
    pub provider_quota_names: Vec<String>,
    pub provider_transport: String,
    pub provider_timeout: String,
    pub provider_no_route: String,
    pub session_service: String,
    pub model_unavailable_prefix: String,
    pub retry_after_field: String,
    pub auth_error_code: i64,
    pub session_error_code: i64,
    pub always_checked_efforts: Vec<String>,
    pub compact_command: String,
    pub file_edit_tools: Vec<String>,
    pub steer_mechanism: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Install {
    pub exe_stem: String,
    pub version_prefixes: Vec<String>,
    pub shim_file: String,
    pub exe_file: String,
    pub package_segments: Vec<String>,
    pub bin_dir: String,
    pub npm_dir: String,
    pub arch_packages: Vec<Vec<String>>,
    pub unix_opt_root: String,
    pub home_dir: String,
    pub home_bin_dir: String,
    pub not_found_message: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct LocalProvider {
    pub schema_key: String,
    pub providers_key: String,
    pub model_key: String,
    pub name_key: String,
    pub limit_key: String,
    pub context_key: String,
    pub output_key: String,
    pub variants_key: String,
    pub variant_id_key: String,
    pub variant_body_key: String,
    pub reasoning_effort_key: String,
    pub base_url_key: String,
    pub api_key_key: String,
    pub api_key_template: String,
    pub package_key: String,
    pub settings_key: String,
    pub models_key: String,
    pub max_variants_per_model: usize,
    pub max_provider_id_bytes: usize,
    pub max_model_id_bytes: usize,
    pub max_effort_bytes: usize,
    pub max_package_bytes: usize,
    pub max_key_env_bytes: usize,
    pub max_safe_integer: u64,
    pub retired_fields: Vec<String>,
    pub legacy_provider_id: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Instructions {
    pub claude_file: String,
}

pub fn load() -> Result<OpencodeSettings> {
    let settings = read_settings()?;
    crate::instructions::validate_local(&settings)?;
    Ok(settings)
}

fn read_settings() -> Result<OpencodeSettings> {
    eliot_plugin::harness_settings::load("opencode", DEFAULTS)
}

/// The built-in original values only, for call sites that cannot fail
/// (static declarations and pure projections). A broken override is
/// reported by the fallible reads; here the original values keep working.
pub fn defaults() -> OpencodeSettings {
    toml::from_str(DEFAULTS).expect("harness-defaults.toml is valid")
}

pub fn load_or_defaults() -> OpencodeSettings {
    read_settings()
        .ok()
        .filter(|settings| crate::instructions::validate_local(settings).is_ok())
        .unwrap_or_else(defaults)
}

pub const DECLARATION: eliot_plugin::harness_settings::Declaration =
    eliot_plugin::harness_settings::Declaration::new::<OpencodeSettings>("opencode", DEFAULTS);
