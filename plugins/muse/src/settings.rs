//! Everything this plugin knows about Muse, as settings.
//!
//! The original values live in `harness-defaults.toml` next to this
//! file; the owner overrides individual keys under `[harness.muse]`
//! in `config.toml`. Every load re-reads the file, so an edit applies
//! to the next agent start, model read or quota read. A bad key fails
//! the load with an error naming `harness.muse.<key>`.

use eliot_core::Result;
use serde::Deserialize;

const DEFAULTS: &str = include_str!("harness-defaults.toml");

#[derive(Clone, Debug, Deserialize)]
pub struct MuseSettings {
    pub install: Install,
    pub launch: Launch,
    pub dictionaries: Dictionaries,
    pub files: Files,
    pub protocol: Protocol,
    pub mcp: Mcp,
    pub models: Models,
    pub quota: Quota,
    pub env: Env,
    pub instructions: Instructions,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Install {
    pub launcher_dir: String,
    pub version_files: Vec<String>,
    pub searched_version_file: String,
    pub exe_stem: String,
    pub version_prefixes: Vec<String>,
    pub payload_prefix: String,
    pub payload_suffix: String,
    pub payload_max_version_chars: usize,
    pub max_directory_entries: usize,
    pub channel_file: String,
    pub channels: Vec<String>,
    pub channel_max_bytes: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Launch {
    pub args: Vec<String>,
    pub model_flag: String,
    pub contributor_suffix: String,
    pub contributor_mode_flag: String,
    pub contributor_mode_value: String,
    pub effort_config_flag: String,
    pub effort_config_key: String,
    pub disable_sandbox_flag: String,
    pub default_permissions: String,
    pub full_access_permissions: String,
    pub scope_prefix: String,
    pub shell_identity_disabled_env: String,
    pub shell_identity_disabled_value: String,
    pub eliot_home_env: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Dictionaries {
    pub approvals: Vec<String>,
    pub permissions: Vec<String>,
    pub efforts: Vec<String>,
    pub ask_modes: Vec<String>,
    pub auto_modes: Vec<String>,
    pub adhoc_modes: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Files {
    pub data_home_env: String,
    pub config_home_env: String,
    pub home_env: String,
    pub userprofile_env: String,
    pub local_share_path: Vec<String>,
    pub config_fallback_dir: String,
    pub muse_dir: String,
    pub home_dir: String,
    pub settings_file: String,
    pub max_settings_bytes: u64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Protocol {
    pub always_checked_efforts: Vec<String>,
    pub compact_command: String,
    pub file_edit_tools: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Mcp {
    pub file: String,
    pub servers_key: String,
    pub enabled_key: String,
    pub owner_key: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Models {
    pub args: Vec<String>,
    pub catalogue_provider: String,
    pub timeout_secs: u64,
    pub max_output_bytes: usize,
    pub catalog_dir: String,
    pub catalog_file: String,
    pub rows_field: String,
    pub model_id_field: String,
    pub default_field: String,
    pub effort_variants_field: String,
    pub effort_tier_field: String,
    pub display_label_field: String,
    pub contributor_label_suffix: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Quota {
    pub args: Vec<String>,
    pub timeout_secs: u64,
    pub max_output_bytes: usize,
    pub credential_backend_env: String,
    pub credential_backend_file_value: String,
    pub login_env: String,
    pub login_value: String,
    pub no_auto_update_env: String,
    pub no_auto_update_value: String,
    pub channel_env: String,
    pub strip_env_prefixes: Vec<String>,
    pub logged_out_text: String,
    pub usage_error_prefix: String,
    pub schema_field: String,
    pub schema_version: u64,
    pub allowance_field: String,
    pub reason_field: String,
    pub limit_kind_field: String,
    pub used_percent_field: String,
    pub resets_at_field: String,
    pub as_of_field: String,
    pub tier_field: String,
    pub source_field: String,
    pub mint_source: String,
    pub source_fallback: String,
    pub tier_max_chars: usize,
    pub reason_max_chars: usize,
    pub logged_out_prefixes: Vec<String>,
    pub logged_out_words: Vec<String>,
    pub windows: Vec<QuotaWindowDef>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct QuotaWindowDef {
    pub label: String,
    pub key: String,
    pub duration_mins: i64,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Env {
    pub auth_scope: Vec<String>,
    pub managed_update: Vec<String>,
    pub forwarded_update: String,
    pub protected_env: Vec<String>,
    pub alternate_route: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Instructions {
    pub agents_file: String,
    pub override_file: String,
}

pub fn load() -> Result<MuseSettings> {
    let settings = read_settings()?;
    crate::instructions::validate_local(&settings)?;
    Ok(settings)
}

fn read_settings() -> Result<MuseSettings> {
    eliot_plugin::harness_settings::load("muse", DEFAULTS)
}

/// The built-in original values only, for call sites that cannot fail
/// (the discovery fallback paths). A broken override is reported by
/// the fallible reads; here the original values keep working.
pub fn defaults() -> MuseSettings {
    toml::from_str(DEFAULTS).expect("harness-defaults.toml is valid")
}

pub fn load_or_defaults() -> MuseSettings {
    read_settings()
        .ok()
        .filter(|settings| crate::instructions::validate_local(settings).is_ok())
        .unwrap_or_else(defaults)
}

pub const DECLARATION: eliot_plugin::harness_settings::Declaration =
    eliot_plugin::harness_settings::Declaration::new::<MuseSettings>("muse", DEFAULTS);
