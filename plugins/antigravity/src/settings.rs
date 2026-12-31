//! Everything this plugin knows about Antigravity, as settings.
//!
//! The original values live in `harness-defaults.toml` next to this
//! file; the owner overrides individual keys under
//! `[harness.antigravity]` in `config.toml`. Every load re-reads the
//! file, so an edit applies to the next agent start, model read or
//! quota read. A bad key fails the load with an error naming
//! `harness.antigravity.<key>`.

use eliot_core::Result;
use serde::Deserialize;

const DEFAULTS: &str = include_str!("harness-defaults.toml");

#[derive(Clone, Debug, Deserialize)]
pub struct AntigravitySettings {
    pub launch: Launch,
    pub models: Models,
    pub delete: Delete,
    pub quota: Quota,
    pub dictionaries: Dictionaries,
    pub files: Files,
    pub protocol: Protocol,
    pub install: Install,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Launch {
    pub args: Vec<String>,
    pub skip_permissions_flag: String,
    pub add_dir_flag: String,
    pub gemini_dir_flag: String,
    pub isolated_scope_marker: String,
    pub isolated_suffix: String,
    pub config_scope_env: Vec<String>,
    pub config_scope_prefix: String,
    pub model_option: String,
    pub thought_level_option: String,
    pub selector_kind: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Models {
    pub args: Vec<String>,
    pub timeout_secs: u64,
    pub max_bytes: usize,
    pub max_models: usize,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Delete {
    pub args: Vec<String>,
    pub timeout_secs: u64,
    pub max_bytes: usize,
    pub max_id_len: usize,
    pub not_found_template: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Quota {
    pub args: Vec<String>,
    pub timeout_secs: u64,
    pub output_limit: usize,
    pub confirmation_code: String,
    pub group_families: Vec<String>,
    pub group_markers: Vec<Vec<String>>,
    pub max_groups: usize,
    pub max_buckets: usize,
    pub weekly_name: String,
    pub weekly_label: String,
    pub weekly_duration_mins: i64,
    pub short_window_label: String,
    pub short_window_contains: String,
    pub short_window_suffix: String,
    pub short_window_equals: String,
    pub external_env_markers: Vec<String>,
    pub gateway_env_prefix: String,
    pub probe_env: Vec<String>,
    pub probe_env_extra: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Dictionaries {
    pub modes: Vec<String>,
    pub efforts: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Files {
    pub protected_home_paths: Vec<String>,
    pub protected_cleanup_names: Vec<String>,
    pub mcp_name: String,
    pub mcp_config_file: String,
    pub mcp_config_dir: String,
    pub mcp_global_dir: String,
    pub mcp_workspace_settings: String,
    pub mcp_workspace_layers: Vec<String>,
    pub mcp_redirected_home_key: String,
    pub mcp_plugins_directory: String,
    pub mcp_plugins_manifest: String,
    pub mcp_redirect_keys: Vec<String>,
    pub mcp_servers_key: String,
    pub mcp_disabled_key: String,
    pub mcp_http_keys: Vec<String>,
    pub instructions_home_subdir: String,
    pub instructions_user_paths: Vec<String>,
    pub instructions_project_path: String,
    pub hooks_dir: String,
    pub hooks_file: String,
    pub skills_dir: String,
    pub hook_command_tail: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Protocol {
    pub compact_command: String,
    pub checkpoint_source: String,
    pub checkpoint_type: String,
    pub checkpoint_status: String,
    pub file_edit_tools: Vec<String>,
    pub always_checked_efforts: Vec<String>,
    pub steer_mechanism: String,
    pub steer_turn_refusal: String,
    pub stop_success_reasons: Vec<String>,
    pub stop_interrupted_reasons: Vec<String>,
    pub stop_failure_reasons: Vec<String>,
    pub quota_warning_prefix: String,
    pub quota_individual_text: String,
    pub quota_third_party_text: String,
    pub quota_resets_prefix: String,
    pub owner_rules_pointer: String,
    pub owner_rules_root: String,
    pub owner_rules_section: String,
    pub owner_rules_leaf: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Install {
    pub name: String,
    pub cli_stem: String,
    pub cli_file: String,
    pub linux_alias: String,
    pub exe_stems: Vec<String>,
    pub version_prefixes: Vec<String>,
    pub ide_hint: Vec<String>,
    pub fixed_credential_route: String,
}

pub fn load() -> Result<AntigravitySettings> {
    let settings = read_settings()?;
    crate::instructions::validate_local(&settings)?;
    crate::instructions::validate_duplicates(&settings)?;
    Ok(settings)
}

fn read_settings() -> Result<AntigravitySettings> {
    eliot_plugin::harness_settings::load("antigravity", DEFAULTS)
}

/// The built-in original values only, for call sites that cannot fail
/// (the capability declaration and its static dictionaries). A broken
/// override is reported by the fallible reads; here the original values
/// keep working.
pub fn defaults() -> AntigravitySettings {
    toml::from_str(DEFAULTS).expect("harness-defaults.toml is valid")
}

pub fn load_or_defaults() -> AntigravitySettings {
    read_settings()
        .ok()
        .filter(|settings| crate::instructions::validate_local(settings).is_ok())
        .unwrap_or_else(defaults)
}

pub const DECLARATION: eliot_plugin::harness_settings::Declaration =
    eliot_plugin::harness_settings::Declaration::new::<AntigravitySettings>(
        "antigravity",
        DEFAULTS,
    );
