//! Everything this plugin knows about Qwen Code, as settings.
//!
//! The original values live in `harness-defaults.toml` next to this
//! file; the owner overrides individual keys under `[harness.qwen-code]`
//! in `config.toml`. Every load re-reads the file, so an edit applies
//! to the next agent start or model read. A bad key fails the load
//! with an error naming `harness.qwen-code.<key>`.

use eliot_core::Result;
use serde::Deserialize;

const DEFAULTS: &str = include_str!("harness-defaults.toml");

#[derive(Clone, Debug, Deserialize)]
pub struct QwenSettings {
    pub launch: Launch,
    pub models: Models,
    pub dictionaries: Dictionaries,
    pub files: Files,
    pub env: Env,
    pub protocol: Protocol,
    pub install: Install,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Launch {
    pub args: Vec<String>,
    pub chat_recording_flag: String,
    pub allowed_mcp_server_names_flag: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Models {
    pub method: String,
    pub args: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Dictionaries {
    pub modes: Vec<String>,
    pub efforts: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Files {
    pub home_env: String,
    pub home_dir: String,
    pub home_fallback_envs: Vec<String>,
    pub scope_prefix: String,
    pub entry_file: String,
    pub lib_dir: String,
    pub manifest_file: String,
    pub package_name: String,
    pub manifest_name_key: String,
    pub manifest_version_key: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Env {
    pub probe_environment: Vec<String>,
    pub install_root_env: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Protocol {
    pub model_option: String,
    pub effort_option: String,
    pub model_category: String,
    pub effort_category: String,
    pub select_kind: String,
    pub always_checked_efforts: Vec<String>,
    pub compact_command: String,
    pub file_edit_tools: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Install {
    pub exe_stem: String,
    pub runtime_dirs: Vec<String>,
    pub runtime_names_windows: Vec<String>,
    pub runtime_names_unix: Vec<String>,
    pub shim_names_windows: Vec<String>,
    pub shim_names_unix: Vec<String>,
    pub standalone_dir: Vec<String>,
    pub desktop_dir: Vec<String>,
}

pub fn load() -> Result<QwenSettings> {
    eliot_plugin::harness_settings::load("qwen-code", DEFAULTS)
}

/// The built-in original values only, for call sites that cannot fail
/// (install search reporting, entry lookup, profile field validation).
/// A broken override is reported by the fallible reads; here the
/// original values keep working.
pub fn defaults() -> QwenSettings {
    toml::from_str(DEFAULTS).expect("harness-defaults.toml is valid")
}

pub fn load_or_defaults() -> QwenSettings {
    load().unwrap_or_else(|_| defaults())
}

pub const DECLARATION: eliot_plugin::harness_settings::Declaration =
    eliot_plugin::harness_settings::Declaration::new::<QwenSettings>("qwen-code", DEFAULTS);
