use eliot_plugin::harness_settings::{self, Declaration};

const DEFAULTS: &str = include_str!("harness-defaults.toml");
pub const DECLARATION: Declaration = Declaration::new::<Settings>(crate::NAME, DEFAULTS);

#[derive(serde::Deserialize)]
pub struct Settings {
    pub exe_stem: String,
    pub agent_args: Vec<String>,
    pub login_args: Vec<String>,
    pub probe_args: Vec<String>,
    pub effort_option: String,
    pub efforts: Vec<String>,
    pub steer_method: String,
    pub billing_method: String,
    pub file_edit_tools: Vec<String>,
}

pub(crate) fn load() -> eliot_core::Result<Settings> {
    harness_settings::load(crate::NAME, DEFAULTS)
}

pub(crate) fn defaults() -> Settings {
    toml::from_str(DEFAULTS).expect("valid Grok Build defaults")
}
