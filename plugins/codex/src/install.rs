//! Codex install discovery: the harness launches `codex` by name, so
//! there is no install search. Readers pin the resolved executable later.

use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_plugin::install::{InstallDiscovery, InstallStrategy};
use std::path::PathBuf;
use std::sync::OnceLock;

fn leaked(value: String) -> &'static str {
    Box::leak(value.into_boxed_str())
}

fn install_name() -> &'static str {
    static NAME: OnceLock<&'static str> = OnceLock::new();
    NAME.get_or_init(|| leaked(crate::settings::load_or_defaults().install.name))
}

fn exe_stems() -> &'static [&'static str] {
    static STEMS: OnceLock<&'static [&'static str]> = OnceLock::new();
    STEMS.get_or_init(|| {
        let stems: &'static [&'static str] = Box::leak(Box::new([leaked(
            crate::settings::load_or_defaults().install.exe_stem,
        )]));
        stems
    })
}

/// The Codex install declaration read by shared install code.
pub fn discovery() -> InstallDiscovery {
    InstallDiscovery {
        name: install_name(),
        model_hold_revision: None,
        exe_stems: exe_stems(),
        strategy: InstallStrategy::ByName,
        allow_script_wrapper: true,
        ide_hint_subpath: None,
        candidates: candidate_paths,
        searched: searched_locations,
        not_found: not_found_error,
        ide_missing: None,
    }
}

fn candidate_paths() -> core::Result<Vec<PathBuf>> {
    Ok(Vec::new())
}

fn searched_locations() -> Vec<String> {
    vec![crate::settings::load_or_defaults().install.searched]
}

fn not_found_error(_any_candidates: bool, searched: &[String]) -> core::Error {
    let name = crate::settings::load_or_defaults().install.name;
    core::Error::new(
        ErrorCode::Unsupported,
        format!(
            "{name} native executable was not found; searched {}",
            searched.join(", ")
        ),
    )
}
