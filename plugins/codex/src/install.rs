//! Codex install discovery: the harness launches `codex` by name, so
//! there is no install search. Readers pin the resolved executable later.

use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_plugin::install::{InstallDiscovery, InstallStrategy};
use std::path::PathBuf;

/// The Codex install declaration read by shared install code.
pub fn discovery() -> InstallDiscovery {
    InstallDiscovery {
        name: "codex",
        model_hold_revision: None,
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
