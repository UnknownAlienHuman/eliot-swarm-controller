//! Claude CLI discovery across native versioned installs and PATH.

use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_plugin::install::{
    InstallDiscovery, InstallStrategy, is_native_executable, local_roots, native_exe_name,
    parse_cli_version, path_search_dirs, roaming_roots, user_profile,
};
use std::path::PathBuf;

pub fn discovery() -> InstallDiscovery {
    InstallDiscovery {
        name: "claude",
        model_hold_revision: None,
        exe_stems: &["claude"],
        strategy: InstallStrategy::NewestVerified,
        allow_script_wrapper: false,
        ide_hint_subpath: None,
        candidates: candidate_paths,
        searched: searched_locations,
        not_found: not_found_error,
        ide_missing: None,
    }
}

pub(crate) fn candidate_paths() -> core::Result<Vec<PathBuf>> {
    let exe = native_exe_name("claude");
    let entries = |path: PathBuf| {
        std::fs::read_dir(path)
            .into_iter()
            .flatten()
            .flatten()
            .map(|f| f.path())
    };
    let mut versions = Vec::new();
    if cfg!(windows) {
        for root in roaming_roots() {
            for version in entries(root.join("Claude/claude-code")) {
                for hash in entries(version.clone()) {
                    versions.push((version.clone(), hash.join(&exe)));
                }
            }
        }
    }
    if let Some(home) = user_profile() {
        for version in entries(home.join(".local/share/claude/versions")) {
            let cli = if version.is_file() {
                version.clone()
            } else {
                version.join(&exe)
            };
            versions.push((version, cli));
        }
    }
    versions.sort_by_cached_key(|(version, path)| {
        (
            std::cmp::Reverse(
                version
                    .file_name()
                    .and_then(|v| v.to_str())
                    .and_then(parse_cli_version),
            ),
            path.clone(),
        )
    });
    let mut paths = Vec::new();
    let mut add = |path: PathBuf| {
        if path.is_absolute() && is_native_executable(&path) && !paths.contains(&path) {
            paths.push(path);
        }
    };
    for (_, path) in versions {
        add(path);
    }
    for dir in path_search_dirs() {
        add(dir.join(&exe));
    }
    if let Some(home) = user_profile() {
        add(home.join(".local/bin").join(&exe));
    }
    if cfg!(windows) {
        for root in roaming_roots() {
            add(root.join("npm").join(&exe));
        }
        for root in local_roots() {
            add(root.join("Programs/claude").join(&exe));
        }
    } else {
        add("/usr/local/bin/claude".into());
    }
    Ok(paths)
}

fn searched_locations() -> Vec<String> {
    if !cfg!(windows) {
        let mut locations = eliot_plugin::install::unix_candidate_locations("claude", &[]);
        locations.push("~/.local/share/claude/versions/<version>".into());
        return locations;
    }
    let mut locations = vec!["claude.exe on PATH".to_owned()];
    if let Some(home) = user_profile() {
        locations.push(home.join(".local/bin/claude.exe").display().to_string());
        locations.push(
            home.join(".local/share/claude/versions/<version>/claude.exe")
                .display()
                .to_string(),
        );
    }
    for root in roaming_roots() {
        locations.push(
            root.join("Claude/claude-code/<version>/<hash>/claude.exe")
                .display()
                .to_string(),
        );
        locations.push(root.join("npm/claude.exe").display().to_string());
    }
    for root in local_roots() {
        locations.push(
            root.join("Programs/claude/claude.exe")
                .display()
                .to_string(),
        );
    }
    locations
}

fn not_found_error(_any_candidates: bool, searched: &[String]) -> core::Error {
    core::Error::new(
        ErrorCode::ProfileError,
        format!(
            "Standalone Claude CLI was not found; searched {}. Install Claude Code or select a native executable explicitly with --cmd",
            searched.join(", ")
        ),
    )
}
