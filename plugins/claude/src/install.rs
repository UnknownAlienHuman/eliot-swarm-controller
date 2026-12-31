//! Claude CLI discovery across native versioned installs and PATH.

use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_plugin::install::{
    InstallDiscovery, InstallStrategy, is_native_executable, local_roots, native_exe_name,
    parse_cli_version, path_search_dirs, roaming_roots, user_profile,
};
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

pub fn discovery() -> InstallDiscovery {
    InstallDiscovery {
        name: install_name(),
        model_hold_revision: None,
        exe_stems: exe_stems(),
        strategy: InstallStrategy::NewestVerified,
        allow_script_wrapper: false,
        ide_hint_subpath: None,
        candidates: candidate_paths,
        searched: searched_locations,
        not_found: not_found_error,
        ide_missing: None,
    }
}

fn join_segments(base: PathBuf, segments: &[String]) -> PathBuf {
    segments
        .iter()
        .fold(base, |path, segment| path.join(segment))
}

/// Expand one `extra_candidates` template. `{exe}` is the platform
/// executable name; `{home}`, `{roaming}` and `{local}` expand once per
/// matching root, and a template without a root placeholder expands as
/// a plain path.
fn expand_template(template: &str, exe: &str) -> Vec<PathBuf> {
    let template = template.replace("{exe}", exe);
    let roots: Vec<(&str, Vec<PathBuf>)> = vec![
        ("{home}", user_profile().into_iter().collect()),
        ("{roaming}", roaming_roots()),
        ("{local}", local_roots()),
    ];
    for (placeholder, paths) in roots {
        if template.contains(placeholder) {
            return paths
                .iter()
                .map(|root| PathBuf::from(template.replace(placeholder, &root.to_string_lossy())))
                .collect();
        }
    }
    vec![PathBuf::from(template)]
}

fn extra_candidates(settings: &crate::settings::Install, exe: &str) -> Vec<PathBuf> {
    let templates = if cfg!(windows) {
        &settings.extra_candidates_windows
    } else {
        &settings.extra_candidates_unix
    };
    templates
        .iter()
        .flat_map(|template| expand_template(template, exe))
        .collect()
}

pub(crate) fn candidate_paths() -> core::Result<Vec<PathBuf>> {
    let settings = crate::settings::load()?;
    let install = &settings.install;
    let exe = native_exe_name(&install.exe_stem);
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
            let versioned = join_segments(root, &install.roaming_versioned);
            for version in entries(versioned) {
                for hash in entries(version.clone()) {
                    versions.push((version.clone(), hash.join(&exe)));
                }
            }
        }
    }
    if let Some(home) = user_profile() {
        let versioned = join_segments(home, &install.home_versioned);
        for version in entries(versioned) {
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
        add(join_segments(home, &install.home_bin).join(&exe));
    }
    for path in extra_candidates(install, &exe) {
        add(path);
    }
    Ok(paths)
}

fn searched_locations() -> Vec<String> {
    let settings = crate::settings::load_or_defaults();
    let install = &settings.install;
    let exe = native_exe_name(&install.exe_stem);
    if !cfg!(windows) {
        let mut locations = eliot_plugin::install::unix_candidate_locations(&install.exe_stem, &[]);
        let versioned = install.home_versioned.join("/");
        locations.push(format!("~/{versioned}/<version>"));
        return locations;
    }
    let mut locations = vec![format!("{exe} on PATH")];
    if let Some(home) = user_profile() {
        locations.push(
            join_segments(home.clone(), &install.home_bin)
                .join(&exe)
                .display()
                .to_string(),
        );
        locations.push(
            join_segments(home, &install.home_versioned)
                .join("<version>")
                .join(&exe)
                .display()
                .to_string(),
        );
    }
    for root in roaming_roots() {
        locations.push(
            join_segments(root.clone(), &install.roaming_versioned)
                .join("<version>/<hash>")
                .join(&exe)
                .display()
                .to_string(),
        );
    }
    for path in extra_candidates(install, &exe) {
        locations.push(path.display().to_string());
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
