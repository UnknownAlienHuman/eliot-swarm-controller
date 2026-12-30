//! OpenCode install discovery: an npm-installed OpenCode resolves through
//! its shim to the native exe inside the package. The shim itself
//! (`opencode.cmd`) must never be frozen.

use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_plugin::install::{
    InstallDiscovery, InstallStrategy, candidate_paths_unix, find_on_path, is_script_wrapper,
    path_search_dirs, roaming_roots, unix_candidate_locations, user_profile,
};
use std::path::{Path, PathBuf};

/// The OpenCode install declaration read by shared install code.
pub fn discovery() -> InstallDiscovery {
    InstallDiscovery {
        name: "opencode",
        model_hold_revision: None,
        exe_stems: &["opencode"],
        strategy: InstallStrategy::FirstExisting,
        allow_script_wrapper: false,
        ide_hint_subpath: None,
        candidates: candidate_paths,
        searched: searched_locations,
        not_found: not_found_error,
        ide_missing: None,
    }
}

pub(crate) fn candidate_paths() -> core::Result<Vec<PathBuf>> {
    let settings = crate::settings::load()?;
    if cfg!(windows) {
        candidate_paths_windows(&settings)
    } else {
        candidate_paths_unix(
            &settings.install.exe_stem,
            &unix_install_dirs(&settings),
            not_found_error,
        )
    }
}

/// Candidate native executables for an npm-installed OpenCode, in priority
/// order: the shim target
/// (`<shim-dir>/node_modules/@opencode/cli/bin/opencode.exe`) for every
/// discovered `opencode.cmd` shim, then each known package-local path under
/// every roaming root (the shim itself must never be frozen).
fn package_candidates(shim_dirs: &[PathBuf], roaming: &[PathBuf]) -> Vec<PathBuf> {
    let settings = crate::settings::load_or_defaults();
    let package: Vec<&str> = settings
        .install
        .package_segments
        .iter()
        .map(String::as_str)
        .collect();
    fn package_bin(
        root: &Path,
        package: &[&str],
        extra: &[String],
        bin_dir: &str,
        exe_file: &str,
    ) -> PathBuf {
        let mut path = root.to_owned();
        for segment in package
            .iter()
            .copied()
            .chain(extra.iter().map(String::as_str))
        {
            path = path.join(segment);
        }
        path.join(bin_dir).join(exe_file)
    }
    let mut candidates = Vec::new();
    let mut push = |path: PathBuf| {
        if !candidates.contains(&path) {
            candidates.push(path);
        }
    };
    for dir in shim_dirs {
        push(package_bin(
            dir,
            &package,
            &[],
            &settings.install.bin_dir,
            &settings.install.exe_file,
        ));
    }
    for root in roaming {
        let npm = root.join(&settings.install.npm_dir);
        push(package_bin(
            &npm,
            &package,
            &[],
            &settings.install.bin_dir,
            &settings.install.exe_file,
        ));
        for arch in &settings.install.arch_packages {
            push(package_bin(
                &npm,
                &package,
                arch,
                &settings.install.bin_dir,
                &settings.install.exe_file,
            ));
        }
    }
    candidates
}

fn shim_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    let mut push = |dir: PathBuf| {
        if !dirs.contains(&dir) {
            dirs.push(dir);
        }
    };
    let settings = crate::settings::load_or_defaults();
    for dir in path_search_dirs() {
        if dir.join(&settings.install.shim_file).is_file() {
            push(dir);
        }
    }
    for root in roaming_roots() {
        push(root.join(&settings.install.npm_dir));
    }
    dirs
}

fn candidate_paths_windows(
    settings: &crate::settings::OpencodeSettings,
) -> core::Result<Vec<PathBuf>> {
    // Follow the npm shim to the native exe inside the package: the shim
    // itself (opencode.cmd) must never be frozen.
    let roaming = roaming_roots();
    let candidates = package_candidates(&shim_dirs(), &roaming);
    let mut searched: Vec<String> = candidates
        .iter()
        .map(|path| path.to_string_lossy().into_owned())
        .collect();
    for candidate in &candidates {
        if candidate.is_file() {
            let path = candidate.to_string_lossy().into_owned();
            if !is_script_wrapper(&path) {
                return Ok(vec![candidate.clone()]);
            }
        }
    }
    if let Some(found) = find_on_path(&settings.install.exe_file) {
        let path = found.to_string_lossy().into_owned();
        if !is_script_wrapper(&path) && Path::new(&path).is_absolute() {
            return Ok(vec![found]);
        }
        searched.push(format!(
            "{} on PATH (wrapper or non-absolute)",
            settings.install.exe_file
        ));
    } else {
        searched.push(format!("{} on PATH", settings.install.exe_file));
    }
    Err(not_found_error(!candidates.is_empty(), &searched))
}

/// OpenCode keeps its package-specific Unix install roots after shared PATH
/// and `/usr/local/bin` discovery.
fn unix_install_dirs(settings: &crate::settings::OpencodeSettings) -> Vec<PathBuf> {
    let mut extras = vec![PathBuf::from(&settings.install.unix_opt_root)];
    if let Some(home) = user_profile() {
        extras.push(
            home.join(&settings.install.home_dir)
                .join(&settings.install.home_bin_dir),
        );
    }
    extras
}

fn searched_locations() -> Vec<String> {
    let settings = crate::settings::load_or_defaults();
    if cfg!(windows) {
        let roaming = roaming_roots();
        let mut searched: Vec<String> = package_candidates(&shim_dirs(), &roaming)
            .iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect();
        searched.push(format!("{} on PATH", settings.install.exe_file));
        searched
    } else {
        unix_candidate_locations(&settings.install.exe_stem, &unix_install_dirs(&settings))
    }
}

fn not_found_error(_any_candidates: bool, searched: &[String]) -> core::Error {
    let settings = crate::settings::load_or_defaults();
    core::Error::new(
        ErrorCode::Unsupported,
        settings
            .install
            .not_found_message
            .replace("{}", &searched.join(", ")),
    )
}
