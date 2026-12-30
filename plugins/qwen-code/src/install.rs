//! Qwen Code install discovery. Qwen Code ships no native executable: its
//! `qwen` command is a script that runs `cli-entry.js` with a JavaScript
//! runtime. Swarm pins that runtime as the executable and passes the entry
//! script as the first argument, so neither a shell nor a `.cmd` shim takes
//! part in a launch.
//!
//! Only a runtime inside a Qwen Code install is accepted: the standalone
//! layout (also bundled by Qwen Code Desktop), `<root>/node/node(.exe)` or
//! `<root>/bun/bun(.exe)` beside `<root>/lib/cli-entry.js`. The entry is a
//! fixed function of the runtime path, never of PATH. A shared runtime, such as the
//! `node` that runs an npm install, cannot name one package and is refused.
//!
//! The layout itself is settings: see `settings.rs` and
//! `harness-defaults.toml` (`[harness.qwen-code]` in `config.toml`).

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

use eliot_core as core;
use eliot_core::ErrorCode;
use eliot_plugin::install::{InstallDiscovery, InstallStrategy, local_roots, path_search_dirs};

use crate::settings::{Install, QwenSettings};

/// The platform environment a read-only Qwen Code child needs (Node needs
/// `SystemRoot` on Windows), taken from this process. The names are
/// settings (`env.probe_environment`); QWEN_HOME selects the native home.
pub(crate) fn platform_environment() -> Vec<(OsString, OsString)> {
    crate::settings::load_or_defaults()
        .env
        .probe_environment
        .iter()
        .filter_map(|name| std::env::var_os(name).map(|value| (OsString::from(name), value)))
        .collect()
}

/// The Qwen Code install declaration read by shared install code.
pub fn discovery() -> InstallDiscovery {
    InstallDiscovery {
        name: "qwen-code",
        model_hold_revision: None,
        exe_stems: &["qwen"],
        strategy: InstallStrategy::MetadataVersion(package_version),
        allow_script_wrapper: false,
        ide_hint_subpath: None,
        candidates: candidate_paths,
        searched: searched_locations,
        not_found: not_found_error,
        ide_missing: None,
    }
}

fn runtime_names(install: &Install) -> &[String] {
    if cfg!(windows) {
        &install.runtime_names_windows
    } else {
        &install.runtime_names_unix
    }
}

fn shim_names(install: &Install) -> &[String] {
    if cfg!(windows) {
        &install.shim_names_windows
    } else {
        &install.shim_names_unix
    }
}

fn join_segments(base: PathBuf, segments: &[String]) -> PathBuf {
    segments
        .iter()
        .fold(base, |path, segment| path.join(segment))
}

/// Standalone roots: each PATH `bin` directory holding a `qwen` shim, then
/// `QWEN_INSTALL_ROOT`, then the default per-user and Desktop locations.
fn standalone_roots(settings: &QwenSettings) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    let mut push = |root: PathBuf| {
        if !roots.contains(&root) {
            roots.push(root);
        }
    };
    for dir in path_search_dirs() {
        if shim_names(&settings.install)
            .iter()
            .any(|name| dir.join(name).is_file())
            && let Some(root) = dir.parent()
        {
            push(root.to_owned());
        }
    }
    if let Some(root) =
        std::env::var_os(&settings.env.install_root_env).filter(|root| !root.is_empty())
    {
        push(PathBuf::from(root));
    }
    for local in local_roots() {
        push(join_segments(
            local.clone(),
            &settings.install.standalone_dir,
        ));
        push(join_segments(local, &settings.install.desktop_dir));
    }
    roots
}

fn standalone_entry(settings: &QwenSettings, root: &Path) -> PathBuf {
    root.join(&settings.files.lib_dir)
        .join(&settings.files.entry_file)
}

pub(crate) fn candidate_paths() -> core::Result<Vec<PathBuf>> {
    let settings = crate::settings::load()?;
    let mut candidates = Vec::new();
    for root in standalone_roots(&settings) {
        if standalone_entry(&settings, &root).is_file() {
            for (dir, name) in settings
                .install
                .runtime_dirs
                .iter()
                .zip(runtime_names(&settings.install))
            {
                let runtime = root.join(dir).join(name);
                if runtime.is_file() && !candidates.contains(&runtime) {
                    candidates.push(runtime);
                }
            }
        }
    }
    if candidates.is_empty() {
        return Err(not_found_error(false, &searched_locations()));
    }
    Ok(candidates)
}

fn searched_locations() -> Vec<String> {
    let settings = crate::settings::load_or_defaults();
    standalone_roots(&settings)
        .iter()
        .map(|root| {
            standalone_entry(&settings, root)
                .to_string_lossy()
                .into_owned()
        })
        .collect()
}

fn not_found_error(_any_candidates: bool, searched: &[String]) -> core::Error {
    core::Error::new(
        ErrorCode::NotFound,
        format!(
            "Qwen Code is not installed; searched {}. Install Qwen Code standalone or Desktop, or name the runtime inside a Qwen Code install as the profile cmd",
            searched.join(", ")
        ),
    )
}

/// The install root of a runtime at `<root>/node/node(.exe)` or
/// `<root>/bun/bun(.exe)`.
fn install_root<'a>(settings: &QwenSettings, runtime: &'a Path) -> Option<&'a Path> {
    let dir = runtime.parent()?;
    let dir_name = dir.file_name()?.to_str()?;
    let file_name = runtime.file_name()?.to_str()?;
    settings
        .install
        .runtime_dirs
        .iter()
        .zip(runtime_names(&settings.install))
        .any(|(dir_expected, file_expected)| {
            if cfg!(windows) {
                dir_name.eq_ignore_ascii_case(dir_expected)
                    && file_name.eq_ignore_ascii_case(file_expected)
            } else {
                dir_name == dir_expected && file_name == file_expected
            }
        })
        .then(|| dir.parent())
        .flatten()
}

/// The `@qwen-code/qwen-code` manifest of the install a runtime belongs to.
fn package_manifest(settings: &QwenSettings, runtime: &Path) -> Option<serde_json::Value> {
    let manifest = std::fs::read(
        install_root(settings, runtime)?
            .join(&settings.files.lib_dir)
            .join(&settings.files.manifest_file),
    )
    .ok()?;
    let manifest: serde_json::Value = serde_json::from_slice(&manifest).ok()?;
    (manifest.get(&settings.files.manifest_name_key)?.as_str()? == settings.files.package_name)
        .then_some(manifest)
}

/// The `cli-entry.js` of the Qwen Code install that owns the runtime. There is
/// no fallback: a runtime outside an install, or an install whose entry or
/// package is gone, has no entry.
pub(crate) fn entry_for(runtime: &Path) -> Option<PathBuf> {
    let settings = crate::settings::load_or_defaults();
    package_manifest(&settings, runtime)?;
    let entry = standalone_entry(&settings, install_root(&settings, runtime)?);
    entry.is_file().then_some(entry)
}

/// The version of the Qwen Code package that owns the runtime.
pub(crate) fn package_version(runtime: &Path) -> Option<String> {
    let settings = crate::settings::load_or_defaults();
    entry_for(runtime)?;
    package_manifest(&settings, runtime)?
        .get(&settings.files.manifest_version_key)?
        .as_str()
        .map(str::to_owned)
}
