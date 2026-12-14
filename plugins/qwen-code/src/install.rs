//! Qwen Code install discovery. Qwen Code ships no native executable: its
//! `qwen` command is a script that runs `cli-entry.js` with a JavaScript
//! runtime. Swarm pins that runtime as the executable and passes the entry
//! script as the first argument, so neither a shell nor a `.cmd` shim takes
//! part in a launch.
//!
//! Only a runtime inside a Qwen Code install is accepted: the standalone
//! layout (also bundled by Qwen Code Desktop), `<root>/node/node(.exe)` or
//! `<root>/bun/bun(.exe)` beside `<root>/lib/cli-entry.js`. The entry is a
//! fixed function of the pinned runtime path, never of PATH, so the runtime's
//! qualification also binds its package. A shared runtime, such as the
//! `node` that runs an npm install, cannot name one package and is refused.

use std::{
    ffi::OsString,
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    time::Instant,
};

use eliot_core as core;
use eliot_core::{
    ErrorCode,
    api::{RouteExecutableIdentity, TaskRouteCapability},
};
use eliot_plugin::install::{InstallDiscovery, InstallStrategy, local_roots, path_search_dirs};

const PACKAGE_NAME: &str = "@qwen-code/qwen-code";
const ENTRY: &str = "cli-entry.js";

/// Environment the capability probe keeps; `QWEN_HOME` selects the native home.
const ACP_PROBE_ENVIRONMENT: &[&str] = &[
    "HOME",
    "LOCALAPPDATA",
    "APPDATA",
    "PATH",
    "QWEN_HOME",
    "SystemRoot",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "WINDIR",
];

/// The platform environment a read-only Qwen Code child needs (Node needs
/// `SystemRoot` on Windows), taken from this process.
pub(crate) fn platform_environment() -> Vec<(OsString, OsString)> {
    ACP_PROBE_ENVIRONMENT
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
        cli_identity: None,
        version_identity: None,
        allow_script_wrapper: false,
        ide_hint_subpath: None,
        timeout_label: None,
        candidates: candidate_paths,
        searched: searched_locations,
        not_found: not_found_error,
        ide_missing: None,
        ide_unsupported: None,
        timeout_newer: None,
    }
}

fn runtime_names() -> [&'static str; 2] {
    if cfg!(windows) {
        ["node.exe", "bun.exe"]
    } else {
        ["node", "bun"]
    }
}

fn shim_names() -> &'static [&'static str] {
    if cfg!(windows) {
        &["qwen.cmd", "qwen.ps1", "qwen"]
    } else {
        &["qwen"]
    }
}

/// Standalone roots: each PATH `bin` directory holding a `qwen` shim, then
/// `QWEN_INSTALL_ROOT`, then the default per-user and Desktop locations.
fn standalone_roots() -> Vec<PathBuf> {
    let mut roots = Vec::new();
    let mut push = |root: PathBuf| {
        if !roots.contains(&root) {
            roots.push(root);
        }
    };
    for dir in path_search_dirs() {
        if shim_names().iter().any(|name| dir.join(name).is_file())
            && let Some(root) = dir.parent()
        {
            push(root.to_owned());
        }
    }
    if let Some(root) = std::env::var_os("QWEN_INSTALL_ROOT").filter(|root| !root.is_empty()) {
        push(PathBuf::from(root));
    }
    for local in local_roots() {
        push(local.join("qwen-code"));
        push(
            local
                .join("Qwen Code Desktop")
                .join("runtime")
                .join("qwen-code"),
        );
    }
    roots
}

fn standalone_entry(root: &Path) -> PathBuf {
    root.join("lib").join(ENTRY)
}

pub(crate) fn candidate_paths() -> core::Result<Vec<PathBuf>> {
    let mut candidates = Vec::new();
    for root in standalone_roots() {
        if standalone_entry(&root).is_file() {
            for (dir, name) in ["node", "bun"].into_iter().zip(runtime_names()) {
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
    standalone_roots()
        .iter()
        .map(|root| standalone_entry(root).to_string_lossy().into_owned())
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
fn install_root(runtime: &Path) -> Option<&Path> {
    let dir = runtime.parent()?;
    let dir_name = dir.file_name()?.to_str()?;
    let file_name = runtime.file_name()?.to_str()?;
    ["node", "bun"]
        .into_iter()
        .zip(runtime_names())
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
fn package_manifest(runtime: &Path) -> Option<serde_json::Value> {
    let manifest = std::fs::read(install_root(runtime)?.join("lib").join("package.json")).ok()?;
    let manifest: serde_json::Value = serde_json::from_slice(&manifest).ok()?;
    (manifest.get("name")?.as_str()? == PACKAGE_NAME).then_some(manifest)
}

/// The `cli-entry.js` of the Qwen Code install that owns the runtime. There is
/// no fallback: a runtime outside an install, or an install whose entry or
/// package is gone, has no entry.
pub(crate) fn entry_for(runtime: &Path) -> Option<PathBuf> {
    package_manifest(runtime)?;
    let entry = standalone_entry(install_root(runtime)?);
    entry.is_file().then_some(entry)
}

/// The version of the Qwen Code package that owns the runtime.
pub(crate) fn package_version(runtime: &Path) -> Option<String> {
    entry_for(runtime)?;
    package_manifest(runtime)?
        .get("version")?
        .as_str()
        .map(str::to_owned)
}

/// Negotiate the pinned Qwen Code Task capabilities with a bounded ACP
/// `initialize`, without creating or loading a session.
pub fn task_route_capability_probe(
    executable: RouteExecutableIdentity,
    deadline: Instant,
) -> Pin<Box<dyn Future<Output = core::Result<Vec<TaskRouteCapability>>> + Send>> {
    Box::pin(async move {
        let entry = entry_for(Path::new(&executable.path)).ok_or_else(|| {
            core::Error::new(
                ErrorCode::NativeReadback,
                "Qwen Code entry script beside the pinned runtime is unavailable",
            )
        })?;
        eliot_plugin::acp::probe::task_route_capabilities(
            executable,
            &[entry.into_os_string(), OsString::from("--acp")],
            ACP_PROBE_ENVIRONMENT,
            deadline,
            "Qwen Code",
        )
        .await
    })
}
