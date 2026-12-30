//! On Windows, pin the native Muse payload through the vendor launcher
//! directory. On Unix, look for the directly installed native binary.

#[cfg(windows)]
mod update;
use eliot_core::ErrorCode;
#[cfg(windows)]
pub(crate) use update::installed_channel;

use eliot_core as core;
use eliot_plugin::install::{
    InstallDiscovery, InstallStrategy, candidate_paths_unix, launcher_manifest_version,
    unix_candidate_locations,
};
use std::{
    ffi::OsString,
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
};

// The vendor launcher directory, its version-file names and the
// directory-size bound for fallback discovery are settings: see
// `settings::Install` (`[harness.muse] install.*`).

/// The Muse install declaration read by shared install code.
pub fn discovery() -> InstallDiscovery {
    InstallDiscovery {
        name: "muse",
        model_hold_revision: Some(model_hold_revision),
        exe_stems: &["muse"],
        strategy: InstallStrategy::MetadataVersion(payload_version),
        allow_script_wrapper: false,
        ide_hint_subpath: None,
        candidates: candidate_paths,
        searched: searched_locations,
        not_found: not_found_error,
        ide_missing: None,
    }
}

pub(crate) fn model_hold_revision(
    environment: &serde_json::Map<String, serde_json::Value>,
) -> Option<String> {
    model_hold_revision_for_path(&model_hold_settings_path(environment)?)
}

pub(crate) fn model_hold_settings_path(
    environment: &serde_json::Map<String, serde_json::Value>,
) -> Option<PathBuf> {
    settings_path_for(|name| {
        environment
            .iter()
            .find(|(key, _)| {
                if cfg!(windows) {
                    key.eq_ignore_ascii_case(name)
                } else {
                    key.as_str() == name
                }
            })
            .and_then(|(_, value)| value.as_str())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    })
}

pub(crate) fn settings_path_for_vars(environment: &[(OsString, OsString)]) -> Option<PathBuf> {
    settings_path_for(|name| {
        eliot_plugin::native_cli::unique_environment_value(environment, name)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    })
}

fn settings_path_for(lookup: impl Fn(&str) -> Option<PathBuf>) -> Option<PathBuf> {
    let files = &crate::settings::load_or_defaults().files;
    let directory = if let Some(path) = lookup(&files.config_home_env) {
        path
    } else {
        lookup(&files.home_env)
            .or_else(|| lookup(&files.userprofile_env))?
            .join(&files.config_fallback_dir)
    };
    directory
        .is_absolute()
        .then(|| directory.join(&files.muse_dir).join(&files.settings_file))
}

pub(crate) fn model_hold_revision_for_path(path: &Path) -> Option<String> {
    let max_settings_bytes = crate::settings::load_or_defaults().files.max_settings_bytes;
    let settings = match File::open(path) {
        Ok(file) => {
            let mut bytes = Vec::new();
            file.take(max_settings_bytes + 1)
                .read_to_end(&mut bytes)
                .ok()?;
            if bytes.len() as u64 > max_settings_bytes {
                return None;
            }
            Some(core::api::sha256_hex(&bytes))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(_) => return None,
    };
    let binary = candidate_paths().ok()?.into_iter().next()?;
    let metadata = binary.metadata().ok()?;
    let installed = (binary, metadata.len(), metadata.modified().ok()?);
    let encoded = serde_json::to_vec(&(installed, path, settings)).ok()?;
    Some(core::api::sha256_hex(&encoded))
}

fn payload_version(path: &Path) -> Option<String> {
    if !cfg!(windows) {
        return None;
    }
    let settings = crate::settings::load_or_defaults();
    let (expected, version) =
        manifest_payload(Path::new(&settings.install.launcher_dir), &settings.install)?;
    path.to_str()?
        .eq_ignore_ascii_case(expected.to_str()?)
        .then_some(version)
}

fn manifest_payload(
    directory: &Path,
    install: &crate::settings::Install,
) -> Option<(PathBuf, String)> {
    let version_files: Vec<&str> = install.version_files.iter().map(String::as_str).collect();
    let version = launcher_manifest_version(directory, &version_files)?;
    let path = directory.join(format!(
        "{}{}{}",
        install.payload_prefix, version, install.payload_suffix
    ));
    fs::symlink_metadata(&path)
        .ok()?
        .is_file()
        .then_some((path, version))
}

pub(crate) fn candidate_paths() -> core::Result<Vec<PathBuf>> {
    let settings = crate::settings::load()?;
    if cfg!(windows) {
        candidate_paths_windows(Path::new(&settings.install.launcher_dir), &settings.install)
    } else {
        candidate_paths_unix(&settings.install.exe_stem, &[], not_found_error)
    }
}

fn candidate_paths_windows(
    launcher_dir: &Path,
    install: &crate::settings::Install,
) -> core::Result<Vec<PathBuf>> {
    if let Some((native, _)) = manifest_payload(launcher_dir, install) {
        return Ok(vec![native]);
    }

    // A sole regular payload can launch without a verified version.
    let refusal = |reason| {
        core::Error::new(
            ErrorCode::ProfileError,
            format!(
                "muse native executable {reason}; searched {}",
                launcher_dir.display()
            ),
        )
    };
    let entries = fs::read_dir(launcher_dir).map_err(|_| refusal("directory is unavailable"))?;
    let mut selected = None;
    for (index, entry) in entries.enumerate() {
        if index == install.max_directory_entries {
            return Err(refusal("inventory exceeds the discovery bound"));
        }
        let entry = entry.map_err(|_| refusal("inventory could not be read"))?;
        let name = entry.file_name().to_ascii_lowercase();
        let is_payload = name
            .to_str()
            .and_then(|name| name.strip_prefix(install.payload_prefix.as_str()))
            .and_then(|suffix| suffix.strip_suffix(install.payload_suffix.as_str()))
            .is_some_and(|suffix| {
                !suffix.is_empty()
                    && suffix.len() <= install.payload_max_version_chars
                    && !suffix.chars().any(char::is_control)
            });
        if !is_payload {
            continue;
        }
        let kind = entry
            .file_type()
            .map_err(|_| refusal("identity could not be read"))?;
        if kind.is_symlink() || (kind.is_file() && selected.replace(entry.path()).is_some()) {
            return Err(refusal(
                "selection is ambiguous or redirects through a link",
            ));
        }
    }
    selected
        .map(|path| vec![path])
        .ok_or_else(|| refusal("was not found"))
}

fn searched_locations() -> Vec<String> {
    let settings = crate::settings::load_or_defaults();
    if cfg!(windows) {
        vec![
            Path::new(&settings.install.launcher_dir)
                .join(&settings.install.searched_version_file)
                .to_string_lossy()
                .into_owned(),
        ]
    } else {
        unix_candidate_locations(&settings.install.exe_stem, &[])
    }
}

fn not_found_error(_any_candidates: bool, searched: &[String]) -> core::Error {
    core::Error::new(
        ErrorCode::ProfileError,
        format!(
            "muse native executable was not found; searched {}",
            searched.join(", ")
        ),
    )
}

/// Resolve the vendor binary for quota reads: the discovery-selected native
/// payload, refused when the file or any ancestor redirects through a link,
/// junction, or mount point. Quota executes this binary directly and never
/// runs the launcher script.
#[cfg(windows)]
pub(crate) fn verified_quota_binary() -> core::Result<PathBuf> {
    let unavailable =
        || core::Error::new(ErrorCode::Unsupported, "Muse vendor binary is unavailable");
    let binary = candidate_paths()
        .map_err(|_| unavailable())?
        .into_iter()
        .next()
        .ok_or_else(unavailable)?;
    for ancestor in binary.ancestors() {
        let metadata = fs::symlink_metadata(ancestor).map_err(|_| unavailable())?;
        if metadata.file_type().is_symlink() || is_reparse_point(&metadata) {
            return Err(unavailable());
        }
    }
    if !binary.is_file() {
        return Err(unavailable());
    }
    Ok(binary)
}

#[cfg(windows)]
fn is_reparse_point(metadata: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
    metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}
