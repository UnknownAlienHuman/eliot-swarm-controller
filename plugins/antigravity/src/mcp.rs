use eliot_core::ErrorCode;
use std::{
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};

use eliot_core::{Error, Result};
/// Static copy for the capability declaration; keep in step with
/// `files.mcp_config_file` in `harness-defaults.toml`, which the
/// runtime reads through settings.
pub(super) const MCP_CONFIG_FILE: &str = "mcp_config.json";

fn files() -> crate::settings::Files {
    crate::settings::load_or_defaults().files
}

use crate::profile::Plan;
use eliot_plugin::acp::env::without_verbatim_prefix;

pub(crate) struct OwnedConfig(Option<PathBuf>);

impl OwnedConfig {
    /// The native process may still be reading this file after its owner is lost.
    pub(crate) fn preserve(mut self) {
        self.0.take();
    }
}

#[cfg(test)]
pub(super) fn owned_config_fixture(root: PathBuf) -> OwnedConfig {
    OwnedConfig(Some(root))
}

impl eliot_plugin::acp::vendor::OwnedNativeConfig for OwnedConfig {
    fn release(self: Box<Self>, process_exit_observed: bool) {
        if !process_exit_observed {
            (*self).preserve();
        }
    }
}

impl Drop for OwnedConfig {
    fn drop(&mut self) {
        let Some(root) = &self.0 else { return };
        let files = files();
        let _ = fs::remove_file(
            root.join(&files.mcp_config_dir)
                .join(&files.mcp_config_file),
        );
        let _ = fs::remove_dir(root.join(&files.mcp_config_dir));
        // Native conversations/logs survive for exact session/load on resume.
        let _ = fs::remove_dir(root);
    }
}

/// Install the daemon's prepared file in the native `--gemini-dir` layout.
/// The plugin owns its lifetime through native exit.
pub(crate) fn install(plan: &Plan, instance: &Path) -> Result<Option<OwnedConfig>> {
    let Some(root) = &plan.mcp_root else {
        return Ok(None);
    };
    let instance = without_verbatim_prefix(&fs::canonicalize(instance).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "Antigravity private instance directory is unavailable",
        )
    })?);
    let workspace = without_verbatim_prefix(&fs::canonicalize(&plan.launch.cwd).map_err(|_| {
        Error::new(
            ErrorCode::ProfileError,
            "Antigravity workspace is unavailable",
        )
    })?);
    if root.parent() != instance.parent()
        || root.starts_with(&workspace)
        || workspace.starts_with(root)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Antigravity MCP root is outside its private parent",
        ));
    }
    match fs::create_dir(root) {
        Ok(()) => (),
        Err(error) if error.kind() == ErrorKind::AlreadyExists && plan.resume.is_some() => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {
            return Err(Error::new(
                ErrorCode::AlreadyExists,
                "Fresh Antigravity MCP root already exists for this generation",
            ));
        }
        Err(_) => {
            return Err(Error::new(
                ErrorCode::IoError,
                "Could not create owned Antigravity MCP root",
            ));
        }
    }
    check_root(root)?;
    let config_dir = root.join(&files().mcp_config_dir);
    fs::create_dir_all(&config_dir).map_err(|_| {
        Error::new(
            ErrorCode::IoError,
            "Could not create owned Antigravity MCP config directory",
        )
    })?;
    if fs::canonicalize(&config_dir)
        .ok()
        .map(|path| without_verbatim_prefix(&path))
        != Some(without_verbatim_prefix(&config_dir))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Antigravity MCP config directory was redirected",
        ));
    }
    fs::rename(
        instance.join(&files().mcp_config_file),
        config_dir.join(&files().mcp_config_file),
    )
    .inspect_err(|_| {
        let _ = fs::remove_dir(&config_dir);
        let _ = fs::remove_dir(root);
    })
    .map_err(|_| {
        Error::new(
            ErrorCode::IoError,
            "Could not install the prepared Antigravity MCP config",
        )
    })?;
    Ok(Some(OwnedConfig(Some(root.clone()))))
}

fn check_root(root: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(root)
        .map_err(|_| Error::new(ErrorCode::Invalid, "Antigravity MCP root is unavailable"))?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity MCP root was redirected",
            ));
        }
    }
    if !metadata.is_dir()
        || fs::canonicalize(root)
            .ok()
            .map(|path| without_verbatim_prefix(&path))
            != Some(without_verbatim_prefix(root))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Antigravity MCP root was redirected",
        ));
    }
    Ok(())
}
