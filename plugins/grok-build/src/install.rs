use std::path::PathBuf;

use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::install::{
    InstallDiscovery, InstallStrategy, is_native_executable, native_exe_name, path_search_dirs,
    user_profile,
};

use crate::settings;

pub fn discovery() -> InstallDiscovery {
    InstallDiscovery {
        name: crate::NAME,
        strategy: InstallStrategy::FirstExisting,
        model_hold_revision: None,
        allow_script_wrapper: false,
        ide_hint_subpath: None,
        candidates,
        searched: || vec!["PATH".into(), "~/.grok/bin".into()],
        not_found: |_, _| {
            Error::new(
                ErrorCode::NotFound,
                "Install Grok Build or set cmd to its native executable",
            )
        },
        ide_missing: None,
    }
}

pub(crate) fn candidates() -> Result<Vec<PathBuf>> {
    let name = native_exe_name(&settings::load()?.exe_stem);
    let dirs = path_search_dirs();
    let native = dirs.iter().map(|dir| dir.join(&name));
    let home = user_profile().map(|dir| dir.join(".grok/bin").join(&name));
    // The Windows npm shim delegates to this extracted package payload.
    let npm = dirs
        .iter()
        .filter(|_| cfg!(windows))
        .map(|dir| dir.join("node_modules/@xai-official/grok/bin/grok-native.exe"));
    Ok(native
        .chain(home)
        .chain(npm)
        .find(|path| path.is_absolute() && is_native_executable(path))
        .into_iter()
        .collect())
}
