//! Read the installed Windows launcher channel for quota metadata.

use std::{fs::File, io::Read, path::Path};

use super::LAUNCHER_DIR;

pub(crate) fn installed_channel() -> Option<String> {
    read_marker(&Path::new(LAUNCHER_DIR).join(".muse-channel"))
        .filter(|channel| matches!(channel.as_str(), "muse-stable" | "muse-canary"))
}

fn read_marker(path: &Path) -> Option<String> {
    let mut value = String::new();
    File::open(path)
        .ok()?
        .take(64)
        .read_to_string(&mut value)
        .ok()?;
    Some(value.trim_start_matches('\u{feff}').trim().to_owned())
}
