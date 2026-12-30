//! Read the installed Windows launcher channel for quota metadata.

use std::{fs::File, io::Read, path::Path};

pub(crate) fn installed_channel() -> Option<String> {
    let install = crate::settings::load_or_defaults().install;
    read_marker(
        &Path::new(&install.launcher_dir).join(&install.channel_file),
        install.channel_max_bytes,
    )
    .filter(|channel| install.channels.iter().any(|known| known == channel))
}

fn read_marker(path: &Path, max_bytes: u64) -> Option<String> {
    let mut value = String::new();
    File::open(path)
        .ok()?
        .take(max_bytes)
        .read_to_string(&mut value)
        .ok()?;
    Some(value.trim_start_matches('\u{feff}').trim().to_owned())
}
