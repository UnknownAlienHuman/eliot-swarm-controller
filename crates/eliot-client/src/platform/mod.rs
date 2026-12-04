#[cfg(any(windows, test))]
mod data_owner;
#[cfg(target_os = "linux")]
pub mod linux_process;
#[cfg(unix)]
pub mod unix;
#[cfg(windows)]
pub mod windows;

use serde::Serialize;
use std::path::PathBuf;

pub fn is_reparse_point(metadata: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;

        metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    {
        let _ = metadata;
        false
    }
}

pub fn daemon_now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| time.as_millis())
}

pub const DATA_DIR_ACL_LOCATION: &str = "data_dir.acl";
pub const DATA_DIR_OWNER_LOCATION: &str = "data_dir.owner";
pub const DATA_DIR_ACL_UNREPAIRABLE_LOCATION: &str = "data_dir.acl.unrepairable";

/// An entry outside the expected current-user entry on a Windows private root.
#[derive(Serialize)]
pub struct ForeignDataDirAce {
    pub path: PathBuf,
    pub sid: Option<String>,
    pub rights: Option<u32>,
    pub ace_type: u8,
    pub flags: u8,
    pub allowed: bool,
}
