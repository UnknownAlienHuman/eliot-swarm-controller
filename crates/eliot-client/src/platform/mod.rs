#[cfg(any(windows, test))]
mod data_owner;
#[cfg(target_os = "linux")]
pub mod linux_process;
#[cfg(unix)]
pub mod unix;
#[cfg(windows)]
pub mod windows;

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
