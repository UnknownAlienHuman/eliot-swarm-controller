//! Native file and folder selection through the `windows-pickers` library
//! (the same `windows-rs` source as Reactor): one folder (a project's
//! checkout, an existing Swarm data directory), or files to attach. The
//! modal is owned by this desktop, so cancelling changes nothing.
#![allow(
    unsafe_code,
    reason = "The dialog owner is this desktop's active window."
)]

use std::ffi::c_void;

use windows_pickers::{FolderPicker, OpenFilePicker};
use windows_sys::Win32::UI::Input::KeyboardAndMouse::GetActiveWindow;

/// This desktop's window, which owns the modal.
fn owner() -> *mut c_void {
    // SAFETY: reads this thread's active window for use as a dialog owner.
    unsafe { GetActiveWindow().cast() }
}

/// One folder (a project's checkout), or `None` when cancelled.
pub fn pick_folder(title: &str) -> Result<Option<String>, String> {
    FolderPicker::new()
        .title(title)
        .show_for_hwnd(owner())
        .map(|picked| picked.map(|path| path.to_string_lossy().into_owned()))
        .map_err(|error| format!("Could not choose a folder: {error}"))
}

/// Files to attach (empty when cancelled).
pub fn pick_files(title: &str) -> Result<Vec<String>, String> {
    OpenFilePicker::new()
        .title(title)
        .show_multiple_for_hwnd(owner())
        .map(|paths| {
            paths
                .iter()
                .map(|path| path.to_string_lossy().into_owned())
                .collect()
        })
        .map_err(|error| format!("Could not choose files: {error}"))
}
