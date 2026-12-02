//! Repair the daemon's Windows private-directory DACL.

use super::write_protected_dacl;
use eliot_client::data_dir::{
    DATA_DIR_ACL_UNREPAIRABLE_LOCATION, DATA_DIR_OWNER_LOCATION, ForeignDataDirAce,
};
use eliot_client::platform::windows::{
    acl_repair_failed, check_no_reparse_components, inspect_current_user_acl, open_security_handle,
    security_handle_identity,
};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result, display_path};
use std::fmt::Write as _;
use std::path::Path;
use windows_sys::Win32::Storage::FileSystem::{
    FILE_TRAVERSE, READ_CONTROL, SYNCHRONIZE, WRITE_DAC,
};

pub(crate) fn repair_managed_dir_acl(path: &Path) -> Result<Vec<ForeignDataDirAce>> {
    check_no_reparse_components(path)?;
    let handle = open_security_handle(path, READ_CONTROL, true)?;
    let acl = inspect_current_user_acl(path, &handle, true, true)?;
    let Some(problem) = acl.problem(path, true) else {
        return Ok(Vec::new());
    };

    // Reopen for writing and reread on that same handle. A concurrent repair
    // may already have restored the expected access, or ownership may differ.
    let original_identity = security_handle_identity(path, &handle)
        .map_err(|error| acl_repair_failed(&problem, &error))?;
    check_no_reparse_components(path).map_err(|error| acl_repair_failed(&problem, &error))?;
    let handle = open_security_handle(path, READ_CONTROL | WRITE_DAC, true)
        .map_err(|error| acl_repair_failed(&problem, &error))?;
    let reopened_identity = security_handle_identity(path, &handle)
        .map_err(|error| acl_repair_failed(&problem, &error))?;
    if reopened_identity != original_identity {
        let path_text = display_path(&path.to_string_lossy());
        let error = Error::new(
            ErrorCode::UnsafeDataDir,
            format!(
                "private data directory identity changed before ACL repair on {path_text} (original volume {:08x}, file index {:016x}; reopened volume {:08x}, file index {:016x})",
                original_identity.volume_serial,
                original_identity.file_index,
                reopened_identity.volume_serial,
                reopened_identity.file_index,
            ),
        );
        return Err(acl_repair_failed(&problem, &error));
    }
    let acl = inspect_current_user_acl(path, &handle, true, true)
        .map_err(|error| acl_repair_failed(&problem, &error))?;
    let Some(problem) = acl.problem(path, true) else {
        return Ok(Vec::new());
    };

    let owner_sid = acl.current_user_sid.clone();
    let mut sddl = format!("D:P(A;OICI;FA;;;{owner_sid})");
    for sid in acl
        .entries
        .iter()
        .filter(|entry| entry.allowed)
        .filter_map(|entry| entry.sid.as_deref())
    {
        let _ = write!(sddl, "(A;;0x{:08x};;;{sid})", FILE_TRAVERSE | SYNCHRONIZE);
    }
    write_protected_dacl(path, &handle, &sddl, true)
        .map_err(|error| acl_repair_failed(&problem, &error))?;
    let verified = inspect_current_user_acl(path, &handle, true, true)
        .map_err(|error| acl_repair_unrepairable(&problem, &error))?;
    if let Some(error) = verified.problem(path, true) {
        return Err(acl_repair_unrepairable(&problem, &error));
    }
    for entry in acl.entries.iter().filter(|entry| entry.allowed) {
        if !verified
            .entries
            .iter()
            .any(|retained| retained.sid == entry.sid)
        {
            let error = Error::new(
                ErrorCode::PlatformAcl,
                format!(
                    "retained traversal rights 0x{:08x} for SID {} could not be verified",
                    FILE_TRAVERSE | SYNCHRONIZE,
                    entry.sid.as_deref().unwrap_or("unavailable"),
                ),
            );
            return Err(acl_repair_unrepairable(&problem, &error));
        }
    }
    Ok(acl
        .entries
        .into_iter()
        .filter(|entry| !entry.allowed)
        .collect())
}

fn acl_repair_unrepairable(problem: &Error, error: &Error) -> Error {
    let failure = acl_repair_failed(problem, error);
    if error.failure_where.as_deref() == Some(DATA_DIR_OWNER_LOCATION) {
        failure
    } else {
        failure.with_where(DATA_DIR_ACL_UNREPAIRABLE_LOCATION)
    }
}
