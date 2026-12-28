//! Read and validate the Windows private-directory DACL.
use super::{
    LocalSecurityDescriptor, SecurityHandle, check_no_reparse_components, check_owner,
    current_user_sid, open_security_handle, sid_pointer, sid_text, sid_to_string,
};
use crate::io_error;
use crate::platform::{
    DATA_DIR_ACL_LOCATION, DATA_DIR_ACL_UNREPAIRABLE_LOCATION, ForeignDataDirAce,
};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result, display_path};
use std::path::Path;
use std::ptr::null_mut;
use std::slice;
use windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED;
use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_FILE_OBJECT};
use windows_sys::Win32::Security::{
    ACCESS_ALLOWED_ACE, ACE_HEADER, ACE_INHERITED_OBJECT_TYPE_PRESENT, ACE_OBJECT_TYPE_PRESENT,
    ACL, CONTAINER_INHERIT_ACE, DACL_SECURITY_INFORMATION, EqualSid, GetAce,
    GetSecurityDescriptorControl, INHERITED_ACE, IsValidAcl, IsValidSid, OBJECT_INHERIT_ACE,
    OWNER_SECURITY_INFORMATION, PSID, SE_DACL_PROTECTED,
};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ALL_ACCESS, FILE_GENERIC_EXECUTE, FILE_GENERIC_READ, FILE_TRAVERSE, READ_CONTROL,
    SYNCHRONIZE, WRITE_DAC,
};
use windows_sys::Win32::System::SystemServices::{
    ACCESS_ALLOWED_ACE_TYPE, ACCESS_ALLOWED_CALLBACK_ACE_TYPE,
    ACCESS_ALLOWED_CALLBACK_OBJECT_ACE_TYPE, ACCESS_ALLOWED_COMPOUND_ACE_TYPE,
    ACCESS_ALLOWED_OBJECT_ACE_TYPE, ACCESS_DENIED_ACE_TYPE, ACCESS_DENIED_CALLBACK_ACE_TYPE,
    ACCESS_DENIED_CALLBACK_OBJECT_ACE_TYPE, ACCESS_DENIED_OBJECT_ACE_TYPE,
};

pub fn data_dir_acl_report(path: &Path) -> Result<Vec<ForeignDataDirAce>> {
    check_no_reparse_components(path)?;
    Ok(inspected_acl(path, true, false)?.entries)
}

pub fn check_acl_write_access(path: &Path, problem: &Error) -> Result<()> {
    check_no_reparse_components(path)?;
    open_security_handle(path, READ_CONTROL | WRITE_DAC, true)
        .map(drop)
        .map_err(|error| acl_repair_failed(problem, &error))
}

pub fn validate_current_user_acl(path: &Path, directory: bool) -> Result<()> {
    let acl = inspected_acl(path, directory, true)?;
    match acl.problem(path, directory) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Whether the directory still carries the DACL shape Swarm creates for a
/// directory it owns: protected, with an explicit current-user full-access
/// entry. Extra (foreign or capability) entries do not change the answer;
/// they are what a repair removes. Anything else is not proven to be
/// Swarm-created and must be refused, not rewritten.
pub fn swarm_created_acl_shape(path: &Path) -> Result<bool> {
    check_no_reparse_components(path)?;
    let handle = open_security_handle(path, READ_CONTROL, true)?;
    Ok(inspect_current_user_acl(path, &handle, true, true)?.is_swarm_created())
}

pub fn validate_store_file_acl(path: &Path) -> Result<()> {
    inspected_acl(path, false, true)?.validate_store(path)
}

/// NTFS can drop inherited read grants when repairing the parent. Never
/// accept write access here, or use this check to authorize opening SQLite.
pub fn validate_store_file_acl_before_root_repair(path: &Path) -> Result<()> {
    let mut acl = inspected_acl(path, false, true)?;
    if !acl.protected {
        acl.entries.retain(|entry| {
            !(u32::from(entry.ace_type) == ACCESS_ALLOWED_ACE_TYPE
                && entry.flags == INHERITED_ACE as u8
                && entry
                    .sid
                    .as_deref()
                    .is_some_and(|sid| sid != acl.current_user_sid)
                && entry.rights.is_some_and(|rights| {
                    rights & !(FILE_GENERIC_READ | FILE_GENERIC_EXECUTE) == 0
                }))
        });
    }
    acl.validate_store(path)
}

fn inspected_acl(path: &Path, directory: bool, require_owner: bool) -> Result<PrivateAcl> {
    let handle = open_security_handle(path, READ_CONTROL, directory)?;
    inspect_current_user_acl(path, &handle, directory, require_owner)
}

pub fn acl_repair_failed(problem: &Error, error: &Error) -> Error {
    let failure = Error::new(
        ErrorCode::UnsafeDataDir,
        format!(
            "could not repair private data ACL: {}; {}",
            problem.message, error.message
        ),
    );
    match error.failure_where.as_deref() {
        Some(where_) => failure.with_where(where_),
        None => failure,
    }
}

pub struct PrivateAcl {
    protected: bool,
    null_dacl: bool,
    has_owner_entry: bool,
    pub current_user_sid: String,
    pub entries: Vec<ForeignDataDirAce>,
}

impl PrivateAcl {
    /// The DACL shape Swarm writes when it creates a directory it owns:
    /// protected, with an explicit current-user full-access entry. Used as
    /// provenance before repairing a directory that carries no marker file.
    fn is_swarm_created(&self) -> bool {
        self.protected && self.has_owner_entry
    }

    fn validate_store(&self, path: &Path) -> Result<()> {
        if let Some(error) = self.problem(path, false)
            && !self.is_unprotected_inherited_owner_only()
        {
            return Err(error);
        }
        Ok(())
    }

    fn is_unprotected_inherited_owner_only(&self) -> bool {
        !self.protected
            && !self.null_dacl
            && !self.has_owner_entry
            && self.entries.len() == 1
            && self.entries.first().is_some_and(|entry| {
                entry.sid.as_deref() == Some(self.current_user_sid.as_str())
                    && entry.rights == Some(FILE_ALL_ACCESS)
                    && u32::from(entry.ace_type) == ACCESS_ALLOWED_ACE_TYPE
                    && entry.flags == INHERITED_ACE as u8
                    && !entry.allowed
            })
    }

    pub fn problem(&self, path: &Path, directory: bool) -> Option<Error> {
        let error = |message| {
            let error = Error::new(ErrorCode::UnsafeDataDir, message);
            if directory {
                error.with_where(DATA_DIR_ACL_LOCATION)
            } else {
                error
            }
        };
        let path = display_path(&path.to_string_lossy());
        if let Some(entry) = self.entries.iter().find(|entry| !entry.allowed) {
            let sid = entry.sid.as_deref().unwrap_or("unavailable");
            let rights = entry
                .rights
                .map_or_else(|| "unavailable".into(), |m| format!("0x{m:08x}"));
            return Some(error(format!(
                "private data ACL on {path} has an unexpected entry for SID {sid}, rights {rights}, type 0x{:02x}, flags 0x{:02x}",
                entry.ace_type, entry.flags,
            )));
        }
        let issue = if self.null_dacl {
            "has no DACL, granting unrestricted access"
        } else if !self.protected {
            "is not protected from inherited access"
        } else if !self.has_owner_entry {
            return Some(error(format!(
                "private data ACL on {path} is missing the required current-user full-access entry (SID {}, rights 0x{FILE_ALL_ACCESS:08x})",
                self.current_user_sid,
            )));
        } else {
            return None;
        };
        Some(error(format!(
            "private data ACL on {path} {issue} (expected current-user SID {}, rights 0x{FILE_ALL_ACCESS:08x})",
            self.current_user_sid,
        )))
    }
}

pub fn inspect_current_user_acl(
    path: &Path,
    handle: &SecurityHandle,
    directory: bool,
    require_owner: bool,
) -> Result<PrivateAcl> {
    let mut owner = null_mut();
    let mut dacl = null_mut();
    let mut descriptor = null_mut();
    // SAFETY: outputs are writable and the handle stays live for the call.
    let status = unsafe {
        GetSecurityInfo(
            handle.raw(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut dacl,
            null_mut(),
            &mut descriptor,
        )
    };
    if status != 0 {
        let error = io_error(
            &format!(
                "read private data ACL on {}",
                display_path(&path.to_string_lossy())
            ),
            std::io::Error::from_raw_os_error(status as i32),
        );
        return Err(if directory && status == ERROR_ACCESS_DENIED {
            error.with_where(DATA_DIR_ACL_UNREPAIRABLE_LOCATION)
        } else {
            error
        });
    }
    let descriptor = LocalSecurityDescriptor(descriptor);
    let user_sid = current_user_sid()?;
    if require_owner {
        // owner stays backed by the descriptor guard above.
        check_owner(path, owner, &user_sid, directory)?;
    }
    let mut control = 0u16;
    let mut revision = 0u32;
    // SAFETY: descriptor is valid and both outputs are writable.
    if unsafe { GetSecurityDescriptorControl(descriptor.0, &mut control, &mut revision) } == 0 {
        let source = std::io::Error::last_os_error();
        let permanent_read_failure =
            directory && source.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32);
        let error = io_error(
            &format!(
                "inspect private data ACL protection on {}",
                display_path(&path.to_string_lossy())
            ),
            source,
        );
        return Err(if permanent_read_failure {
            error.with_where(DATA_DIR_ACL_UNREPAIRABLE_LOCATION)
        } else {
            error
        });
    }
    let current_user_sid = sid_to_string(&user_sid)?;
    let mut acl = PrivateAcl {
        protected: control & SE_DACL_PROTECTED != 0,
        null_dacl: dacl.is_null(),
        has_owner_entry: false,
        current_user_sid,
        entries: Vec::new(),
    };
    if dacl.is_null() {
        return Ok(acl);
    }
    // SAFETY: dacl and its entries remain backed by the descriptor guard, and
    // user_sid remains backed by the current token buffer.
    unsafe { collect_acl_entries(path, &mut acl, dacl, sid_pointer(&user_sid), directory) }
        .map_err(|error| {
            if directory {
                error.with_where(DATA_DIR_ACL_UNREPAIRABLE_LOCATION)
            } else {
                error
            }
        })?;
    Ok(acl)
}

/// Both the DACL and the current-user SID must stay live during inspection.
unsafe fn collect_acl_entries(
    path: &Path,
    acl: &mut PrivateAcl,
    dacl: *const ACL,
    user_sid: PSID,
    directory: bool,
) -> Result<()> {
    // SAFETY: dacl comes from GetSecurityInfo and is still live.
    if unsafe { IsValidAcl(dacl) } == 0 {
        return Err(Error::new(
            ErrorCode::UnsafeDataDir,
            format!("invalid private data ACL on {}", path.display()),
        ));
    }
    let expected_flags = if directory {
        (OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE) as u8
    } else {
        0
    };
    // SAFETY: dacl was validated and its backing descriptor is live.
    let entry_count = unsafe { (*dacl).AceCount };
    for index in 0..u32::from(entry_count) {
        let mut pointer = null_mut();
        // SAFETY: the validated ACL has this index and pointer is writable.
        if unsafe { GetAce(dacl, index, &mut pointer) } == 0 || pointer.is_null() {
            return Err(io_error(
                "read private data ACL entry",
                std::io::Error::last_os_error(),
            ));
        }
        // SAFETY: GetAce returned an entry in an ACL validated by IsValidAcl.
        let header = unsafe { *pointer.cast::<ACE_HEADER>() };
        // SAFETY: the validated ACL bounds the entry and lives through the iteration.
        let bytes =
            unsafe { slice::from_raw_parts(pointer.cast::<u8>(), usize::from(header.AceSize)) };
        let (rights, sid) = read_ace(bytes, u32::from(header.AceType));
        let basic_allow = u32::from(header.AceType) == ACCESS_ALLOWED_ACE_TYPE && sid.is_some();
        if basic_allow
            && header.AceFlags == expected_flags
            && rights == Some(FILE_ALL_ACCESS)
            // SAFETY: read_ace supplies only a validated SID backed by bytes.
            && sid.is_some_and(|sid| unsafe { EqualSid(sid, user_sid) } != 0)
            && !acl.has_owner_entry
        {
            acl.has_owner_entry = true;
            continue;
        }
        let sid = sid.and_then(|sid| sid_text(sid).ok());
        let allowed = directory
            && basic_allow
            && header.AceFlags == 0
            && rights == Some(FILE_TRAVERSE | SYNCHRONIZE)
            && sid
                .as_deref()
                .is_some_and(|sid| sid.starts_with("S-1-15-3-"));
        acl.entries.push(ForeignDataDirAce {
            path: display_path(&path.to_string_lossy()).into(),
            sid,
            rights,
            ace_type: header.AceType,
            flags: header.AceFlags,
            allowed,
        });
    }
    Ok(())
}

/// Read only the mask and trustee for known DACL entry layouts. Object ACEs
/// may include zero, one or two GUIDs before the SID. Callback data follows it
/// and never participates in the basic allow rule.
fn read_ace(bytes: &[u8], ace_type: u32) -> (Option<u32>, Option<PSID>) {
    let sid_offset = std::mem::offset_of!(ACCESS_ALLOWED_ACE, SidStart);
    let offset = match ace_type {
        ACCESS_ALLOWED_ACE_TYPE
        | ACCESS_DENIED_ACE_TYPE
        | ACCESS_ALLOWED_CALLBACK_ACE_TYPE
        | ACCESS_DENIED_CALLBACK_ACE_TYPE => sid_offset,
        ACCESS_ALLOWED_COMPOUND_ACE_TYPE => sid_offset + 4,
        ACCESS_ALLOWED_OBJECT_ACE_TYPE
        | ACCESS_DENIED_OBJECT_ACE_TYPE
        | ACCESS_ALLOWED_CALLBACK_OBJECT_ACE_TYPE
        | ACCESS_DENIED_CALLBACK_OBJECT_ACE_TYPE => {
            let Some(flags) = ace_word(bytes, sid_offset) else {
                return (ace_word(bytes, 4), None);
            };
            let guid_count = (flags
                & (ACE_OBJECT_TYPE_PRESENT | ACE_INHERITED_OBJECT_TYPE_PRESENT))
                .count_ones();
            sid_offset + 4 + 16 * guid_count as usize
        }
        _ => return (None, None),
    };
    let rights = ace_word(bytes, std::mem::offset_of!(ACCESS_ALLOWED_ACE, Mask));
    let sid = bytes.get(offset..).and_then(|sid_bytes| {
        let header = sid_bytes.get(..8)?;
        let length = 8 + usize::from(header[1]) * 4;
        if ace_type == ACCESS_ALLOWED_ACE_TYPE && sid_bytes.len() != length {
            return None;
        }
        let sid_bytes = sid_bytes.get(..length)?;
        let sid = sid_bytes.as_ptr().cast_mut().cast();
        // SAFETY: the SID header and declared subauthorities are within the ACE.
        (unsafe { IsValidSid(sid) } != 0).then_some(sid)
    });
    (rights, sid)
}

fn ace_word(bytes: &[u8], offset: usize) -> Option<u32> {
    Some(u32::from_le_bytes(
        bytes.get(offset..offset + 4)?.try_into().ok()?,
    ))
}
