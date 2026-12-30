//! The two ShellLink interfaces not exposed by windows-sys.
#![allow(unsafe_code, reason = "IShellLinkW and IPersistFile ABI")]

use super::{Failure, display, foreign, wide};
use std::{
    ffi::c_void,
    path::Path,
    ptr::{null, null_mut},
};
use windows_sys::{
    Win32::{
        Foundation::RPC_E_CHANGED_MODE,
        System::Com::{
            CLSCTX_INPROC_SERVER, COINIT_APARTMENTTHREADED, CoCreateInstance, CoInitializeEx,
            CoUninitialize,
        },
        UI::Shell::{SLGP_RAWPATH, ShellLink},
    },
    core::{GUID, HRESULT, IUnknown_Vtbl, PCWSTR, PWSTR},
};

type Object = *mut c_void;
const LINK: GUID = GUID::from_u128(0x000214f9_0000_0000_c000_000000000046);
const FILE: GUID = GUID::from_u128(0x0000010b_0000_0000_c000_000000000046);

// Vtable prefixes through the last method used.
#[repr(C)]
struct Link {
    base: IUnknown_Vtbl,
    get_path: unsafe extern "system" fn(Object, PWSTR, i32, Object, u32) -> HRESULT,
    id_list_description_working_dir_arguments: [usize; 8],
    hotkey_show_cmd_icon_location: [usize; 6],
    set_relative_path: usize,
    resolve: usize,
    set_path: unsafe extern "system" fn(Object, PCWSTR) -> HRESULT,
}
#[repr(C)]
struct Persist {
    base: IUnknown_Vtbl,
    get_class_id: usize,
    is_dirty: usize,
    load: unsafe extern "system" fn(Object, PCWSTR, u32) -> HRESULT,
    save: unsafe extern "system" fn(Object, PCWSTR, i32) -> HRESULT,
}

struct Interface(Object);

impl Drop for Interface {
    fn drop(&mut self) {
        // SAFETY: both owned interfaces begin with IUnknown.
        unsafe { ((**self.0.cast::<*const IUnknown_Vtbl>()).Release)(self.0) };
    }
}

struct Apartment(HRESULT);

impl Drop for Apartment {
    fn drop(&mut self) {
        if self.0 >= 0 {
            // SAFETY: balanced on this thread, after both interfaces drop.
            unsafe { CoUninitialize() };
        }
    }
}

fn check(status: HRESULT) -> Result<(), Failure> {
    if status < 0 {
        return Err(Failure::new(
            4,
            format!("Start Menu shortcut: HRESULT {status:#010x}"),
        ));
    }
    Ok(())
}

pub(super) fn shortcut(path: &Path, target: &Path, create: bool) -> Result<(), Failure> {
    let path = wide(&display(path));
    let target = display(target);
    // SAFETY: the IIDs select the matching vtables above. Only successful
    // calls transfer references. All path buffers live through their call.
    unsafe {
        let apartment = Apartment(CoInitializeEx(null(), COINIT_APARTMENTTHREADED as u32));
        if apartment.0 != RPC_E_CHANGED_MODE {
            check(apartment.0)?;
        }
        let mut raw = null_mut();
        check(CoCreateInstance(
            &ShellLink,
            null_mut(),
            CLSCTX_INPROC_SERVER,
            &LINK,
            &mut raw,
        ))?;
        let link = Interface(raw);
        let shell = &**link.0.cast::<*const Link>();
        check((shell.base.QueryInterface)(link.0, &FILE, &mut raw))?;
        let file = Interface(raw);
        let persist = &**file.0.cast::<*const Persist>();
        if create {
            check((shell.set_path)(link.0, wide(&target).as_ptr()))?;
            return check((persist.save)(file.0, path.as_ptr(), 1));
        }
        check((persist.load)(file.0, path.as_ptr(), 0))?;
        let mut buf = [0u16; 260];
        check((shell.get_path)(
            link.0,
            buf.as_mut_ptr(),
            buf.len() as i32,
            null_mut(),
            SLGP_RAWPATH as u32,
        ))?;
        let end = buf.iter().position(|&c| c == 0).ok_or_else(foreign)?;
        let found = String::from_utf16(&buf[..end]).map_err(|_| foreign())?;
        if !eliot_core::workspace_paths_equal(&found, &target) {
            return Err(foreign());
        }
    }
    Ok(())
}
