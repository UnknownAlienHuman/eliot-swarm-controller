//! Call the existing local Win32_Process.Create provider without a shell.

use ::windows::{
    Win32::{
        Foundation::RPC_E_TOO_LATE,
        System::{
            Com::{
                CLSCTX_INPROC_SERVER, COINIT_MULTITHREADED, CoCreateInstance, CoInitializeEx,
                CoInitializeSecurity, CoSetProxyBlanket, CoUninitialize, EOAC_NONE,
                RPC_C_AUTHN_LEVEL_PKT_PRIVACY, RPC_C_IMP_LEVEL_IMPERSONATE,
            },
            Rpc::{RPC_C_AUTHN_WINNT, RPC_C_AUTHZ_NONE},
            Variant::{InitVariantFromStringArray, VARIANT, VT_I4, VT_UI4},
            Wmi::{
                CIM_UINT32, IWbemClassObject, IWbemContext, IWbemLocator, IWbemServices,
                WBEM_FLAG_CONNECT_USE_MAX_WAIT, WBEM_GENERIC_FLAG_TYPE, WbemLocator,
            },
        },
    },
    core::{BSTR, IUnknown, Interface, PCWSTR, w},
};
use eliot_core::{Error, ErrorCode, Result};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

pub struct ObservedDetachedProcess {
    pub pid: u32,
    pub birth: u64,
    process: eliot_client::platform::windows::ProcessHandle,
}

impl ObservedDetachedProcess {
    pub fn require_outside_job(&self) -> Result<()> {
        if super::process_in_job(&self.process, std::ptr::null_mut())? {
            return Err(Error::windows_nested_job());
        }
        Ok(())
    }
}

fn windows_launch_filetime() -> u64 {
    let mut now = windows_sys::Win32::Foundation::FILETIME::default();
    // The coarse clock can still show the pre-dispatch tick when GetProcessTimes
    // already reports a later creation time for the running child.
    // SAFETY: the OS writes one FILETIME to this initialized stack slot.
    unsafe {
        windows_sys::Win32::System::SystemInformation::GetSystemTimePreciseAsFileTime(&mut now)
    };
    eliot_client::platform::windows::filetime_ticks(now)
}

fn observe_detached_process(
    pid: u32,
    executable: &str,
    not_before: u64,
) -> Result<ObservedDetachedProcess> {
    use eliot_client::platform::windows::{
        filetime_ticks, observed_process_state, open_observed_process,
    };

    let uncertain = |detail: &str| unknown(&format!("WMI returned PID {pid}: {detail}"));
    let (process, created, _, _) =
        open_observed_process(pid).map_err(|error| uncertain(&error.message))?;
    let birth = filetime_ticks(created);
    let observed_at = windows_launch_filetime();
    if !(not_before..=observed_at).contains(&birth) {
        return Err(uncertain(&format!(
            "creation FILETIME {birth} outside launch interval {not_before}..={observed_at}"
        )));
    }
    let image = super::process_image_path(process.raw())
        .ok_or_else(|| uncertain("could not read the process image path"))?;
    let image = eliot_core::display_path(&image);
    if !eliot_client::identity_data_dirs_equal(Path::new(&image), Path::new(executable)) {
        return Err(uncertain(
            "process image differs from the requested executable",
        ));
    }
    if observed_process_state(&process).map_err(|error| uncertain(&error.message))?
        != eliot_core::ProcessState::Running
    {
        return Err(uncertain("process exited before launch confirmation"));
    }
    Ok(ObservedDetachedProcess {
        pid,
        birth,
        process,
    })
}

const WAIT: Duration = Duration::from_secs(15);
const SYNC: WBEM_GENERIC_FLAG_TYPE = WBEM_GENERIC_FLAG_TYPE(0);

pub(crate) async fn start(
    executable: String,
    line: String,
    directory: String,
    show: u16,
    environment: Vec<String>,
) -> Result<ObservedDetachedProcess> {
    let deadline = Instant::now() + WAIT;
    let (send, receive) = oneshot::channel();
    std::thread::Builder::new()
        .name("operator-wmi-start".into())
        .spawn(move || {
            let result = launch(&executable, &line, &directory, show, &environment, deadline);
            let _ = send.send(result);
        })
        .map_err(|error| {
            Error::new(
                ErrorCode::PlatformIo,
                format!("start local WMI worker: {error}"),
            )
        })?;
    tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), receive)
        .await
        .map_err(|_| unknown("WMI worker did not return a launch result before the deadline"))?
        .map_err(|_| unknown("WMI worker stopped without a launch result"))?
}

struct Apartment;

impl Drop for Apartment {
    fn drop(&mut self) {
        // SAFETY: the instance lives only on its successfully initialized worker.
        unsafe { CoUninitialize() };
    }
}

fn launch(
    executable: &str,
    line: &str,
    directory: &str,
    show: u16,
    environment: &[String],
    deadline: Instant,
) -> Result<ObservedDetachedProcess> {
    if line.contains('\0')
        || directory.contains('\0')
        || environment.iter().any(|entry| entry.contains('\0'))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "WMI launch contains an embedded NUL",
        ));
    }
    // SAFETY: only this worker owns its apartment and all local WMI interfaces.
    // UTF-16 buffers and owned variants remain valid through their respective calls.
    unsafe {
        before_dispatch(
            CoInitializeEx(None, COINIT_MULTITHREADED).ok(),
            "initialize COM",
        )?;
        let _apartment = Apartment;
        let security = CoInitializeSecurity(
            None,
            -1,
            None,
            None,
            RPC_C_AUTHN_LEVEL_PKT_PRIVACY,
            RPC_C_IMP_LEVEL_IMPERSONATE,
            None,
            EOAC_NONE,
            None,
        );
        // A process-wide setup may already exist. This operation still requires
        // its explicit local authenticated proxy blanket below.
        if let Err(error) = security
            && error.code() != RPC_E_TOO_LATE
        {
            before_dispatch::<()>(Err(error), "initialize COM security")?;
        }

        let locator: IWbemLocator = before_dispatch(
            CoCreateInstance(&WbemLocator, None, CLSCTX_INPROC_SERVER),
            "create the WMI locator",
        )?;
        let empty = BSTR::new();
        let service = before_dispatch(
            locator.ConnectServer(
                &BSTR::from(r"ROOT\CIMV2"),
                &empty,
                &empty,
                &empty,
                WBEM_FLAG_CONNECT_USE_MAX_WAIT.0,
                &empty,
                None::<&IWbemContext>,
            ),
            "connect to local WMI",
        )?;
        before_dispatch(
            CoSetProxyBlanket(
                &service,
                RPC_C_AUTHN_WINNT,
                RPC_C_AUTHZ_NONE,
                PCWSTR::null(),
                RPC_C_AUTHN_LEVEL_PKT_PRIVACY,
                RPC_C_IMP_LEVEL_IMPERSONATE,
                None,
                EOAC_NONE,
            ),
            "authenticate the local WMI proxy",
        )?;

        let startup = before_dispatch(
            class(&service, &BSTR::from("Win32_ProcessStartup"))?.SpawnInstance(0),
            "create the process startup data",
        )?;
        let utf16: Vec<Vec<u16>> = environment
            .iter()
            .map(|item| item.encode_utf16().chain(Some(0)).collect())
            .collect();
        let values: Vec<PCWSTR> = utf16.iter().map(|item| PCWSTR(item.as_ptr())).collect();
        let env = before_dispatch(
            InitVariantFromStringArray(&values),
            "encode the process environment",
        )?;
        before_dispatch(
            startup.Put(w!("EnvironmentVariables"), 0, &env, 0),
            "set the process environment",
        )?;
        before_dispatch(
            startup.Put(w!("ShowWindow"), 0, &VARIANT::from(i32::from(show)), 0),
            "set the window mode",
        )?;

        let process = BSTR::from("Win32_Process");
        let mut input = None;
        let mut output = None;
        before_dispatch(
            class(&service, &process)?.GetMethod(w!("Create"), 0, &mut input, &mut output),
            "read the launch method",
        )?;
        let input = before_dispatch(
            input
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::PlatformIo,
                        "WMI did not provide launch parameters",
                    )
                })?
                .SpawnInstance(0),
            "create the launch input",
        )?;
        before_dispatch(
            input.Put(w!("CommandLine"), 0, &VARIANT::from(line), 0),
            "set the command line",
        )?;
        before_dispatch(
            input.Put(w!("CurrentDirectory"), 0, &VARIANT::from(directory), 0),
            "set the working directory",
        )?;
        let startup: IUnknown = before_dispatch(startup.cast(), "bind the startup data")?;
        before_dispatch(
            input.Put(w!("ProcessStartupInformation"), 0, &startup.into(), 0),
            "set the startup data",
        )?;

        if Instant::now() >= deadline {
            return Err(Error::new(
                ErrorCode::PlatformIo,
                "WMI launch deadline expired before dispatch",
            ));
        }
        let not_before = windows_launch_filetime();
        let mut result = None;
        service
            .ExecMethod(
                &process,
                &BSTR::from("Create"),
                SYNC,
                None::<&IWbemContext>,
                &input,
                Some(&mut result),
                None,
            )
            .map_err(|error| {
                unknown(&format!(
                    "WMI Create reply failed (HRESULT 0x{:08X})",
                    error.code().0
                ))
            })?;
        let result = result.ok_or_else(|| unknown("WMI Create did not return output"))?;
        let status = output_u32(&result, w!("ReturnValue"))?;
        if status != 0 {
            return Err(Error::new(
                ErrorCode::PlatformIo,
                format!("WMI could not start the release process (WMI result {status})"),
            ));
        }
        let pid = output_u32(&result, w!("ProcessId"))?;
        if pid == 0 {
            return Err(unknown("WMI Create did not return a process ID"));
        }
        observe_detached_process(pid, executable, not_before)
    }
}

fn class(service: &IWbemServices, name: &BSTR) -> Result<IWbemClassObject> {
    let mut object = None;
    // SAFETY: the service lives in the calling worker apartment and the
    // initialized output slot is writable for this synchronous call.
    unsafe {
        before_dispatch(
            service.GetObject(name, SYNC, None::<&IWbemContext>, Some(&mut object), None),
            "read the WMI class",
        )?;
    }
    object.ok_or_else(|| {
        Error::new(
            ErrorCode::PlatformIo,
            "WMI did not provide the requested class",
        )
    })
}

fn output_u32(result: &IWbemClassObject, field: PCWSTR) -> Result<u32> {
    let mut value = VARIANT::default();
    let mut kind = 0;
    // SAFETY: the worker owns the result; the VARIANT and CIM type output
    // slots are initialized and stay writable through Get.
    unsafe {
        result
            .Get(field, 0, &mut value, Some(&mut kind), None)
            .map_err(|_| unknown("WMI Create did not return a required output field"))?;
    }
    if kind != CIM_UINT32.0 {
        return Err(unknown("WMI Create returned an unexpected CIM type"));
    }
    match value.vt() {
        VT_I4 => i32::try_from(&value).map(|bits| u32::from_ne_bytes(bits.to_ne_bytes())),
        VT_UI4 => u32::try_from(&value),
        _ => return Err(unknown("WMI Create returned an unexpected VARIANT type")),
    }
    .map_err(|_| unknown("WMI Create returned invalid unsigned output"))
}

fn before_dispatch<T>(result: ::windows::core::Result<T>, action: &str) -> Result<T> {
    result.map_err(|error| {
        Error::new(
            ErrorCode::PlatformIo,
            format!("Could not {action} (HRESULT 0x{:08X})", error.code().0),
        )
    })
}

fn unknown(detail: &str) -> Error {
    Error::new(
        ErrorCode::Unknown,
        format!("{detail}; launch state may be unknown"),
    )
}
