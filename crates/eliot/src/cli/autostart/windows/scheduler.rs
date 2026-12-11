//! One local, current-user Task Scheduler operation per CLI invocation.
#![allow(
    unsafe_code,
    reason = "Calling generated Windows COM and NLS bindings."
)]

use super::Failure;
use ::windows::{
    Win32::{
        Foundation::{HLOCAL, LPARAM, LocalFree, VARIANT_FALSE, VARIANT_TRUE},
        Globalization::{CSTR_EQUAL, CompareStringOrdinal, LCMAP_UPPERCASE, LCMapStringEx},
        Security::{Authorization::ConvertStringSidToSidW, EqualSid, LookupAccountNameW, PSID},
        System::{
            Com::{
                CLSCTX_INPROC_SERVER, COINIT_MULTITHREADED, CoCreateInstance, CoInitializeEx,
                CoInitializeSecurity, CoUninitialize, EOAC_NONE, RPC_C_AUTHN_LEVEL_PKT_PRIVACY,
                RPC_C_IMP_LEVEL_IMPERSONATE,
            },
            TaskScheduler::{
                IExecAction, ILogonTrigger, IRegisteredTask, ITaskDefinition, ITaskFolder,
                ITaskService, TASK_ACTION_EXEC, TASK_CREATE, TASK_INSTANCES_IGNORE_NEW,
                TASK_LOGON_INTERACTIVE_TOKEN, TASK_RUNLEVEL_LUA, TASK_TRIGGER_LOGON, TASK_UPDATE,
                TaskScheduler,
            },
            Variant::{VARIANT, VARIANT_0, VARIANT_0_0, VARIANT_0_0_0, VT_BSTR, VariantClear},
        },
    },
    core::{BSTR, Interface, PCWSTR, PWSTR, w},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    mem::ManuallyDrop,
    os::windows::ffi::OsStrExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::sync::oneshot;
use tokio::time::timeout;

const DEADLINE: Duration = Duration::from_secs(30);
const EXECUTION_TIME_LIMIT: &str = "PT0S";
const MAX_PLAN_BYTES: usize = 16 * 1024;

pub(super) async fn run(
    root: PathBuf,
    action: Option<(PathBuf, String)>,
    dry_run: bool,
) -> Result<Value, Failure> {
    let deadline = Instant::now() + DEADLINE;
    let (send, receive) = oneshot::channel();
    // COM stays on a dedicated thread. A timed-out spawn_blocking would keep
    // the Tokio CLI runtime alive while a Scheduler RPC was still outstanding.
    std::thread::Builder::new()
        .name("task-scheduler".into())
        .spawn(move || {
            let result = operation(&root, action, dry_run, || {
                if Instant::now() >= deadline || send.is_closed() {
                    return Err(deadline_failure());
                }
                Ok(())
            });
            let _ = send.send(result);
        })
        .map_err(|error| super::io_failure("start the Windows Task Scheduler operation", error))?;
    timeout(deadline.saturating_duration_since(Instant::now()), receive)
        .await
        .map_err(|_| deadline_failure())?
        .map_err(|_| {
            Failure::new(
                1,
                "Windows Task Scheduler operation ended; task state may be unknown",
            )
        })?
}

fn deadline_failure() -> Failure {
    Failure::new(
        1,
        "Windows Task Scheduler did not finish within 30 seconds; task state may be unknown",
    )
}

struct Identity {
    name: BSTR,
    description: BSTR,
    sid: BSTR,
}

impl Identity {
    fn new(root: &Path, sid: &str) -> Result<Self, Failure> {
        let root = root
            .to_str()
            .ok_or_else(|| Failure::new(2, "invalid Task Scheduler data directory"))?;
        let key = format!("{sid}\n{}", root.trim_end_matches(['\\', '/']));
        let source: Vec<u16> = key.encode_utf16().collect();
        let mut mapped = vec![0; source.len()];
        // SAFETY: immutable and mutable buffers are disjoint and correctly
        // sized. The empty locale is LOCALE_NAME_INVARIANT, not user locale.
        let size = unsafe {
            LCMapStringEx(
                w!(""),
                LCMAP_UPPERCASE,
                &source,
                Some(&mut mapped),
                None,
                None,
                LPARAM(0),
            )
        };
        if size as usize != source.len() {
            return Err(Failure::new(
                1,
                "could not map the legacy Task Scheduler identity",
            ));
        }
        let key = String::from_utf16(&mapped)
            .map_err(|_| Failure::new(1, "invalid mapped Task Scheduler identity"))?;
        let hash: String = Sha256::digest(key.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02X}"))
            .collect();
        Ok(Self {
            name: BSTR::from(format!("Eliot Swarm Daemon {hash}")),
            description: BSTR::from(format!("Eliot per-user daemon autostart v1:{hash}")),
            sid: BSTR::from(sid),
        })
    }
}

struct Apartment;

impl Drop for Apartment {
    fn drop(&mut self) {
        // SAFETY: this guard exists only after successful initialization on
        // this worker, and all interfaces are dropped before this guard.
        unsafe { CoUninitialize() };
    }
}

struct UserVariant(VARIANT);

impl UserVariant {
    fn new(sid: &BSTR) -> Self {
        Self(VARIANT {
            Anonymous: VARIANT_0 {
                Anonymous: ManuallyDrop::new(VARIANT_0_0 {
                    vt: VT_BSTR,
                    Anonymous: VARIANT_0_0_0 {
                        bstrVal: ManuallyDrop::new(sid.clone()),
                    },
                    ..Default::default()
                }),
            },
        })
    }
}

impl Drop for UserVariant {
    fn drop(&mut self) {
        // SAFETY: the initialized VT_BSTR owns its cloned SID.
        let _ = unsafe { VariantClear(&mut self.0) };
    }
}

struct TaskAction {
    executable: BSTR,
    arguments: BSTR,
}

struct Restart {
    count: i32,
    seconds: u64,
    interval: BSTR,
}

impl Restart {
    fn daemon() -> Self {
        let limit = eliot_daemon::crash::DAEMON_RESTART_LIMIT;
        let seconds = limit.retry_delay().as_secs();
        Self {
            count: i32::try_from(limit.burst.saturating_sub(1))
                .expect("fixed daemon restart limit fits i32"),
            seconds,
            interval: BSTR::from(if seconds.is_multiple_of(60) {
                format!("PT{}M", seconds / 60)
            } else {
                format!("PT{seconds}S")
            }),
        }
    }
}

fn operation(
    root: &Path,
    action: Option<(PathBuf, String)>,
    dry_run: bool,
    before_mutation: impl Fn() -> Result<(), Failure>,
) -> Result<Value, Failure> {
    let sid = eliot_client::platform::windows::current_user_sid_string().map_err(|_| {
        Failure::new(
            1,
            "could not identify the current Windows user for Task Scheduler",
        )
    })?;
    let identity = Identity::new(root, &sid)?;
    let action = action.map(|(executable, arguments)| TaskAction {
        executable: BSTR::from_wide(&executable.as_os_str().encode_wide().collect::<Vec<_>>()),
        arguments: BSTR::from(arguments),
    });
    let restart = Restart::daemon();
    let mut result = json!({
        "task": identity.name.display().to_string(),
        "scope": "current_user",
        "trigger": "logon",
        "restart_on_failure": {
            "interval_seconds": restart.seconds,
            "max_restarts": restart.count
        }
    });

    if dry_run {
        let (operation, would, requested_action, xml) = if let Some(action) = action {
            let scheduler = Scheduler::connect()?;
            // SAFETY: this worker owns the connected apartment and definition.
            let xml = unsafe {
                let task = api(
                    definition(&scheduler.service, &identity, &action, &restart),
                    "build the dry-run definition",
                )?;
                api(read(|out| task.XmlText(out)), "read the dry-run definition")?
            };
            (
                "install",
                "create_or_update_owned_task",
                json!({"path": action.executable.display().to_string(), "arguments": action.arguments.display().to_string()}),
                json!(xml.display().to_string()),
            )
        } else {
            (
                "uninstall",
                "remove_owned_task_if_present",
                Value::Null,
                Value::Null,
            )
        };
        result["state"] = json!("dry_run");
        result["operation"] = json!(operation);
        result["would"] = json!(would);
        result["description"] = json!(identity.description.display().to_string());
        result["os_mutations"] = json!(false);
        result["action"] = requested_action;
        result["task_xml"] = xml;
        if result.to_string().len() > MAX_PLAN_BYTES {
            return Err(Failure::new(
                1,
                "Windows Task Scheduler returned an oversized dry-run plan",
            ));
        }
    } else {
        let scheduler = Scheduler::connect()?;
        // SAFETY: all COM interfaces stay within the initialized apartment.
        result["state"] = json!(unsafe {
            apply(
                &scheduler.service,
                &identity,
                action.as_ref(),
                &restart,
                before_mutation,
            )
        }?);
    }
    Ok(result)
}

struct Scheduler {
    // Drop the interface before uninitializing the apartment.
    service: ITaskService,
    _apartment: Apartment,
}

impl Scheduler {
    fn connect() -> Result<Self, Failure> {
        // SAFETY: new CLI worker owns this COM apartment and initializes its
        // process COM security before COM calls. It only connects locally.
        unsafe {
            api(
                CoInitializeEx(None, COINIT_MULTITHREADED).ok(),
                "initialize COM",
            )?;
            let apartment = Apartment;
            api(
                CoInitializeSecurity(
                    None,
                    -1,
                    None,
                    None,
                    RPC_C_AUTHN_LEVEL_PKT_PRIVACY,
                    RPC_C_IMP_LEVEL_IMPERSONATE,
                    None,
                    EOAC_NONE,
                    None,
                ),
                "initialize Task Scheduler client security",
            )?;
            let service: ITaskService = api(
                CoCreateInstance(&TaskScheduler, None, CLSCTX_INPROC_SERVER),
                "open the local service",
            )?;
            let empty = VARIANT::default();
            api(
                service.Connect(&empty, &empty, &empty, &empty),
                "connect as the current user",
            )?;
            Ok(Self {
                service,
                _apartment: apartment,
            })
        }
    }
}

fn api<T>(result: ::windows::core::Result<T>, action: &str) -> Result<T, Failure> {
    result.map_err(|error| {
        Failure::new(
            1,
            format!(
                "Windows Task Scheduler could not {action} (HRESULT 0x{:08X})",
                error.code().0
            ),
        )
    })
}

unsafe fn apply(
    service: &ITaskService,
    identity: &Identity,
    action: Option<&TaskAction>,
    restart: &Restart,
    before_mutation: impl Fn() -> Result<(), Failure>,
) -> Result<&'static str, Failure> {
    // SAFETY: the calling worker initialized COM; all interfaces are owned
    // locally. Getter pointers are initialized, correctly typed and writable.
    unsafe {
        let empty = VARIANT::default();
        let folder = api(service.GetFolder(&BSTR::from("\\")), "open the root folder")?;
        let existing = api(task(&folder, &identity.name), "look up the exact task name")?;
        let state = if let Some(action) = action {
            let (mode, state) = if let Some(existing) = &existing {
                let definition = api(owned_definition(existing, identity), "verify task ownership")?
                    .ok_or_else(|| Failure::new(1, "the deterministic task name is occupied by a different task; it was not changed"))?;
                if api(
                    expected(
                        api(existing.Enabled(), "read whether the task is enabled")?,
                        &definition,
                        identity,
                        action,
                        restart,
                    ),
                    "verify the current task definition",
                )? {
                    return Ok("already_installed");
                }
                (TASK_UPDATE, "updated")
            } else {
                (TASK_CREATE, "installed")
            };
            let definition = api(
                definition(service, identity, action, restart),
                "build the requested definition",
            )?;
            let user = UserVariant::new(&identity.sid);
            before_mutation()?;
            api(
                folder.RegisterTaskDefinition(
                    &identity.name,
                    &definition,
                    mode.0,
                    &user.0,
                    &empty,
                    TASK_LOGON_INTERACTIVE_TOKEN,
                    &empty,
                ),
                "register the owned task; state may be unknown",
            )?;
            let postcondition = (|| -> ::windows::core::Result<bool> {
                let Some(task) = task(&folder, &identity.name)? else {
                    return Ok(false);
                };
                let Some(definition) = owned_definition(&task, identity)? else {
                    return Ok(false);
                };
                expected(task.Enabled()?, &definition, identity, action, restart)
            })();
            if !api(
                postcondition,
                "confirm the exact task definition after registration; state may be unknown",
            )? {
                return Err(Failure::new(
                    1,
                    "Task Scheduler did not retain the exact requested task definition",
                ));
            }
            state
        } else if let Some(existing) = existing {
            if api(
                owned_definition(&existing, identity),
                "verify task ownership",
            )?
            .is_none()
            {
                return Err(Failure::new(
                    1,
                    "the task identity or principal differs; use Task Scheduler to review it",
                ));
            }
            before_mutation()?;
            api(
                folder.DeleteTask(&identity.name, 0),
                "remove the owned task; state may be unknown",
            )?;
            if api(
                task(&folder, &identity.name),
                "confirm removal; state may be unknown",
            )?
            .is_some()
            {
                return Err(Failure::new(
                    1,
                    "Task Scheduler still reports a task at the requested name; no further change attempted",
                ));
            }
            "removed"
        } else {
            "not_installed"
        };
        Ok(state)
    }
}

fn read<T: Default>(
    getter: impl FnOnce(&mut T) -> ::windows::core::Result<()>,
) -> ::windows::core::Result<T> {
    let mut value = T::default();
    getter(&mut value)?;
    Ok(value)
}

fn missing(code: i32) -> bool {
    // HRESULT_FROM_WIN32(ERROR_FILE_NOT_FOUND). A missing account or an
    // inaccessible task is not proof that its deterministic name is vacant.
    code as u32 == 0x80070002
}

unsafe fn task(
    folder: &ITaskFolder,
    name: &BSTR,
) -> ::windows::core::Result<Option<IRegisteredTask>> {
    // SAFETY: the name is a valid BSTR, and the folder is live on its apartment.
    match unsafe { folder.GetTask(name) } {
        Ok(task) => Ok(Some(task)),
        Err(error) if missing(error.code().0) => Ok(None),
        Err(error) => Err(error),
    }
}

unsafe fn definition(
    service: &ITaskService,
    identity: &Identity,
    action: &TaskAction,
    restart: &Restart,
) -> ::windows::core::Result<ITaskDefinition> {
    // SAFETY: all interfaces and BSTR inputs stay live on this apartment.
    unsafe {
        let definition = service.NewTask(0)?;
        let registration = definition.RegistrationInfo()?;
        registration.SetAuthor(&BSTR::from("Eliot"))?;
        registration.SetDescription(&identity.description)?;
        let principal = definition.Principal()?;
        principal.SetUserId(&identity.sid)?;
        principal.SetLogonType(TASK_LOGON_INTERACTIVE_TOKEN)?;
        principal.SetRunLevel(TASK_RUNLEVEL_LUA)?;

        let trigger = definition.Triggers()?.Create(TASK_TRIGGER_LOGON)?;
        trigger.SetEnabled(VARIANT_TRUE)?;
        trigger.cast::<ILogonTrigger>()?.SetUserId(&identity.sid)?;

        let settings = definition.Settings()?;
        settings.SetEnabled(VARIANT_TRUE)?;
        settings.SetStartWhenAvailable(VARIANT_TRUE)?;
        settings.SetDisallowStartIfOnBatteries(VARIANT_FALSE)?;
        settings.SetStopIfGoingOnBatteries(VARIANT_FALSE)?;
        settings.SetMultipleInstances(TASK_INSTANCES_IGNORE_NEW)?;
        settings.SetRestartCount(restart.count)?;
        settings.SetRestartInterval(&restart.interval)?;
        settings.SetExecutionTimeLimit(&BSTR::from(EXECUTION_TIME_LIMIT))?;

        let target: IExecAction = definition.Actions()?.Create(TASK_ACTION_EXEC)?.cast()?;
        target.SetPath(&action.executable)?;
        target.SetArguments(&action.arguments)?;
        Ok(definition)
    }
}

unsafe fn owned_definition(
    task: &IRegisteredTask,
    identity: &Identity,
) -> ::windows::core::Result<Option<ITaskDefinition>> {
    // SAFETY: all interfaces and getter out parameters stay live on this apartment.
    unsafe {
        if task.Name()? != identity.name {
            return Ok(None);
        }
        let definition = task.Definition()?;
        if !owned_properties(&definition, identity)? {
            return Ok(None);
        }
        Ok(Some(definition))
    }
}

unsafe fn owned_properties(
    definition: &ITaskDefinition,
    identity: &Identity,
) -> ::windows::core::Result<bool> {
    // SAFETY: definition is live on this apartment and getters use valid outputs.
    unsafe {
        let registration = definition.RegistrationInfo()?;
        let principal = definition.Principal()?;
        Ok(
            read(|out| registration.Description(out))? == identity.description
                && read(|out| principal.LogonType(out))? == TASK_LOGON_INTERACTIVE_TOKEN
                && read(|out| principal.RunLevel(out))? == TASK_RUNLEVEL_LUA
                && same_account(&read(|out| principal.UserId(out))?, &identity.sid),
        )
    }
}

unsafe fn expected(
    enabled: ::windows::Win32::Foundation::VARIANT_BOOL,
    definition: &ITaskDefinition,
    identity: &Identity,
    action: &TaskAction,
    restart: &Restart,
) -> ::windows::core::Result<bool> {
    // SAFETY: all interfaces and getter out parameters stay live on this apartment.
    unsafe {
        let actions = definition.Actions()?;
        let triggers = definition.Triggers()?;
        if enabled == VARIANT_FALSE
            || read(|out| actions.Count(out))? != 1
            || read(|out| triggers.Count(out))? != 1
        {
            return Ok(false);
        }
        let exec = actions.get_Item(1)?;
        if read(|out| exec.Type(out))? != TASK_ACTION_EXEC {
            return Ok(false);
        }
        let exec: IExecAction = exec.cast()?;
        if !ordinal_ignore_case(&read(|out| exec.Path(out))?, &action.executable)
            || read(|out| exec.Arguments(out))? != action.arguments
        {
            return Ok(false);
        }
        let trigger = triggers.get_Item(1)?;
        if read(|out| trigger.Type(out))? != TASK_TRIGGER_LOGON
            || read(|out| trigger.Enabled(out))? == VARIANT_FALSE
        {
            return Ok(false);
        }
        let trigger: ILogonTrigger = trigger.cast()?;
        if !same_account(&read(|out| trigger.UserId(out))?, &identity.sid) {
            return Ok(false);
        }

        let settings = definition.Settings()?;
        Ok(read(|out| settings.Enabled(out))? != VARIANT_FALSE
            && read(|out| settings.StartWhenAvailable(out))? != VARIANT_FALSE
            && read(|out| settings.DisallowStartIfOnBatteries(out))? == VARIANT_FALSE
            && read(|out| settings.StopIfGoingOnBatteries(out))? == VARIANT_FALSE
            && read(|out| settings.MultipleInstances(out))? == TASK_INSTANCES_IGNORE_NEW
            && read(|out| settings.RestartCount(out))? == restart.count
            && read(|out| settings.RestartInterval(out))? == restart.interval
            && read(|out| settings.ExecutionTimeLimit(out))? == EXECUTION_TIME_LIMIT)
    }
}

fn ordinal_ignore_case(left: &BSTR, right: &BSTR) -> bool {
    // SAFETY: both BSTR buffers are live and passed as counted UTF-16.
    unsafe { CompareStringOrdinal(left, right, true) == CSTR_EQUAL }
}

fn same_account(account: &BSTR, sid: &BSTR) -> bool {
    if ordinal_ignore_case(account, sid) {
        return true;
    }
    if account.contains(&0) || account.display().to_string().trim().is_empty() {
        return false;
    }
    // SAFETY: PCWSTR inputs explicitly terminated; the aligned SID and UTF-16
    // domain buffers use the byte/code-unit sizes requested by Win32.
    unsafe {
        let account = account.iter().copied().chain([0]).collect::<Vec<_>>();
        let sid = sid.iter().copied().chain([0]).collect::<Vec<_>>();
        let mut sid_bytes = 0;
        let mut domain_units = 0;
        let mut usage = Default::default();
        let _ = LookupAccountNameW(
            PCWSTR::null(),
            PCWSTR(account.as_ptr()),
            None,
            &mut sid_bytes,
            None,
            &mut domain_units,
            &mut usage,
        );
        if sid_bytes == 0 || sid_bytes > 256 || domain_units > 1024 {
            return false;
        }
        let mut account_sid = vec![0_u32; (sid_bytes as usize).div_ceil(size_of::<u32>())];
        let mut domain = vec![0_u16; domain_units as usize];
        let account_sid = PSID(account_sid.as_mut_ptr().cast());
        if LookupAccountNameW(
            PCWSTR::null(),
            PCWSTR(account.as_ptr()),
            Some(account_sid),
            &mut sid_bytes,
            Some(PWSTR(domain.as_mut_ptr())),
            &mut domain_units,
            &mut usage,
        )
        .is_err()
        {
            return false;
        }
        let mut owner = PSID::default();
        if ConvertStringSidToSidW(PCWSTR(sid.as_ptr()), &mut owner).is_err() {
            return false;
        }
        let equal = EqualSid(account_sid, owner).is_ok();
        let _ = LocalFree(Some(HLOCAL(owner.0)));
        equal
    }
}
