//! A named Job survives the launcher only after its caller publishes the root identity.
use super::*;
use std::{fs::File, io, time::Duration};
use windows_sys::Win32::System::{
    JobObjects::{
        CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JobObjectBasicAccountingInformation,
        OpenJobObjectW, QueryInformationJobObject, TerminateJobObject,
    },
    Threading::{
        EXTENDED_STARTUPINFO_PRESENT, ResumeThread, STARTF_USESTDHANDLES, STARTUPINFOEXW,
        STARTUPINFOW,
    },
};

fn name(id: ulid::Ulid) -> Vec<u16> {
    format!(r"Global\Eliot.Background.{id}")
        .encode_utf16()
        .chain([0])
        .collect()
}

pub fn launch(
    id: ulid::Ulid,
    executable: &Path,
    args: &[&OsStr],
    cwd: &Path,
    log: File,
    publish: impl FnOnce(u32, u64) -> io::Result<()>,
) -> Result<()> {
    let fail = |action| io_error(action, io::Error::last_os_error());
    let application = wide_path(executable);
    let directory = wide_path(cwd);
    let argv = std::iter::once(executable.as_os_str())
        .chain(args.iter().copied())
        .collect::<Vec<_>>();
    let line = windows_command_line(&argv)?;
    // SAFETY: the name is terminated and the returned Job handle is uniquely owned.
    let job = unsafe { CreateJobObjectW(null(), name(id).as_ptr()) };
    if job.is_null() {
        return Err(fail("create background Job"));
    }
    let exists = unsafe { GetLastError() } == ERROR_ALREADY_EXISTS;
    let guard = unsafe { OwnedHandle::from_raw_handle(job) };
    if exists {
        return Err(Error::new(ErrorCode::Busy, "launch Job already exists"));
    }
    prepared_console::set_guard(&guard, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE)?;
    let mut attrs =
        ProcessAttributes::new(std::slice::from_ref(&job), ProcessHandleList::ConsoleJob)?;
    let output = duplicate_inheritable(log.as_raw_handle())?;
    let startup = STARTUPINFOEXW {
        StartupInfo: STARTUPINFOW {
            cb: size_of::<STARTUPINFOEXW>() as u32,
            dwFlags: STARTF_USESTDHANDLES,
            hStdOutput: output.as_raw_handle(),
            hStdError: output.as_raw_handle(),
            ..Default::default()
        },
        lpAttributeList: attrs.list(),
    };
    let process = with_job_breakaway(|flags| {
        let mut info = PROCESS_INFORMATION::default();
        // SAFETY: arguments, working directory, Job list and stdio remain live through creation.
        if unsafe {
            CreateProcessW(
                application.as_ptr(),
                line.clone().as_mut_ptr(),
                null(),
                null(),
                1,
                CREATE_NO_WINDOW
                    | CREATE_SUSPENDED
                    | CREATE_NEW_PROCESS_GROUP
                    | EXTENDED_STARTUPINFO_PRESENT
                    | flags,
                null(),
                directory.as_ptr(),
                &startup.StartupInfo,
                &mut info,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(info)
    })
    .map_err(|e| io_error("prepare background process", e))?;
    // SAFETY: both handles are ours. Until commit, exit or any error kills the entire Job.
    let child = unsafe { OwnedHandle::from_raw_handle(process.hProcess) };
    let thread = unsafe { OwnedHandle::from_raw_handle(process.hThread) };
    let (creation, ..) =
        process_times(child.as_raw_handle()).map_err(|e| io_error("read background birth", e))?;
    publish(process.dwProcessId, filetime_ticks(creation))
        .map_err(|e| io_error("publish background identity", e))?;
    if unsafe { ResumeThread(thread.as_raw_handle()) } == u32::MAX {
        return Err(fail("resume background process"));
    }
    // The name disappears with the last handle. Transfer a non-inheritable,
    // query-only reference to the root after resume. Its exit also retires
    // any remaining descendants through KILL_ON_JOB_CLOSE.
    let mut remote = null_mut();
    // SAFETY: the target owns the duplicate until exit. Never close it locally.
    if unsafe {
        windows_sys::Win32::Foundation::DuplicateHandle(
            GetCurrentProcess(),
            job,
            child.as_raw_handle(),
            &mut remote,
            0x0004,
            0,
            0,
        )
    } == 0
    {
        return Err(fail("retain background Job in root"));
    }
    Ok(())
}

pub fn stop(id: ulid::Ulid, pid: u32, birth: u64) -> Result<()> {
    let root = verified_process(pid, birth, 0)?;
    let fail = |action| io_error(action, io::Error::last_os_error());
    // SAFETY: request JOB_OBJECT_QUERY | JOB_OBJECT_TERMINATE on the recorded launch only.
    let job = unsafe { OpenJobObjectW(0x0004 | 0x0008, 0, name(id).as_ptr()) };
    if job.is_null() {
        return Err(fail("open background Job"));
    }
    let _owned = unsafe { OwnedHandle::from_raw_handle(job) };
    let mut member = 0;
    // SAFETY: both handles pin the objects checked here until termination completes.
    if unsafe { IsProcessInJob(root.raw(), job, &mut member) } == 0 || member == 0 {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "recorded root is outside its launch Job",
        ));
    }
    if unsafe { TerminateJobObject(job, 1) } == 0 {
        return Err(fail("terminate background Job"));
    }
    for _ in 0..100 {
        let mut info = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: info is a writable Job accounting buffer of the specified size.
        if unsafe {
            QueryInformationJobObject(
                job,
                JobObjectBasicAccountingInformation,
                (&mut info as *mut JOBOBJECT_BASIC_ACCOUNTING_INFORMATION).cast(),
                size_of_val(&info) as u32,
                null_mut(),
            )
        } == 0
        {
            return Err(fail("query background Job"));
        }
        if info.ActiveProcesses == 0 && observed_process_state(&root)? == ProcessState::Exited {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err(Error::new(
        ErrorCode::Timeout,
        "background Job exit unconfirmed",
    ))
}
