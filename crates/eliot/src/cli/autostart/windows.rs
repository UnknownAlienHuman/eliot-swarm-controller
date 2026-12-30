//! Current-user logon registration. The supervisor owns all daemon restarts.
#![allow(unsafe_code, reason = "Win32 registry and invariant case mapping APIs")]

use super::super::support::{Failure, print_value};
use super::{canonical_data_dir, canonical_path, io_failure};
use eliot_client::platform::windows::{current_user_sid_string, windows_command_line};
use eliot_client::startup::pause_before_probe;
use eliot_core::api::LogonChange;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::ptr::{null, null_mut};
use tokio::time::Instant;
use windows_sys::Win32::{
    Foundation::{ERROR_FILE_NOT_FOUND, ERROR_SUCCESS},
    Globalization::{LCMAP_UPPERCASE, LCMapStringEx},
    System::Registry::{
        HKEY_CURRENT_USER, REG_SZ, RRF_NOEXPAND, RRF_RT_REG_SZ, RegDeleteKeyValueW, RegGetValueW,
        RegSetKeyValueW,
    },
};

const RUN: &str = r"Software\Microsoft\Windows\CurrentVersion\Run";
// Windows limits Run and RunOnce command lines to 260 characters.
const RUN_CHARS: usize = 260;
// Short Run value names stay well under the task budget of 40 characters.
// The 83-character name used before 28.12.2026 was skipped by Explorer at
// the first real logon; see docs/swarm/implementation/daemon.md.
const VALUE_PREFIX: &str = "Eliot Swarm ";
const SHORT_HASH_CHARS: usize = 16;

// Single source for the current Run value name. Every read and write of
// the live entry goes through this function.
fn value_name(hash: &str) -> String {
    format!("{VALUE_PREFIX}{}", &hash[..SHORT_HASH_CHARS])
}

// Also recognize the legacy name until it is migrated.
fn retired_value_name(hash: &str) -> String {
    format!("Eliot Swarm Daemon {hash}")
}

pub(crate) async fn install(root: &Path, json: bool, dry_run: bool) -> Result<u8, Failure> {
    let executable = std::env::current_exe().map_err(|e| io_failure("locate Swarm", e))?;
    register(root, Some(json), dry_run, Some(&executable)).await
}

pub(crate) async fn uninstall(root: &Path, json: bool, dry_run: bool) -> Result<u8, Failure> {
    register(root, Some(json), dry_run, None).await
}

pub(crate) async fn startup(root: &Path, set: Option<LogonChange>) -> eliot_core::Result<bool> {
    let failed = |e: Failure| eliot_core::Error::new(eliot_core::ErrorCode::Unavailable, e.message);
    if set.is_some() {
        let local = eliot_client::platform::windows::account_local_app_data()?;
        eliot_client::data_dir::refuse_unverified_write(&local)?;
    }
    match set {
        Some(LogonChange::On(executable)) => {
            let _transition = super::lock_transition(root)?;
            register(root, Some(false), false, Some(&executable))
                .await
                .map_err(failed)?
        }
        Some(LogonChange::Off) => super::uninstall(root, false, false).await.map_err(failed)?,
        None => 0,
    };
    Ok(register(root, None, true, None).await.map_err(failed)? != 0)
}

fn launcher_path(path: &Path) -> bool {
    path.file_name()
        .is_some_and(|name| name.eq_ignore_ascii_case("swarm.exe"))
        && validate_path(path, "Swarm executable").is_ok()
}

async fn register(
    root: &Path,
    json_output: Option<bool>,
    dry_run: bool,
    executable: Option<&Path>,
) -> Result<u8, Failure> {
    let executable = if let Some(path) = executable {
        if !launcher_path(path) {
            return Err(Failure::new(
                2,
                "Windows startup requires an absolute path to swarm.exe",
            ));
        }
        let binary = canonical_path(path, "Swarm executable")?;
        if !launcher_path(&binary) || !binary.is_file() {
            return Err(Failure::new(
                2,
                "Windows startup requires an installed swarm.exe file",
            ));
        }
        Some(binary)
    } else {
        None
    };
    let install = executable.is_some();
    let root = canonical_data_dir(root, install && !dry_run, true, Failure::for_read)?;
    let sid = current_user_sid_string().map_err(Failure::for_read)?;
    let hash = registration_hash(&root, &sid)?;
    let name = value_name(&hash);
    let retired = retired_value_name(&hash);
    let system = PathBuf::from(
        std::env::var_os("SystemRoot")
            .ok_or_else(|| Failure::new(1, "Windows system directory is unavailable"))?,
    )
    .join("System32");
    let key = wide(RUN);
    let value = wide(&name);
    let previous = read_value(&key, &value)?;
    let argv = [
        "--data-dir".as_ref(),
        root.as_os_str(),
        "daemon".as_ref(),
        "run-scheduled-daemon".as_ref(),
    ];
    let retired_previous = read_value(&key, &wide(&retired))?;
    let args = windows_command_line(&argv).map_err(Failure::for_read)?;
    let args = String::from_utf16(&args[..args.len() - 1]).expect("validated Unicode paths");
    let host = canonical_path(&system.join("conhost.exe"), "Windows console host")?;
    let host = eliot_core::display_path(host.to_str().expect("validated path"));
    let mut enabled = false;
    for entry in [&previous, &retired_previous].into_iter().flatten() {
        let image = entry
            .strip_prefix(&format!(r#""{host}" --headless ""#))
            .and_then(|s| s.strip_suffix(&format!(r#"" {args}"#)))
            .map(Path::new)
            .filter(|p| launcher_path(p))
            .ok_or_else(|| {
                Failure::new(
                    4,
                    "Unknown startup entry or different data directory. Nothing changed.",
                )
            })?;
        match std::fs::metadata(image) {
            Ok(meta) if meta.is_file() => enabled = true,
            Ok(_) => return Err(Failure::new(4, "Windows startup entry is not a file")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_failure("inspect Windows startup executable", e)),
        }
    }
    let Some(json_output) = json_output else {
        return Ok(u8::from(enabled));
    };
    let command = if let Some(binary) = &executable {
        let line = format!(r#""{host}" --headless "{}" {args}"#, binary.display());
        if line.encode_utf16().count() > RUN_CHARS {
            return Err(Failure::new(
                2,
                "logon command exceeds the Windows Run limit of 260 characters",
            ));
        }
        Some(line)
    } else {
        None
    };

    let mut retired_removed = false;
    let mut selection_changed = false;
    let state = if dry_run {
        "dry_run"
    } else {
        // Legacy scheduled tasks carry the retired long name.
        let legacy_task = remove_legacy(&system, &retired, &hash, &sid, install).await?;
        if read_value(&key, &value)? != previous
            || read_value(&key, &wide(&retired))? != retired_previous
        {
            return Err(Failure::new(4, "Windows startup changed. Check again."));
        }
        if previous != command {
            write_value(&key, &value, command.as_deref())?;
            if read_value(&key, &value)? != command {
                return Err(Failure::new(4, "cannot confirm the Windows Run value"));
            }
        }
        // The retired Run value of this data directory goes only after the
        // new one reads back (already established above: either `previous`
        // matched, or the write just read back). Exact-name strangers
        // (another data directory) are never touched.
        if retired_previous.is_some() {
            write_value(&key, &wide(&retired), None)?;
            if read_value(&key, &wide(&retired))?.is_some() {
                return Err(Failure::new(4, "cannot confirm the Windows Run value"));
            }
            retired_removed = true;
        }
        if let Some(executable) = &executable {
            selection_changed = super::select_installed_image(&root)?;
            let data = eliot_daemon::DataDir::open_existing(&root).map_err(Failure::for_read)?;
            // schtasks /End can return before the old supervisor releases its lock.
            let deadline = Instant::now()
                + eliot_client::startup::startup_rpc_timeout(&root).map_err(Failure::for_read)?;
            let start = loop {
                let free = data
                    .try_supervisor_lock()
                    .map_err(Failure::for_read)?
                    .is_some();
                if free || !legacy_task {
                    break free;
                }
                if Instant::now() >= deadline {
                    return Err(Failure::new(
                        5,
                        "supervisor lock still held after legacy task removal; retry install",
                    ));
                }
                pause_before_probe(deadline).await;
            };
            if start {
                // WMI creates the process outside the installer's Job, even
                // when the Job does not permit a direct child to break away.
                eliot_daemon::operator::start_detached_in_directory(
                    executable,
                    executable.parent().expect("absolute launcher path"),
                    &argv,
                    true,
                    None,
                )
                .await
                .and_then(|process| process.require_outside_job())
                .map_err(Failure::for_mutation)?;
            }
            match previous {
                None => "installed",
                _ if previous == command && !retired_removed => "already_installed",
                _ => "updated",
            }
        } else if previous.is_some() || retired_removed || legacy_task {
            "removed"
        } else {
            "not_installed"
        }
    };
    let operation = if install { "install" } else { "uninstall" };
    // Probe after the supervisor is (re)started so the note names the
    // release that will actually run.
    let release_note =
        (install && !dry_run).then(|| super::selection_effect_note(&root, selection_changed));
    // An uninstall preview names the entry that is actually registered, so
    // a machine holding only the retired value shows that exact name and
    // command instead of an absent short one.
    let (shown_name, shown_line) = if !install && previous.is_none() && retired_previous.is_some() {
        (&retired, retired_previous.as_ref())
    } else {
        (&name, command.as_ref().or(previous.as_ref()))
    };
    if json_output {
        let mut response = json!({
            "state": state, "operation": operation, "scope": "current_user", "trigger": "logon",
            "key": format!(r"HKCU\{RUN}"), "name": shown_name, "value": shown_line, "os_mutations": !dry_run,
            "retired_removed": retired_removed,
        });
        if retired_previous.is_some() {
            response["retired_name"] = json!(&retired);
            response["retired_value"] = json!(&retired_previous);
        }
        response["selection_changed"] = json!(selection_changed);
        if let Some(note) = &release_note {
            response["release_note"] = json!(note);
        }
        print_value(&response, true);
    } else {
        outln!(r"{state}: {operation} HKCU\{RUN}\{shown_name}");
        if let Some(line) = shown_line {
            outln!("{line}");
        }
        if let Some(note) = &release_note {
            outln!("{note}");
        }
        if retired_previous.is_some() && shown_name != &retired {
            if dry_run {
                outln!(r"would remove retired HKCU\{RUN}\{retired}");
            } else {
                outln!(r"removed retired HKCU\{RUN}\{retired}");
            }
            if let Some(retired_line) = retired_previous.as_ref() {
                outln!("{retired_line}");
            }
        }
    }
    Ok(0)
}

pub(super) fn validate_path(path: &Path, label: &str) -> Result<PathBuf, Failure> {
    if !path.is_absolute()
        || !path
            .to_str()
            .is_some_and(|s| !s.contains(['%', '"']) && !s.contains(char::is_control))
    {
        return Err(Failure::new(
            2,
            format!("invalid {label} for Windows logon"),
        ));
    }
    Ok(path.to_path_buf())
}

pub(in crate::cli) fn wide(text: &str) -> Vec<u16> {
    text.encode_utf16().chain([0]).collect()
}

fn registry_error(status: u32) -> Failure {
    io_failure(
        "access Windows Run value",
        std::io::Error::from_raw_os_error(status as i32),
    )
}

pub(in crate::cli) fn read_value(key: &[u16], name: &[u16]) -> Result<Option<String>, Failure> {
    let mut data = [0u16; RUN_CHARS + 1];
    let mut bytes = size_of_val(&data) as u32;
    // SAFETY: terminated names, writable buffer with its size in bytes.
    let status = unsafe {
        RegGetValueW(
            HKEY_CURRENT_USER,
            key.as_ptr(),
            name.as_ptr(),
            RRF_RT_REG_SZ | RRF_NOEXPAND,
            null_mut(),
            data.as_mut_ptr().cast(),
            &mut bytes,
        )
    };
    match status {
        ERROR_FILE_NOT_FOUND => Ok(None),
        ERROR_SUCCESS => String::from_utf16(&data[..(bytes as usize / 2).saturating_sub(1)])
            .map(Some)
            .map_err(|_| Failure::new(1, "invalid Windows Run value")),
        _ => Err(registry_error(status)),
    }
}

pub(in crate::cli) fn write_value(
    key: &[u16],
    name: &[u16],
    command: Option<&str>,
) -> Result<(), Failure> {
    // SAFETY: all UTF-16 buffers are terminated and live through the call.
    let status = unsafe {
        if let Some(command) = command {
            let data = wide(command);
            RegSetKeyValueW(
                HKEY_CURRENT_USER,
                key.as_ptr(),
                name.as_ptr(),
                REG_SZ,
                data.as_ptr().cast(),
                size_of_val(data.as_slice()) as u32,
            )
        } else {
            RegDeleteKeyValueW(HKEY_CURRENT_USER, key.as_ptr(), name.as_ptr())
        }
    };
    if status != ERROR_SUCCESS {
        return Err(registry_error(status));
    }
    Ok(())
}

// Preserve the exact SID + invariant-uppercase canonical path of older releases.
pub(in crate::cli) fn registration_hash(root: &Path, sid: &str) -> Result<String, Failure> {
    let path = root
        .to_str()
        .expect("validated path")
        .trim_end_matches(['\\', '/']);
    let source: Vec<_> = format!("{sid}\n{path}").encode_utf16().collect();
    let mut mapped = vec![0; source.len()];
    // SAFETY: the invariant locale is the empty string, and the buffers are disjoint.
    let size = unsafe {
        LCMapStringEx(
            windows_sys::w!(""),
            LCMAP_UPPERCASE,
            source.as_ptr(),
            source.len() as i32,
            mapped.as_mut_ptr(),
            mapped.len() as i32,
            null(),
            null(),
            0,
        )
    };
    if size as usize != mapped.len() {
        return Err(Failure::new(1, "cannot map Windows autostart identity"));
    }
    let key =
        String::from_utf16(&mapped).map_err(|_| Failure::new(1, "invalid autostart identity"))?;
    Ok(eliot_core::api::sha256_hex(key.as_bytes()).to_ascii_uppercase())
}

async fn remove_legacy(
    system: &Path,
    name: &str,
    hash: &str,
    sid: &str,
    install: bool,
) -> Result<bool, Failure> {
    let tool = system.join("schtasks.exe");
    let run = async |args: &[&str]| {
        let args: Vec<_> = args.iter().copied().map(std::ffi::OsString::from).collect();
        let output = eliot_client::process::bounded_output(
            &tool,
            &args,
            None,
            eliot_client::MAX_RPC_FRAME_BYTES,
            crate::cli::local_settings::load_cli_settings_default_dir()?.external_tool_timeout(),
        )
        .await
        .map_err(Failure::for_mutation)?;
        if !output.status.success() {
            return Err(Failure::new(
                1,
                format!(
                    "legacy task {} failed: {}",
                    args[0].to_string_lossy(),
                    String::from_utf8_lossy(&output.stderr).trim()
                ),
            ));
        }
        Ok(String::from_utf8_lossy(&output.stdout).replace('\0', ""))
    };
    // A failed single-task query cannot distinguish absence from access denied.
    let entry = format!(r#""\{name}""#);
    let present = async || {
        Ok::<_, Failure>(
            run(&["/Query", "/FO", "CSV", "/NH"])
                .await?
                .lines()
                .any(|row| row.starts_with(&entry)),
        )
    };
    if !present().await? {
        return Ok(false);
    }
    let xml = run(&["/Query", "/TN", name, "/XML"]).await?;
    // A logon trigger can also have a UserId. Verify only the principal.
    // The scheduler omits RunLevel for the default (least privilege).
    let principal = xml
        .split_once("<Principals>")
        .and_then(|(_, rest)| rest.split_once("</Principals>"))
        .map_or("", |(value, _)| value);
    if !xml.contains(&format!(
        "<Description>Eliot per-user daemon autostart v1:{hash}</Description>"
    )) || !principal.contains(&format!("<UserId>{sid}</UserId>"))
        || !principal.contains("<LogonType>InteractiveToken</LogonType>")
        || (principal.contains("<RunLevel>")
            && !principal.contains("<RunLevel>LeastPrivilege</RunLevel>"))
    {
        return Err(Failure::new(
            1,
            "the legacy task identity or principal differs",
        ));
    }
    if install {
        // Deleting a running registration alone leaves its supervisor holding the lock.
        run(&["/End", "/TN", name]).await?;
    }
    run(&["/Delete", "/TN", name, "/F"]).await?;
    if present().await? {
        return Err(Failure::new(4, "cannot confirm legacy task removal"));
    }
    Ok(true)
}
