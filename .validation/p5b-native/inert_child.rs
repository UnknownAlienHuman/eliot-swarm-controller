#![windows_subsystem = "windows"]

use serde_json::json;
use std::{env, fs::OpenOptions, io::Write, path::PathBuf, time::Duration};
use windows_sys::Win32::{
    Foundation::FILETIME,
    System::Threading::{
        GetCurrentProcess, GetProcessTimes, GetStartupInfoW, STARTF_USESHOWWINDOW, STARTUPINFOW,
    },
};

#[allow(unsafe_code, reason = "The disposable child reads its own startup and birth information via Win32.")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    for (key, expected) in [
        ("GITHUB_ACTIONS", "true"),
        ("RUNNER_ENVIRONMENT", "github-hosted"),
        ("RUNNER_OS", "Windows"),
    ] {
        if env::var(key).as_deref() != Ok(expected) {
            return Err("only the ephemeral hosted Windows test environment is allowed".into());
        }
    }
    let temp = PathBuf::from(env::var_os("RUNNER_TEMP").ok_or("no runner temp directory")?)
        .canonicalize()?;
    let root =
        PathBuf::from(env::var_os("SWARM_PARITY_ROOT").ok_or("no fixture root")?).canonicalize()?;
    let nonce = env::var("SWARM_PARITY_NONCE")?;
    if nonce.len() != 32
        || !nonce.bytes().all(|c| c.is_ascii_hexdigit())
        || root.parent() != Some(temp.as_path())
        || !root
            .file_name()
            .and_then(|x| x.to_str())
            .is_some_and(|x| x.starts_with("swarm-p5b-parity-"))
    {
        return Err("invalid fixture identity".into());
    }

    let mut startup = STARTUPINFOW {
        cb: size_of::<STARTUPINFOW>() as u32,
        ..Default::default()
    };
    let mut creation = FILETIME::default();
    let mut exit = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: both APIs write only into the indicated initialized output
    // structures, for this process only. No external handle is opened.
    unsafe {
        GetStartupInfoW(&mut startup);
        if GetProcessTimes(
            GetCurrentProcess(),
            &mut creation,
            &mut exit,
            &mut kernel,
            &mut user,
        ) == 0
        {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    let filetime = (u64::from(creation.dwHighDateTime) << 32) | u64::from(creation.dwLowDateTime);
    let receipt = json!({
        "nonce": nonce,
        "pid": std::process::id(),
        "birth_filetime": filetime,
        "argv": env::args().skip(1).collect::<Vec<_>>(),
        "cwd": env::current_dir()?,
        "kept": env::var("SWARM_PARITY_KEEP").ok(),
        "filtered": env::var("eLiOt_PARITY_POISON").ok(),
        "home": env::var("ELIOT_HOME").ok(),
        "use_show_window": startup.dwFlags & STARTF_USESHOWWINDOW != 0,
        "show_window": startup.wShowWindow
    });
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join(format!("{nonce}.json")))?;
    serde_json::to_writer(&mut file, &receipt)?;
    file.flush()?;
    drop(file);
    // Parent has time to verify its own Job boundary; this inert child
    // always exits on its own if the parent or COM reply disappears.
    std::thread::sleep(Duration::from_secs(15));
    Ok(())
}
