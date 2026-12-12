#![windows_subsystem = "windows"]

use serde_json::json;
use std::{
    env,
    fs::OpenOptions,
    io::Write,
    path::PathBuf,
    ptr::null_mut,
    time::{Duration, Instant},
};
use windows_sys::Win32::{
    Foundation::FILETIME,
    System::Threading::{GetCurrentProcess, GetProcessTimes},
    UI::WindowsAndMessaging::{
        CreateWindowExW, DestroyWindow, DispatchMessageW, MSG, PM_REMOVE, PeekMessageW,
        SW_SHOWNOACTIVATE, ShowWindow, TranslateMessage, WM_CLOSE, WS_OVERLAPPEDWINDOW,
    },
};

fn record(path: PathBuf, value: &serde_json::Value) -> Result<(), Box<dyn std::error::Error>> {
    let mut file = OpenOptions::new().create_new(true).write(true).open(path)?;
    serde_json::to_writer(&mut file, value)?;
    file.flush()?;
    Ok(())
}

#[allow(
    unsafe_code,
    reason = "Test fixture opens and observes only its own local Win32 window and process."
)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    for (key, expected) in [
        ("GITHUB_ACTIONS", "true"),
        ("RUNNER_ENVIRONMENT", "github-hosted"),
        ("RUNNER_OS", "Windows"),
    ] {
        if env::var(key).as_deref() != Ok(expected) {
            return Err("not an ephemeral Windows actions runner".into());
        }
    }
    let root = PathBuf::from(env::var_os("SWARM_CLOSE_ROOT").ok_or("fixture root missing")?)
        .canonicalize()?;
    let temp =
        PathBuf::from(env::var_os("RUNNER_TEMP").ok_or("runner temp missing")?).canonicalize()?;
    let token = env::var("SWARM_CLOSE_TOKEN")?;
    if token.len() != 32
        || !token.bytes().all(|b| b.is_ascii_hexdigit())
        || root.parent() != Some(temp.as_path())
        || root.file_name().and_then(|s| s.to_str()) != Some(&format!("swarm-close-{token}"))
    {
        return Err("invalid test fixture root".into());
    }
    let title: Vec<u16> = format!("Swarm owned close fixture {token}")
        .encode_utf16()
        .chain(Some(0))
        .collect();
    let class: Vec<u16> = "STATIC".encode_utf16().chain(Some(0)).collect();
    let (mut birth, mut exit, mut kernel, mut user) = (
        FILETIME::default(),
        FILETIME::default(),
        FILETIME::default(),
        FILETIME::default(),
    );
    // SAFETY: buffers stay writable until synchronous Win32 calls return.
    unsafe {
        if GetProcessTimes(
            GetCurrentProcess(),
            &mut birth,
            &mut exit,
            &mut kernel,
            &mut user,
        ) == 0
        {
            return Err(std::io::Error::last_os_error().into());
        }
        let window = CreateWindowExW(
            0,
            class.as_ptr(),
            title.as_ptr(),
            WS_OVERLAPPEDWINDOW,
            10,
            10,
            190,
            100,
            null_mut(),
            null_mut(),
            null_mut(),
            null_mut(),
        );
        if window.is_null() {
            return Err(std::io::Error::last_os_error().into());
        }
        ShowWindow(window, SW_SHOWNOACTIVATE);
        let birth = (u64::from(birth.dwHighDateTime) << 32) | u64::from(birth.dwLowDateTime);
        record(
            root.join("ready.json"),
            &json!({"token":token,"pid":std::process::id(),"birth":birth}),
        )?;
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut message = MSG::default();
        while Instant::now() < deadline {
            while PeekMessageW(&mut message, window, 0, 0, PM_REMOVE) != 0 {
                if message.message == WM_CLOSE && message.hwnd == window {
                    record(
                        root.join("closed.json"),
                        &json!({"token":token,"pid":std::process::id(),"birth":birth}),
                    )?;
                    DestroyWindow(window);
                    return Ok(());
                }
                TranslateMessage(&message);
                DispatchMessageW(&message);
                if Instant::now() >= deadline {
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(15));
        }
        DestroyWindow(window);
    }
    Ok(())
}
