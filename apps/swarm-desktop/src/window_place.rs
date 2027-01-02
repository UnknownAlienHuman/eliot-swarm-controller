//! The window opens where the owner left it (`[desktop] window`).
//!
//! The saved place and size become the outer bounds Reactor restores
//! before the window is first shown ([`initial_bounds`], Reactor's
//! `WindowVisuals::initial_placement`): the saved client size plus the
//! frame, kept inside the work area of the nearest attached monitor; the
//! window is never moved after its first frame. Without a saved place
//! Windows chooses it. Reactor sizes the window through its own
//! `AppWindow`, so the minimum client size it converts to pixels from that
//! window's frame holds after a restored start as after a first one.
//!
//! A CBT hook scoped to the UI thread (Microsoft Learn: `SetWindowsHookExW`
//! with `WH_CBT` and that thread's id, `CBTProc`) sees the WinUI window as
//! it is created and first activated:
//! - `HCBT_CREATEWND`: the window is noted, unchanged.
//! - `HCBT_ACTIVATE`, the first one (inside WinUI's first show, before
//!   XAML draws): a window closed maximized is maximized, and a start asked
//!   to be minimized is cloaked. Neither the start's show command nor
//!   `WS_MAXIMIZE` at creation survives WinUI's first show (observed live:
//!   `start /min` opened a restored window over the owner's work); a
//!   minimized window restores maximized, which Reactor's own maximized
//!   placement would not keep.
//!
//! The cloaked window is minimized and shown to the taskbar after its first
//! frame ([`prepare`]): WinUI fails in its first frame (0x80040111 out of
//! `CXcpDispatcher::Tick`) when the window is minimized before it.
//!
//! The close request captures the normal bounds and maximized state while
//! the window is still live, before releasing the daemon.
//!
//! The start's show command (`STARTUPINFO`) also says whether the desktop
//! may take the foreground: a start minimized, hidden or without activation
//! (`start /min`, a Minimized shortcut, `swarm daemon update`) moves
//! keyboard focus only once the window is the foreground window, because
//! focusing a control activates a window that is not active
//! ([`may_take_focus`]). Focus held back meanwhile is applied once the
//! window is the foreground window ([`held_focus_ready`], watched by the
//! foreground watch while focus is held). No event says so reliably: a
//! window that WinUI already made its thread's active window becomes the
//! foreground window with no `HCBT_ACTIVATE`, no XAML focus change and no
//! `EVENT_SYSTEM_FOREGROUND` reaching this thread (observed live).
#![allow(
    unsafe_code,
    reason = "Window placement requires Windows geometry and monitor APIs."
)]

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicIsize, Ordering};

use windows_sys::Win32::Foundation::{HWND, LPARAM, LRESULT, POINT, RECT, WPARAM};
use windows_sys::Win32::Graphics::Dwm::{DWMWA_CLOAK, DwmSetWindowAttribute};
use windows_sys::Win32::Graphics::Gdi::{
    GetMonitorInfoW, MONITOR_DEFAULTTONEAREST, MONITOR_DEFAULTTOPRIMARY, MONITORINFO,
    MonitorFromPoint, MonitorFromRect, MonitorFromWindow,
};
use windows_sys::Win32::System::Threading::{
    GetCurrentThreadId, GetStartupInfoW, STARTF_USESHOWWINDOW, STARTUPINFOW,
};
use windows_sys::Win32::UI::HiDpi::{
    AdjustWindowRectExForDpi, GetDpiForMonitor, MDT_EFFECTIVE_DPI,
};
use windows_sys::Win32::UI::Shell::{DefSubclassProc, RemoveWindowSubclass, SetWindowSubclass};
use windows_sys::Win32::UI::WindowsAndMessaging::{
    CBT_CREATEWNDW, CallNextHookEx, GWL_EXSTYLE, GWL_STYLE, GetClassNameW, GetForegroundWindow,
    GetWindowLongW, GetWindowPlacement, HCBT_ACTIVATE, HCBT_CREATEWND, HHOOK, IsIconic,
    IsWindowVisible, KillTimer, PostMessageW, SW_HIDE, SW_MINIMIZE, SW_SHOWMAXIMIZED,
    SW_SHOWMINIMIZED, SW_SHOWMINNOACTIVE, SW_SHOWNA, SW_SHOWNOACTIVATE, SetTimer,
    SetWindowPlacement, SetWindowsHookExW, ShowWindow, UnhookWindowsHookEx, WH_CBT,
    WINDOWPLACEMENT, WM_CLOSE, WPF_RESTORETOMAXIMIZED, WS_CHILD, WS_EX_WINDOWEDGE,
    WS_OVERLAPPEDWINDOW,
};

/// The frame styles of WinUI's desktop window (`WS_OVERLAPPEDWINDOW` with
/// `WS_EX_WINDOWEDGE`, read from the live window), for its outer size
/// before it exists. Reactor neither sets nor exposes them: it creates the
/// stock `Microsoft.UI.Xaml.Window` (windows-rs 5a875c0,
/// `crates/libs/reactor/src/native/winui/window/mod.rs:521`), which owns
/// its HWND's styles.
const WINUI_FRAME: (u32, u32) = (WS_OVERLAPPEDWINDOW, WS_EX_WINDOWEDGE);

/// The outer bounds the window opens at, always inside a monitor's work
/// area (§6.2): the saved top-left and client size placed by [`place`];
/// without a saved top-left, the saved client size (else `default`, the
/// first window's) centred in the primary monitor's work area and never
/// larger than it. The maximized state is applied by the hook's first
/// activation.
pub fn initial_bounds(
    saved: Option<crate::settings::WindowPlacement>,
    default: (u32, u32),
) -> Option<windows_reactor::WindowPlacement> {
    let size = saved.map_or(default, |saved| (saved.width, saved.height));
    let (x, y, width, height) = match saved.and_then(|saved| saved.position()) {
        Some(position) => place(position, size, WINUI_FRAME),
        None => {
            // SAFETY: a point; PRIMARY always returns a monitor.
            let monitor =
                unsafe { MonitorFromPoint(POINT { x: 0, y: 0 }, MONITOR_DEFAULTTOPRIMARY) };
            let work = monitor_info(monitor)?.rcWork;
            let (_, _, width, height) = place((work.left, work.top), size, WINUI_FRAME);
            let spare = |from: i32, to: i32, length: i32| from + (to - from - length).max(0) / 2;
            (
                spare(work.left, work.right, width),
                spare(work.top, work.bottom, height),
                width,
                height,
            )
        }
    };
    Some(windows_reactor::WindowPlacement {
        x,
        y,
        width,
        height,
        maximized: false,
    })
}

thread_local! {
    static WINDOW: Cell<HWND> = const { Cell::new(std::ptr::null_mut()) };
    /// The window opens maximized at its first activation.
    static MAXIMIZE: Cell<bool> = const { Cell::new(false) };
    /// The start asked for a minimized window (see [`start_show`]).
    static MINIMIZE: Cell<bool> = const { Cell::new(false) };
    /// The start asked for an activated window (see [`start_show`]).
    static ACTIVATE: Cell<bool> = const { Cell::new(true) };
}

/// The window's handle for other threads (0: none yet).
static WINDOW_ID: AtomicIsize = AtomicIsize::new(0);
/// Keyboard focus is held until the window is the foreground window.
static FOCUS_HELD: AtomicBool = AtomicBool::new(false);

/// The thread's CBT hook, kept for the UI loop.
pub struct Hook(HHOOK);

/// Install the hook on the UI thread before the window exists, with the
/// saved placement's maximized state.
pub fn install(saved: Option<crate::settings::WindowPlacement>) -> Result<Hook, String> {
    MAXIMIZE.set(saved.is_some_and(|saved| saved.maximized));
    let show = start_show();
    ACTIVATE.set(show.is_none_or(|show| {
        !matches!(
            show,
            SW_HIDE
                | SW_SHOWMINIMIZED
                | SW_SHOWNOACTIVATE
                | SW_MINIMIZE
                | SW_SHOWMINNOACTIVE
                | SW_SHOWNA
        )
    }));
    MINIMIZE.set(
        show.is_some_and(|show| {
            matches!(show, SW_SHOWMINIMIZED | SW_MINIMIZE | SW_SHOWMINNOACTIVE)
        }),
    );
    // SAFETY: `cbt` has the HOOKPROC signature; a null module with the
    // current thread's id installs a thread-local hook.
    let hook = unsafe {
        SetWindowsHookExW(
            WH_CBT,
            Some(cbt),
            std::ptr::null_mut(),
            GetCurrentThreadId(),
        )
    };
    if hook.is_null() {
        return Err("cannot watch the window's placement".to_owned());
    }
    Ok(Hook(hook))
}

impl Drop for Hook {
    fn drop(&mut self) {
        // SAFETY: the handle came from SetWindowsHookExW on this thread.
        unsafe { UnhookWindowsHookEx(self.0) };
    }
}

/// `CBTProc`: note the WinUI window as it is created; at its first
/// activation cloak it when the start asked for a minimized one, and
/// maximize it when it closed maximized. Every event passes on unchanged.
unsafe extern "system" fn cbt(code: i32, wparam: WPARAM, lparam: LPARAM) -> LRESULT {
    let window = wparam as HWND;
    if code == HCBT_CREATEWND as i32 && WINDOW.get().is_null() && is_winui(window) {
        // SAFETY: for HCBT_CREATEWND lParam is a valid CBT_CREATEWNDW; it
        // is only read.
        let create = unsafe { &*(*(lparam as *const CBT_CREATEWNDW)).lpcs };
        if create.style & WS_CHILD as i32 == 0 {
            WINDOW.set(window);
            WINDOW_ID.store(window as isize, Ordering::Relaxed);
        }
    } else if code == HCBT_ACTIVATE as i32 && window == WINDOW.get() {
        if MINIMIZE.get() {
            cloak(window, true);
        }
        if MAXIMIZE.take() {
            maximize(window);
        }
    }
    // SAFETY: passes the event on unchanged.
    unsafe { CallNextHookEx(std::ptr::null_mut(), code, wparam, lparam) }
}

/// The first size report: the first frame has laid the window out.
pub fn prepare() -> bool {
    let Some(w) = crate::app_window::own_window() else {
        return false;
    };
    if MINIMIZE.take() {
        // Outside of the window's own update.
        // SAFETY: a thread timer with a callback, no window.
        unsafe { SetTimer(std::ptr::null_mut(), 0, 0, Some(minimize)) };
    }
    // SAFETY: the UI thread installs its own window's callback once shown.
    unsafe { SetWindowSubclass(w, Some(intercept), 1, 0) != 0 }
}

unsafe extern "system" fn intercept(
    w: HWND,
    m: u32,
    a: WPARAM,
    b: LPARAM,
    _: usize,
    _: usize,
) -> LRESULT {
    if m == WM_CLOSE {
        crate::shortcuts::send(crate::shortcuts::Shortcut::Close);
        return 0;
    }
    // SAFETY: pass through all other messages, including session end.
    unsafe { DefSubclassProc(w, m, a, b) }
}

pub fn close() {
    let Some(w) = crate::app_window::own_window() else {
        return;
    };
    // SAFETY: release our subclass on this thread before closing the window.
    unsafe {
        RemoveWindowSubclass(w, Some(intercept), 1);
        PostMessageW(w, WM_CLOSE, 0, 0);
    }
}

/// The show command the starter asked for, if any (Microsoft Learn:
/// `STARTUPINFOW`, `ShowWindow`). A show command that is minimized, hidden
/// or without activation did not ask for an activated window.
fn start_show() -> Option<i32> {
    let mut startup = STARTUPINFOW {
        cb: size_of::<STARTUPINFOW>() as u32,
        ..Default::default()
    };
    // SAFETY: cb is set; the structure is written in place.
    unsafe { GetStartupInfoW(&mut startup) };
    (startup.dwFlags & STARTF_USESHOWWINDOW != 0).then_some(i32::from(startup.wShowWindow))
}

/// Programmatic keyboard focus may go to a control now: the start asked for
/// an activated window, or the window is the foreground window already.
pub fn may_take_focus() -> bool {
    let window = WINDOW.get();
    // SAFETY: a plain query.
    ACTIVATE.get() || (!window.is_null() && unsafe { GetForegroundWindow() } == window)
}

/// Hold keyboard focus until the window is the foreground window, or stop.
pub fn hold_focus(held: bool) {
    FOCUS_HELD.store(held, Ordering::Relaxed);
}

/// Keyboard focus is held ([`hold_focus`]).
pub fn focus_held() -> bool {
    FOCUS_HELD.load(Ordering::Relaxed)
}

/// Focus is held and the window is now the foreground window (any thread).
pub fn held_focus_ready() -> bool {
    let window = WINDOW_ID.load(Ordering::Relaxed);
    // SAFETY: a plain query.
    focus_held() && window != 0 && unsafe { GetForegroundWindow() } as isize == window
}

/// Whether the window is minimized or hidden now (any thread): the
/// Agents page's reads pause then.
pub fn hidden() -> bool {
    let window = WINDOW_ID.load(Ordering::Relaxed) as HWND;
    // SAFETY: read-only queries on this process's window handle; a closed
    // window answers false, which only resumes the reads.
    !window.is_null()
        && (unsafe { IsIconic(window) } != 0 || unsafe { IsWindowVisible(window) } == 0)
}

/// Keep the window out of sight while WinUI draws it as a shown one.
fn cloak(window: HWND, on: bool) {
    let on = i32::from(on);
    // SAFETY: a window of this process; the attribute is one BOOL.
    unsafe {
        DwmSetWindowAttribute(
            window,
            DWMWA_CLOAK as u32,
            (&raw const on).cast(),
            size_of::<i32>() as u32,
        )
    };
}

/// `TIMERPROC` of the one-shot timer set after the first frame: minimize
/// the window without activating anything and end its cloak.
unsafe extern "system" fn minimize(_: HWND, _: u32, timer: usize, _: u32) {
    // SAFETY: this thread's timer, ended at its first call.
    unsafe { KillTimer(std::ptr::null_mut(), timer) };
    let window = WINDOW.get();
    if !window.is_null() {
        // SAFETY: the WinUI window of this thread.
        unsafe { ShowWindow(window, SW_SHOWMINNOACTIVE) };
        cloak(window, false);
    }
}

/// While the window is minimized, the client width in DIPs it restores to
/// (`None` otherwise). A start that is minimized lays WinUI's root out
/// while the client is the minimized frame, and the restore changes no root
/// size, so nothing reports the real width afterwards (observed live).
pub fn restored_width() -> Option<f64> {
    let window = WINDOW_ID.load(Ordering::Relaxed) as HWND;
    // SAFETY: a read-only query on this process's window handle.
    if window.is_null() || unsafe { IsIconic(window) } == 0 {
        return None;
    }
    let restored = placement(window)?;
    if !restored.maximized {
        return Some(f64::from(restored.width));
    }
    // SAFETY: a live window; NEAREST always returns a monitor.
    let monitor = unsafe { MonitorFromWindow(window, MONITOR_DEFAULTTONEAREST) };
    let work = monitor_info(monitor)?.rcWork;
    Some(f64::from(work.right - work.left) * 96.0 / f64::from(monitor_dpi(monitor)))
}

/// Maximize the window, or, while its start-up show keeps it minimized,
/// make its restore maximized (`WPF_RESTORETOMAXIMIZED`, valid only with
/// `SW_SHOWMINIMIZED`).
fn maximize(window: HWND) {
    let mut placement = WINDOWPLACEMENT {
        length: size_of::<WINDOWPLACEMENT>() as u32,
        ..Default::default()
    };
    // SAFETY: a live window of this thread; length is set.
    if unsafe { GetWindowPlacement(window, &mut placement) } == 0 {
        return;
    }
    // SAFETY: as above.
    if unsafe { IsIconic(window) } != 0 {
        placement.showCmd = SW_SHOWMINIMIZED as u32;
        placement.flags |= WPF_RESTORETOMAXIMIZED;
    } else {
        placement.showCmd = SW_SHOWMAXIMIZED as u32;
    }
    // SAFETY: a placement read from this window.
    unsafe { SetWindowPlacement(window, &placement) };
}

fn is_winui(window: HWND) -> bool {
    let mut class = [0u16; 64];
    // SAFETY: the buffer and its length match.
    let length = unsafe { GetClassNameW(window, class.as_mut_ptr(), class.len() as i32) };
    length > 0
        && String::from_utf16_lossy(&class[..length as usize])
            == crate::app_window::WINUI_WINDOW_CLASS
}

/// The outer rectangle (x, y, width, height) for a saved top-left and
/// client size. The attached monitor nearest to the saved rectangle is the
/// one the window lands on: the client is converted with that monitor's
/// DPI, the frame of the window's `(style, extended style)` is added, and
/// the result is kept inside that monitor's work area. The settings check
/// bounds the saved values; the math saturates as a defence.
fn place(
    (x, y): (i32, i32),
    (width, height): (u32, u32),
    (style, ex_style): (u32, u32),
) -> (i32, i32, i32, i32) {
    let dips = |value: u32| i32::try_from(value).unwrap_or(i32::MAX);
    // The landing monitor, from the saved rectangle at 96 DPI.
    let estimate = RECT {
        left: x,
        top: y,
        right: x.saturating_add(dips(width)),
        bottom: y.saturating_add(dips(height)),
    };
    // SAFETY: valid rectangle; NEAREST always returns a monitor.
    let monitor = unsafe { MonitorFromRect(&estimate, MONITOR_DEFAULTTONEAREST) };
    let dpi = monitor_dpi(monitor);
    let pixels = |value: u32| {
        (f64::from(value) * f64::from(dpi) / 96.0)
            .round()
            .min(f64::from(i32::MAX)) as i32
    };
    // The frame, measured on a client rectangle at the origin.
    let mut outer = RECT {
        left: 0,
        top: 0,
        right: pixels(width),
        bottom: pixels(height),
    };
    // SAFETY: a valid rectangle; on failure it stays the client rectangle.
    unsafe { AdjustWindowRectExForDpi(&mut outer, style, 0, ex_style, dpi) };
    let width = outer.right.saturating_sub(outer.left).max(1);
    let height = outer.bottom.saturating_sub(outer.top).max(1);
    let Some(info) = monitor_info(monitor) else {
        return (x, y, width, height);
    };
    let work = info.rcWork;
    let width = width.min(work.right.saturating_sub(work.left));
    let height = height.min(work.bottom.saturating_sub(work.top));
    (
        x.clamp(work.left, work.right.saturating_sub(width).max(work.left)),
        y.clamp(work.top, work.bottom.saturating_sub(height).max(work.top)),
        width,
        height,
    )
}

/// The monitor's effective DPI (96 when it cannot be read).
fn monitor_dpi(monitor: windows_sys::Win32::Graphics::Gdi::HMONITOR) -> u32 {
    let (mut dpi, mut dpi_y) = (96, 96);
    // SAFETY: valid monitor and out-pointers.
    unsafe { GetDpiForMonitor(monitor, MDT_EFFECTIVE_DPI, &mut dpi, &mut dpi_y) };
    dpi.max(96)
}

fn monitor_info(monitor: windows_sys::Win32::Graphics::Gdi::HMONITOR) -> Option<MONITORINFO> {
    let mut info = MONITORINFO {
        cbSize: size_of::<MONITORINFO>() as u32,
        ..Default::default()
    };
    // SAFETY: cbSize is set; the monitor handle came from the system.
    (unsafe { GetMonitorInfoW(monitor, &mut info) } != 0).then_some(info)
}

pub fn current(saved_size: Option<(u32, u32)>) -> Option<crate::settings::WindowPlacement> {
    let mut value = placement(crate::app_window::own_window()?)?;
    if !eliot_core::api::desktop_window_in_bounds(value.width, value.height, None, None) {
        (value.width, value.height) = saved_size?;
    }
    Some(value)
}

fn placement(window: HWND) -> Option<crate::settings::WindowPlacement> {
    let mut placement = WINDOWPLACEMENT {
        length: size_of::<WINDOWPLACEMENT>() as u32,
        ..Default::default()
    };
    // SAFETY: the UI thread still owns this window; length is set.
    if unsafe { GetWindowPlacement(window, &mut placement) } == 0 {
        return None;
    }
    let normal = placement.rcNormalPosition;
    // rcNormalPosition is in workspace coordinates: offset by the work
    // area's place on its monitor (a taskbar at the left or top).
    // SAFETY: valid rectangle; NEAREST always returns a monitor.
    let monitor = unsafe { MonitorFromRect(&normal, MONITOR_DEFAULTTONEAREST) };
    let (dx, dy) = monitor_info(monitor).map_or((0, 0), |info| {
        (
            info.rcWork.left - info.rcMonitor.left,
            info.rcWork.top - info.rcMonitor.top,
        )
    });
    // The client size: [`place`]'s inverse, the frame of the window's
    // styles at its monitor's DPI taken off the normal outer size.
    let dpi = monitor_dpi(monitor);
    let mut frame = RECT {
        left: 0,
        top: 0,
        right: 0,
        bottom: 0,
    };
    // SAFETY: read-only style queries on a live window; a valid rectangle,
    // which stays empty (no frame) on failure.
    unsafe {
        let style = GetWindowLongW(window, GWL_STYLE) as u32;
        let ex_style = GetWindowLongW(window, GWL_EXSTYLE) as u32;
        AdjustWindowRectExForDpi(&mut frame, style, 0, ex_style, dpi);
    }
    let dips = |outer: i32, frame: i32| {
        let pixels = f64::from(outer.saturating_sub(frame).max(0));
        (pixels * 96.0 / f64::from(dpi)).round() as u32
    };
    let show = placement.showCmd as i32;
    Some(crate::settings::WindowPlacement {
        x: Some(normal.left + dx),
        y: Some(normal.top + dy),
        width: dips(normal.right - normal.left, frame.right - frame.left),
        height: dips(normal.bottom - normal.top, frame.bottom - frame.top),
        maximized: show == SW_SHOWMAXIMIZED
            || (show == SW_SHOWMINIMIZED && placement.flags & WPF_RESTORETOMAXIMIZED != 0),
    })
}
