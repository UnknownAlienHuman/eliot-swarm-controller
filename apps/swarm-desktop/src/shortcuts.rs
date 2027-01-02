//! The window's keyboard: the chords Ctrl+N (new task), Ctrl+K (search
//! tasks), Ctrl+M (model picker) and Ctrl+, (Settings); the keys of an open
//! popover flyout (↑/↓/←/→, Enter, Esc, Ctrl+F), which move its highlight
//! while its search field keeps the keyboard; how the last input arrived,
//! which tells a search suggestion reached with the arrows from one chosen
//! with Enter or a click; and whether the last key was Enter without Shift,
//! which turns the line break it typed into the composer into Send
//! (Shift+Enter keeps the line break).
//!
//! The keys arrive as Reactor `PreviewKeyDown` events on three `Border`s:
//! the window root (the chords), an open popover's flyout content (its
//! highlight keys) and a dialog's content (Escape). Each one maps the key
//! ([`key_event`]), sends what it returns ([`handler`]) and takes what the
//! mapping took. Native signals with no Reactor event — a flyout's `Closed`
//! ([`flyout_closed`]), a focus move ([`focus_moved`]) and a panic stopped
//! at a native boundary ([`panicked`]) — reach the window through the
//! callback [`observe`] keeps; all three run on the UI thread.
#![allow(
    unsafe_code,
    reason = "Reading the pointer position uses the window and cursor APIs."
)]

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

use windows_reactor::{Callback, InputModifiers, KeyEventInfo, RoutedCallback};
use windows_sys::Win32::Foundation::POINT;
use windows_sys::Win32::Graphics::Gdi::ScreenToClient;
use windows_sys::Win32::UI::HiDpi::GetDpiForWindow;
use windows_sys::Win32::UI::Input::KeyboardAndMouse::GetActiveWindow;
use windows_sys::Win32::UI::WindowsAndMessaging::GetCursorPos;

/// A key of an open popover.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PopoverKey {
    Up,
    Down,
    Left,
    Right,
    Enter,
    Escape,
    /// Ctrl+F: mark the highlighted model a favorite.
    Favorite,
    /// Tab or Shift+Tab: keyboard focus leaves the popover for the composer.
    Tab,
}

/// What the window acts on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shortcut {
    Close,
    /// Ctrl+N.
    NewTask,
    /// Ctrl+K.
    Search,
    /// Ctrl+M.
    ModelPicker,
    /// Ctrl+, (comma).
    Settings,
    /// Ctrl+B: hide or show the sidebar.
    Sidebar,
    /// Ctrl+J: open or close the right pane's Terminal panel.
    Terminal,
    /// Ctrl+Shift+G: open or close the right pane's Changes panel.
    Changes,
    /// Ctrl+Shift+D: open or close the right pane's Details panel.
    Details,
    /// Alt+← or the keyboard's Back key.
    Back,
    /// Alt+→ or the keyboard's Forward key.
    Forward,
    /// Esc outside a popover, passed on to the focused control.
    Escape,
    /// A key while a popover is open (taken from the focused control).
    Popover(PopoverKey),
    /// Enter outside a popover, passed on to the focused control; carries
    /// the input epoch at the press (see [`last_input`]) and the press's
    /// number (see [`enter_presses`]).
    Enter(u64, u64),
    /// Keyboard focus moved (`crate::elements::resolve_focused_row` says
    /// whether a sidebar row holds it).
    FocusMoved,
    /// Shift+F10 or the context-menu key on the focused sidebar row
    /// (`crate::elements::focused_row_anchor` says where).
    RowMenu,
    /// The window became the foreground window while keyboard focus was
    /// held (`crate::window_place::held_focus_ready`).
    Foreground,
    /// A flyout `crate::flyout` showed closed (the epoch it was shown with).
    FlyoutClosed(u64),
    /// A panic was stopped at a native boundary for the first time this
    /// session (`crate::startup::caught_panic`): the window says so.
    Panicked,
}

/// Which popover is open: none, the model picker (all popover keys), a
/// list (no ←/→ or Ctrl+F: access, project, usage), a panel of focusable
/// controls (Manage models), whose Tab stays native so it reaches the
/// panel's switches, or a dialog (Esc only).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Popover {
    None = 0,
    Picker = 1,
    List = 2,
    Panel = 3,
    Dialog = 4,
}

/// How the last input arrived.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Input {
    None,
    /// ↑ or ↓.
    Arrow,
    Enter,
    /// Any other key.
    Key,
}

/// Win32 virtual-key codes (`KeyEventInfo::key`).
const VK_RETURN: u32 = 0x0D;
const VK_SHIFT: u32 = 0x10;
const VK_CONTROL: u32 = 0x11;
const VK_ESCAPE: u32 = 0x1B;
const VK_LEFT: u32 = 0x25;
const VK_UP: u32 = 0x26;
const VK_RIGHT: u32 = 0x27;
const VK_DOWN: u32 = 0x28;
const VK_TAB: u32 = 0x09;
const VK_B: u32 = 0x42;
const VK_D: u32 = 0x44;
const VK_F: u32 = 0x46;
const VK_G: u32 = 0x47;
const VK_J: u32 = 0x4A;
const VK_K: u32 = 0x4B;
const VK_M: u32 = 0x4D;
const VK_N: u32 = 0x4E;
const VK_OEM_COMMA: u32 = 0xBC;
const VK_F10: u32 = 0x79;
const VK_APPS: u32 = 0x5D;
const VK_BROWSER_BACK: u32 = 0xA6;
const VK_BROWSER_FORWARD: u32 = 0xA7;

static POPOVER: AtomicU8 = AtomicU8::new(Popover::None as u8);
/// A sidebar row holds keyboard focus (Shift+F10 and the context-menu key
/// open its menu; elsewhere they go on to the focused control).
static ROW_FOCUSED: AtomicU8 = AtomicU8::new(0);
static LAST_INPUT: AtomicU8 = AtomicU8::new(0);
static LAST_INPUT_MS: AtomicU64 = AtomicU64::new(0);
/// Counts inputs that end a keyboard walk through suggestions: any key
/// other than ↑/↓/Enter.
static INPUT_EPOCH: AtomicU64 = AtomicU64::new(0);
/// Counts Enter presses (first press, not auto-repeat) outside a popover.
static ENTER_PRESSES: AtomicU64 = AtomicU64::new(0);
/// The last key press was Enter without Shift (cleared by any other key and
/// when [`take_plain_enter`] consumes it), and when it was pressed.
static PLAIN_ENTER: AtomicU8 = AtomicU8::new(0);
static PLAIN_ENTER_MS: AtomicU64 = AtomicU64::new(0);
/// How long a plain Enter may take to reach the composer's text change.
const PLAIN_ENTER_MS_MAX: u64 = 1_500;

/// Where the native signals go (see [`observe`]).
type Notify = Rc<dyn Fn(Shortcut)>;

thread_local! {
    /// Where the native signals go (UI thread only).
    static NOTIFY: RefCell<Option<Notify>> = const { RefCell::new(None) };
}

/// Tell the module where the native signals go: a flyout's `Closed`, a
/// focus move and a caught panic (see [`flyout_closed`], [`focus_moved`],
/// [`panicked`]). Called once when the window is created.
pub fn observe(notify: impl Fn(Shortcut) + 'static) {
    NOTIFY.with(|slot| *slot.borrow_mut() = Some(Rc::new(notify)));
}

/// The window's key handler for a `Border.on_preview_key_down`: maps the
/// key ([`key_event`]), sends what it returns through `keys`, and takes
/// what the mapping took.
pub fn handler(keys: Callback<Shortcut>) -> RoutedCallback<KeyEventInfo> {
    RoutedCallback::new(move |info: KeyEventInfo| {
        let modifiers = info.modifiers;
        let (found, handled) = key_event(
            info.key.0,
            modifiers.contains(InputModifiers::CONTROL),
            modifiers.contains(InputModifiers::SHIFT),
            modifiers.contains(InputModifiers::ALT),
            !info.status.was_down,
        );
        if let Some(found) = found {
            keys.call(found);
        }
        handled
    })
}

/// One key press on the window, a popover or a dialog: what the window
/// acts on, and whether the key is taken (it reaches no control).
/// `first` is a first press, not auto-repeat.
pub fn key_event(
    key: u32,
    ctrl: bool,
    shift: bool,
    alt: bool,
    first: bool,
) -> (Option<Shortcut>, bool) {
    if row_menu_key(key, ctrl, shift, alt) {
        // Taken, press and repeat: F10 would otherwise enter the
        // window's menu mode on its release.
        return (first.then_some(Shortcut::RowMenu), true);
    }
    let taken = popover_key(POPOVER.load(Ordering::SeqCst), key, ctrl, shift, alt)
        .map(Shortcut::Popover)
        .or_else(|| chord(key, ctrl, shift, alt));
    if let Some(found) = taken
        && !matches!(found, Shortcut::Back | Shortcut::Forward)
    {
        // A popover's keys repeat while held; a chord fires once.
        return (
            (matches!(found, Shortcut::Popover(_)) || first).then_some(found),
            true,
        );
    }
    // Back and Forward, first press only; every other untaken key sends
    // nothing here (Enter sends below).
    let step = taken.filter(|_| first);
    if !matches!(key, VK_CONTROL | VK_SHIFT) {
        let plain = key == VK_RETURN && !shift && !alt;
        PLAIN_ENTER.store(u8::from(plain), Ordering::SeqCst);
        if plain {
            PLAIN_ENTER_MS.store(crate::handoff::now_ms() as u64, Ordering::SeqCst);
        }
        match key {
            VK_ESCAPE if first => {
                note_input(Input::Key);
                return (Some(Shortcut::Escape), false);
            }
            VK_UP | VK_DOWN => note_input(Input::Arrow),
            VK_RETURN => {
                note_input(Input::Enter);
                if first {
                    let press = ENTER_PRESSES.fetch_add(1, Ordering::SeqCst) + 1;
                    return (
                        Some(Shortcut::Enter(INPUT_EPOCH.load(Ordering::SeqCst), press)),
                        false,
                    );
                }
            }
            _ => note_input(Input::Key),
        }
    }
    // Back and Forward go on to the window: with the key taken, Windows
    // would see Alt pressed and released alone and enter the system-menu
    // mode, which takes the next keys and clicks (observed live). No
    // control acts on Alt+arrow.
    (step, false)
}

/// Whether the text change being handled came from Enter without Shift
/// (pressed within the last 1.5 s, no key since). Consumes it: one Enter
/// sends once.
pub fn take_plain_enter() -> bool {
    let fresh = (crate::handoff::now_ms() as u64)
        .saturating_sub(PLAIN_ENTER_MS.load(Ordering::SeqCst))
        <= PLAIN_ENTER_MS_MAX;
    PLAIN_ENTER.swap(0, Ordering::SeqCst) == 1 && fresh
}

/// Tell the key mapping which popover is open (its keys are taken while
/// it is).
pub fn set_popover(popover: Popover) {
    POPOVER.store(popover as u8, Ordering::SeqCst);
}

/// A flyout `crate::flyout` showed with `epoch` closed.
pub fn flyout_closed(epoch: u64) {
    send(Shortcut::FlyoutClosed(epoch));
}

/// Tell the window that a panic was stopped at a native boundary.
pub fn panicked() {
    send(Shortcut::Panicked);
}

/// The Enter presses counted so far. The key handler counts a press as the
/// key goes down, before WinUI hands it to a control, so a press that chose
/// a menu item is counted before the item's click reaches the window.
pub fn enter_presses() -> u64 {
    ENTER_PRESSES.load(Ordering::SeqCst)
}

/// How the last input arrived, how long ago (ms) and the input epoch.
pub fn last_input() -> (Input, u64, u64) {
    let input = match LAST_INPUT.load(Ordering::SeqCst) {
        1 => Input::Arrow,
        2 => Input::Enter,
        3 => Input::Key,
        _ => Input::None,
    };
    let age =
        (crate::handoff::now_ms() as u64).saturating_sub(LAST_INPUT_MS.load(Ordering::SeqCst));
    (input, age, INPUT_EPOCH.load(Ordering::SeqCst))
}

fn note_input(input: Input) {
    let code = match input {
        Input::None => 0,
        Input::Arrow => 1,
        Input::Enter => 2,
        Input::Key => 3,
    };
    if matches!(input, Input::Key) {
        INPUT_EPOCH.fetch_add(1, Ordering::SeqCst);
    }
    LAST_INPUT.store(code, Ordering::SeqCst);
    LAST_INPUT_MS.store(crate::handoff::now_ms() as u64, Ordering::SeqCst);
}

/// Current pointer in this UI thread's window DIPs, for a task's ⋯ button.
pub fn pointer_position() -> (f64, f64) {
    // SAFETY: the UI thread owns the active window; these calls only read
    // the cursor and convert its screen coordinates to that window.
    unsafe {
        let window = GetActiveWindow();
        let mut point = POINT::default();
        if window.is_null()
            || GetCursorPos(&mut point) == 0
            || ScreenToClient(window, &mut point) == 0
        {
            return (16.0, 80.0);
        }
        let scale = 96.0 / f64::from(GetDpiForWindow(window).max(96));
        (f64::from(point.x) * scale, f64::from(point.y) * scale)
    }
}

/// The chord of a key with the modifiers held now.
fn chord(key: u32, ctrl: bool, shift: bool, alt: bool) -> Option<Shortcut> {
    // Back and forward, as in every Windows app and browser.
    match (key, ctrl, shift, alt) {
        (VK_LEFT, false, false, true) | (VK_BROWSER_BACK, false, false, false) => {
            return Some(Shortcut::Back);
        }
        (VK_RIGHT, false, false, true) | (VK_BROWSER_FORWARD, false, false, false) => {
            return Some(Shortcut::Forward);
        }
        // The right pane's panels (brand book §19.1).
        (VK_G, true, true, false) => return Some(Shortcut::Changes),
        (VK_D, true, true, false) => return Some(Shortcut::Details),
        _ => {}
    }
    if !ctrl || shift || alt {
        return None;
    }
    match key {
        VK_N => Some(Shortcut::NewTask),
        VK_K => Some(Shortcut::Search),
        VK_M => Some(Shortcut::ModelPicker),
        VK_OEM_COMMA => Some(Shortcut::Settings),
        VK_B => Some(Shortcut::Sidebar),
        VK_J => Some(Shortcut::Terminal),
        _ => None,
    }
}

/// The popover key of a key press while `popover` is open.
fn popover_key(popover: u8, key: u32, ctrl: bool, shift: bool, alt: bool) -> Option<PopoverKey> {
    if popover == Popover::None as u8 || alt {
        return None;
    }
    if popover == Popover::Dialog as u8 {
        return (key == VK_ESCAPE && !ctrl && !shift).then_some(PopoverKey::Escape);
    }
    if key == VK_TAB && !ctrl {
        // A panel's own controls take Tab; elsewhere it returns to the composer.
        return (popover != Popover::Panel as u8).then_some(PopoverKey::Tab);
    }
    if shift {
        return None;
    }
    let picker = popover == Popover::Picker as u8;
    match (key, ctrl) {
        (VK_UP, false) => Some(PopoverKey::Up),
        (VK_DOWN, false) => Some(PopoverKey::Down),
        (VK_LEFT, false) if picker => Some(PopoverKey::Left),
        (VK_RIGHT, false) if picker => Some(PopoverKey::Right),
        (VK_RETURN, false) => Some(PopoverKey::Enter),
        (VK_ESCAPE, false) => Some(PopoverKey::Escape),
        (VK_F, true) if picker => Some(PopoverKey::Favorite),
        _ => None,
    }
}

/// Keyboard focus moved (`crate::elements`).
pub fn focus_moved() {
    send(Shortcut::FocusMoved);
}

/// Whether a sidebar row holds keyboard focus now (`crate::elements`).
pub fn set_row_focused(inside: bool) {
    ROW_FOCUSED.store(u8::from(inside), Ordering::SeqCst);
}

/// Shift+F10 or the context-menu key while a sidebar row holds focus and
/// no popover is open.
fn row_menu_key(key: u32, ctrl: bool, shift: bool, alt: bool) -> bool {
    ROW_FOCUSED.load(Ordering::SeqCst) != 0
        && POPOVER.load(Ordering::SeqCst) == Popover::None as u8
        && !ctrl
        && !alt
        && ((key == VK_F10 && shift) || key == VK_APPS)
}

pub(crate) fn send(found: Shortcut) {
    NOTIFY.with(|slot| {
        if let Some(notify) = slot.borrow().as_ref() {
            notify(found);
        }
    });
}
