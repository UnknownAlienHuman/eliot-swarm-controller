//! Open a path in File Explorer: a file selected in its folder, a folder
//! opened. Every row of the desktop that shows a path (chat messages and
//! tool cards, Details, Settings, Automations, Worktrees & cleanup) goes
//! through [`reveal`]. Explorer runs as `%SystemRoot%\explorer.exe` by
//! absolute path with one explicit argument and no shell; a path that is
//! not there gets a plain sentence under its row instead.

use super::*;

/// What Explorer is asked to show, as Explorer reads paths.
#[derive(Debug, PartialEq, Eq)]
enum Target {
    /// Open the folder and select the file in it.
    File(String),
    /// Open the folder itself.
    Folder(String),
}

/// Resolve `path` (a verbatim `\\?\` prefix allowed) to what Explorer shows,
/// or the plain sentence the row shows when it is not there.
fn target(path: &str) -> Result<Target, String> {
    if path.trim().is_empty() {
        return Err("No path to open.".to_owned());
    }
    let canonical = std::fs::canonicalize(path).map_err(|error| {
        let shown = nav::display_path(path);
        if error.kind() == std::io::ErrorKind::NotFound {
            format!("{shown} is not on this computer (it was moved or deleted).")
        } else {
            format!("{shown} could not be opened: {error}")
        }
    })?;
    let shown = explorer_path(&canonical)?;
    Ok(if canonical.is_dir() {
        Target::Folder(shown)
    } else {
        Target::File(shown)
    })
}

/// Explorer receives only an ordinary absolute drive or UNC path whose
/// Win32 normalization round-trips to the exact canonical target.
fn explorer_path(canonical: &Path) -> Result<String, String> {
    use std::path::{Component, Prefix};
    let unrepresentable = || {
        format!(
            "File Explorer cannot open this path without changing its target: {}",
            canonical.display()
        )
    };
    let path = canonical.to_str().ok_or_else(unrepresentable)?;
    let shown = match path.strip_prefix(r"\\?\UNC\") {
        Some(rest) => format!(r"\\{rest}"),
        None => path.strip_prefix(r"\\?\").unwrap_or(path).to_owned(),
    };
    let ordinary = Path::new(&shown);
    let mut components = ordinary.components();
    if !matches!(
        components.next(),
        Some(Component::Prefix(prefix)) if matches!(prefix.kind(), Prefix::Disk(_) | Prefix::UNC(_, _))
    ) || !ordinary.is_absolute()
        || shown
            .split('\\')
            .skip(1)
            .any(|part| part.ends_with(['.', ' ']))
        || !std::fs::canonicalize(ordinary)
            .is_ok_and(|round_trip| round_trip.as_os_str() == canonical.as_os_str())
    {
        return Err(unrepresentable());
    }
    Ok(shown)
}

/// Explorer's own command line. It does not split argv the C runtime way:
/// the `/select,` switch stays outside the quoted path, and a quoted folder
/// keeps a comma in its name from reading as a switch separator. Windows
/// file names cannot contain a quote, so quoting never needs escapes. A
/// drive root keeps its trailing backslash out of the quotes' way.
fn explorer_arg(target: &Target) -> String {
    match target {
        Target::File(path) => format!("/select,\"{path}\""),
        Target::Folder(path) if path.ends_with('\\') => format!("\"{path}.\""),
        Target::Folder(path) => format!("\"{path}\""),
    }
}

/// `%SystemRoot%\explorer.exe`, by absolute path.
#[expect(
    clippy::disallowed_methods,
    reason = "This helper builds the platform file-reveal command."
)]
#[expect(
    clippy::disallowed_types,
    reason = "This helper returns the File Explorer command used by file reveal."
)]
fn explorer() -> Result<std::process::Command, String> {
    let root = std::env::var_os("SystemRoot")
        .ok_or_else(|| "File Explorer was not found: SystemRoot is not set.".to_owned())?;
    Ok(std::process::Command::new(explorer_executable(Path::new(
        &root,
    ))?))
}

fn explorer_executable(root: &Path) -> Result<PathBuf, String> {
    if !root.is_absolute() {
        return Err("File Explorer was not found: SystemRoot is not an absolute path.".to_owned());
    }
    Ok(root.join("explorer.exe"))
}

/// Show `path` in File Explorer: a file selected in its folder, a folder
/// opened. Nothing is waited for. `Err` is the sentence to show the owner.
pub(super) fn reveal(path: &str) -> Result<(), String> {
    use std::os::windows::process::CommandExt;
    let target = target(path)?;
    explorer()?
        .raw_arg(explorer_arg(&target))
        .spawn()
        .map(drop)
        .map_err(|error| format!("File Explorer did not start: {error}"))
}

/// Open a file with its default app, as a double click in Explorer does
/// (Open config.toml). Nothing is waited for.
fn open_with_default_app(path: &Path) -> Result<(), String> {
    let path = match target(&path.to_string_lossy())? {
        Target::File(path) | Target::Folder(path) => path,
    };
    explorer()?
        .arg(path)
        .spawn()
        .map(drop)
        .map_err(|error| format!("File Explorer did not start: {error}"))
}

/// `relative` under `worktree` as an existing canonical path that stays
/// inside the worktree's canonical root (a link or junction that leads
/// out is refused). Runs file system calls: call it off the UI thread.
pub(super) fn inside_worktree(worktree: &Path, relative: &Path) -> Result<PathBuf, String> {
    let root = std::fs::canonicalize(worktree)
        .map_err(|error| format!("The worktree could not be read: {error}"))?;
    let full = std::fs::canonicalize(worktree.join(relative)).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            format!(
                "{} is not on this computer (it was moved or deleted).",
                relative.display()
            )
        } else {
            format!("{} could not be opened: {error}", relative.display())
        }
    })?;
    if full.starts_with(&root) {
        Ok(full)
    } else {
        Err(format!(
            "{} leads outside the worktree.",
            relative.display()
        ))
    }
}

/// Edit the already-contained canonical file in Windows Notepad, never
/// in the file's associated app. Run off the UI thread.
pub(super) fn open_for_editing(path: &Path) -> Result<(), String> {
    let system = windows_system_directory().ok_or_else(|| {
        "Windows Notepad is unavailable: the system directory could not be read.".to_owned()
    })?;
    notepad_command(&system, path)?
        .spawn()
        .map(drop)
        .map_err(|error| format!("Windows Notepad could not open {}: {error}", path.display()))
}

#[allow(
    unsafe_code,
    reason = "Read the OS system directory for the Notepad executable."
)]
fn windows_system_directory() -> Option<PathBuf> {
    use std::os::windows::ffi::OsStringExt;
    use windows_sys::Win32::System::SystemInformation::GetSystemDirectoryW;

    let mut buffer = [0u16; 260];
    // SAFETY: the writable UTF-16 buffer has the length supplied to Windows.
    let size = unsafe { GetSystemDirectoryW(buffer.as_mut_ptr(), buffer.len() as u32) } as usize;
    (size > 0 && size < buffer.len())
        .then(|| PathBuf::from(std::ffi::OsString::from_wide(&buffer[..size])))
}

#[expect(
    clippy::disallowed_types,
    clippy::disallowed_methods,
    reason = "This process owner constructs the absolute Windows Notepad command."
)]
fn notepad_command(system: &Path, file: &Path) -> Result<std::process::Command, String> {
    if !system.is_absolute() {
        return Err(
            "Windows Notepad is unavailable: the system directory was not absolute.".to_owned(),
        );
    }
    if !file.is_absolute() || !file.is_file() {
        return Err(format!(
            "{} is not an existing file to edit.",
            file.display()
        ));
    }
    let mut command = std::process::Command::new(system.join("notepad.exe"));
    command.current_dir(system).arg(file);
    Ok(command)
}

/// `folder` as recorded, existing and itself: a folder whose canonical
/// target is another place (a link or junction) is refused, so nothing
/// opens somewhere the daemon did not record. Runs file system calls: call
/// it off the UI thread.
pub(super) fn recorded_folder(folder: &str) -> Result<String, String> {
    let Target::Folder(shown) = target(folder)? else {
        return Err(format!("{} is not a folder.", nav::display_path(folder)));
    };
    if nav::path_key(&shown) == nav::path_key(folder) {
        Ok(shown)
    } else {
        Err(format!(
            "{} leads to another folder ({shown}), so it is not opened.",
            nav::display_path(folder)
        ))
    }
}

/// Open `folder` in Windows Terminal (`wt.exe -d <folder>`): the app
/// execution alias under `%LOCALAPPDATA%\Microsoft\WindowsApps`, by
/// absolute path with explicit argv and no shell. The terminal is the
/// owner's: it keeps the owner's environment (Windows Terminal does not load
/// its settings without it) except Swarm's own variables, so no Eliot
/// identity or credential from this window reaches it; only `ELIOT_HOME`,
/// which names the data directory, stays. Nothing is waited for. `Err` is
/// the sentence to show the owner.
pub(super) fn open_terminal(folder: &str) -> Result<(), String> {
    let Target::Folder(path) = target(folder)? else {
        return Err(format!("{} is not a folder.", nav::display_path(folder)));
    };
    // Windows Terminal splits its command line at `;` into new tabs.
    if path.contains(';') {
        return Err(
            "Windows Terminal reads a ; in the folder's path as a new command: open the folder from File Explorer instead."
                .to_owned(),
        );
    }
    // `[desktop] terminal_path` names the terminal when it does not
    // live at the app execution alias; anything unreadable keeps the
    // alias, as the window's other pre-daemon reads do.
    let configured = eliot_client::resolve_data_dir(None)
        .map(|root| crate::settings::external_timings_or_default(&root).terminal_path)
        .ok()
        .flatten();
    let wt = match configured {
        Some(path) => PathBuf::from(path),
        None => {
            let local = std::env::var_os("LOCALAPPDATA").ok_or_else(|| {
                "Windows Terminal was not found: LOCALAPPDATA is not set.".to_owned()
            })?;
            Path::new(&local)
                .join("Microsoft")
                .join("WindowsApps")
                .join("wt.exe")
        }
    };
    if !wt.is_absolute() || std::fs::symlink_metadata(&wt).is_err() {
        return Err("Windows Terminal is not installed (wt.exe was not found).".to_owned());
    }
    terminal_command(&wt)
        .arg("-d")
        .arg(&path)
        .spawn()
        .map(drop)
        .map_err(|error| format!("Windows Terminal did not start: {error}"))
}

/// Windows Terminal's command without Swarm's variables (but `ELIOT_HOME`).
#[expect(
    clippy::disallowed_types,
    reason = "This helper returns the Windows Terminal command Open Windows Terminal starts."
)]
fn terminal_command(wt: &Path) -> std::process::Command {
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement constructs the Windows Terminal process owned by this module."
    )]
    let mut command = std::process::Command::new(wt);
    for (name, _) in std::env::vars_os() {
        let upper = name.to_string_lossy().to_ascii_uppercase();
        if upper.starts_with("ELIOT_") && upper != "ELIOT_HOME" {
            command.env_remove(&name);
        }
    }
    command
}

const TOOLTIP: &str = "Open in Explorer";

/// A full-width row for a path: its title, a note under it (the path when
/// empty) and the open glyph at the end; hover and press states and
/// Enter/Space come from the row button, and the tooltip says what a click
/// does.
pub(super) fn path_row(title: &str, note: &str, path: &str, open: Callback<()>) -> View {
    let shown = nav::display_path(path);
    let note = if note.is_empty() { &shown } else { note };
    controls::two_line_row(false)
        .automation_name(format!("Open in Explorer: {title}, {note}"))
        .on_click(open)
        .content(
            Grid::new()
                .columns([GridLength::STAR, GridLength::Auto])
                .column_spacing(tokens::spacing::SM)
                .children((
                    StackPanel::new()
                        .vertical_alignment(VerticalAlignment::Center)
                        .children((
                            controls::body(title.to_owned())
                                .text_trimming(TextTrimming::CharacterEllipsis),
                            controls::secondary(note.to_owned())
                                .text_trimming(TextTrimming::CharacterEllipsis),
                        )),
                    Border::new()
                        .grid_column(1)
                        .vertical_alignment(VerticalAlignment::Center)
                        .content(controls::icon(controls::glyph::OPEN_FOLDER)),
                )),
        )
        .tooltip(format!("{TOOLTIP}: {shown}"))
}

/// A list item about a path whose lines wrap (a cleanup item): the whole
/// item opens the path, as [`path_row`] does, at the height of its lines.
pub(super) fn path_item(name: &str, path: &str, content: View, open: Callback<()>) -> View {
    controls::row(false)
        .automation_name(format!("Open {name} in Explorer"))
        .on_click(open)
        .content(
            Grid::new()
                .columns([GridLength::STAR, GridLength::Auto])
                .column_spacing(tokens::spacing::SM)
                .children((
                    content,
                    Border::new()
                        .grid_column(1)
                        .vertical_alignment(VerticalAlignment::Center)
                        .content(controls::icon(controls::glyph::OPEN_FOLDER)),
                )),
        )
        .tooltip(format!("{TOOLTIP}: {}", nav::display_path(path)))
}

/// A path inside a sentence's block (Automations, Details): the path in
/// the link color with WinUI's own hover state; the label keeps the
/// text's inset, so it lines up with the lines around it.
pub(super) fn path_link(path: &str, open: Callback<()>) -> View {
    let shown = nav::display_path(path);
    controls::text_button()
        .style(ButtonStyle::Subtle)
        .min_height(tokens::height::SUB_ROW)
        .horizontal_alignment(HorizontalAlignment::Left)
        .margin(Thickness::new(-tokens::spacing::XS, 0.0, 0.0, 0.0))
        .automation_name(format!("Open in Explorer: {shown}"))
        .on_click(open)
        // A star cell gives the path the room left beside its icon, so it
        // trims with an ellipsis; a horizontal stack let it run past the
        // button's edge and cut it off.
        .content(
            Grid::new()
                .columns([GridLength::Auto, GridLength::STAR])
                .column_spacing(tokens::spacing::XS)
                .margin(Thickness::xy(tokens::spacing::XS, 0.0))
                .children((
                    controls::icon(controls::glyph::OPEN_FOLDER),
                    controls::text(shown.to_owned(), tokens::text::BODY)
                        .grid_column(1)
                        .vertical_alignment(VerticalAlignment::Center)
                        .text_trimming(TextTrimming::CharacterEllipsis),
                )),
        )
        .tooltip(format!("{TOOLTIP}: {shown}"))
}

/// A square open-in-Explorer button beside a path field (Settings ›
/// Projects' checkout folder).
pub(super) fn path_button(name: &str, open: Callback<()>) -> View {
    controls::icon_button()
        .automation_name(format!("Open {name} in Explorer"))
        .on_click(open)
        .content(controls::icon(controls::glyph::OPEN_FOLDER))
        .tooltip(TOOLTIP)
}

impl DesktopApp {
    /// Resolve and open the path off the UI thread. Keep completion tied
    /// to the clicked row, or to the menu notice if there was no row link.
    pub(super) fn reveal_path(
        &mut self,
        item: Option<String>,
        path: String,
        context: &ComponentContext<Self>,
    ) {
        let menu = item.is_none();
        self.open_path_background(
            item,
            move || {
                reveal(&path).map_err(|error| {
                    if menu {
                        format!("Open in Explorer ({}): {error}", nav::display_path(&path))
                    } else {
                        error
                    }
                })
            },
            context,
        );
    }

    pub(super) fn open_default_path(&mut self, path: PathBuf, context: &ComponentContext<Self>) {
        self.open_path_background(
            None,
            move || {
                open_with_default_app(&path).map_err(|error| {
                    format!(
                        "Open with default app ({}): {error}",
                        nav::display_path(&path.to_string_lossy())
                    )
                })
            },
            context,
        );
    }

    fn open_path_background(
        &mut self,
        item: Option<String>,
        open: impl FnOnce() -> Fallible<()> + Send + 'static,
        context: &ComponentContext<Self>,
    ) {
        self.reveal_epoch += 1;
        let epoch = self.reveal_epoch;
        if item.is_some() {
            self.revealed = None;
        }
        let _task = context.spawn_background(move |_| Message::RevealFinished(epoch, item, open()));
    }

    pub(super) fn reveal_finished(
        &mut self,
        epoch: u64,
        item: Option<String>,
        result: Fallible<()>,
    ) {
        if epoch != self.reveal_epoch {
            return;
        }
        if let Err(note) = result {
            if let Some(item) = item {
                self.revealed = Some((item, note));
            } else {
                self.alert(note);
            }
        }
    }

    /// The message a path click sends.
    pub(super) fn reveal_message(
        &self,
        context: &mut ViewContext<Self>,
        path: &str,
    ) -> Callback<()> {
        self.reveal_item_message(context, path, path)
    }

    pub(super) fn reveal_item_message(
        &self,
        context: &mut ViewContext<Self>,
        item: &str,
        path: &str,
    ) -> Callback<()> {
        context.message(Message::Reveal(item.to_owned(), path.to_owned()))
    }

    /// Why the last open of `path` failed, in the error color; empty
    /// otherwise.
    pub(super) fn reveal_note(&self, item: &str) -> Option<View> {
        match &self.revealed {
            Some((failed, note)) if failed == item => Some(
                controls::secondary(note.clone())
                    .foreground(ThemeBrush::SystemCritical)
                    .text_wrapping(TextWrapping::Wrap)
                    .is_text_selection_enabled(true)
                    .into(),
            ),
            _ => None,
        }
    }

    /// [`path_row`] with its failure note under it.
    pub(super) fn path_row(
        &self,
        context: &mut ViewContext<Self>,
        title: &str,
        note: &str,
        path: &str,
    ) -> View {
        let open = self.reveal_message(context, path);
        StackPanel::new()
            .keyed_children(crate::views::slots([
                Some(path_row(title, note, path, open)),
                self.reveal_note(path),
            ]))
            .into()
    }

    /// [`path_link`] with its failure note under it.
    pub(super) fn path_link(&self, context: &mut ViewContext<Self>, path: &str) -> View {
        let open = self.reveal_message(context, path);
        StackPanel::new()
            .keyed_children(crate::views::slots([
                Some(path_link(path, open)),
                self.reveal_note(path),
            ]))
            .into()
    }
}
