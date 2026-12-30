//! One per-user Programs installation, independent of daemon startup.
#![allow(unsafe_code, reason = "HKCU Uninstall key existence and removal")]

mod windows;
use super::{
    args::{AppAction, AppArgs},
    autostart::{
        self,
        windows::{read_value, registration_hash, wide, write_value},
    },
    support::{Failure, mutation_id, print_value_or_human},
};
use eliot_client::{identity_data_dirs_equal, platform::windows as win, resolve_data_dir};
use eliot_core::api::{DaemonShutdownRequest, ShutdownMode};
use eliot_daemon::operator::{STAND_MARKER, binary_sha256, create_stand_root, write_stand_record};
use serde_json::{Value, json};
use std::{
    fs,
    os::windows::io::OwnedHandle,
    path::{Path, PathBuf},
    ptr::null_mut,
};
use windows_sys::Win32::{
    Foundation::{ERROR_FILE_NOT_FOUND, ERROR_SUCCESS},
    System::Registry::{
        HKEY_CURRENT_USER as HKCU, KEY_QUERY_VALUE, RegCloseKey, RegDeleteKeyW, RegOpenKeyExW,
    },
    UI::Shell::FOLDERID_Programs,
};

const NAME: &str = "Eliot Swarm";
const KEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Uninstall\Eliot Swarm";
const MARKER: &str = "app-install.json";
const CLI: &str = "swarm.exe";
const DESKTOP: &str = "swarm-desktop.exe";

fn io(error: std::io::Error) -> Failure {
    Failure::new(1, format!("Eliot Swarm installation: {error}"))
}

fn foreign() -> Failure {
    Failure::new(4, "Unverified app folder, shortcut or Uninstall entry")
}

fn display(path: &Path) -> String {
    eliot_core::display_path(&path.to_string_lossy())
}

fn exists(path: &Path) -> Result<bool, Failure> {
    win::check_no_reparse_components(path).map_err(Failure::for_read)?;
    path.try_exists().map_err(io)
}

fn entry_exists(id: &str) -> Result<bool, Failure> {
    let key = wide(KEY);
    match read_value(&key, &wide("InstallId"))? {
        Some(found) if found == id => return Ok(true),
        Some(_) => return Err(foreign()),
        None => {}
    }
    // A missing value does not prove the key is absent.
    let mut handle = null_mut();
    // SAFETY: terminated subkey, writable handle, closed on success.
    match unsafe { RegOpenKeyExW(HKCU, key.as_ptr(), 0, KEY_QUERY_VALUE, &mut handle) } {
        ERROR_FILE_NOT_FOUND => Ok(false),
        ERROR_SUCCESS => {
            // SAFETY: successful RegOpenKeyExW transferred this handle.
            unsafe { RegCloseKey(handle) };
            Err(foreign())
        }
        status => Err(io(std::io::Error::from_raw_os_error(status as i32))),
    }
}

fn register(dir: &Path, id: &str) -> Result<(), Failure> {
    // A foreign key may have appeared while the images were copied.
    entry_exists(id)?;
    let key = wide(KEY);
    let uninstall = format!("\"{}\" app uninstall", display(&dir.join(CLI)));
    for (name, value) in [
        ("InstallId", id),
        ("DisplayName", NAME),
        ("DisplayVersion", env!("ELIOT_BUILD_VERSION")),
        ("InstallLocation", &display(dir)),
        ("DisplayIcon", &display(&dir.join(DESKTOP))),
        ("UninstallString", &uninstall),
        ("QuietUninstallString", &uninstall),
    ] {
        write_value(&key, &wide(name), Some(value))?;
    }
    Ok(())
}

struct App {
    dir: PathBuf,
    id: String,
    installed: bool,
    _lock: OwnedHandle,
}

impl App {
    // Use the same no-argument selection as desktop startup, not the
    // updater's --data-dir. A stand is never the account installation.
    fn for_update(data: &Path) -> Result<Option<Self>, Failure> {
        if !resolve_data_dir(None).is_ok_and(|root| identity_data_dirs_equal(&root, data))
            || !fs::symlink_metadata(data.join(STAND_MARKER))
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        {
            return Ok(None);
        }
        let base = win::account_local_app_data().map_err(Failure::for_read)?;
        // A private QA environment can redirect the desktop selection
        // without changing the account's Known Folder.
        let local = std::env::var_os("LOCALAPPDATA").unwrap_or_default();
        let dir = base.join("Programs").join(NAME);
        if !identity_data_dirs_equal(Path::new(&local), &base)
            || !dir.join(MARKER).try_exists().map_err(io)?
        {
            return Ok(None);
        }
        let app = Self::inspect(&dir)?;
        Ok(app.installed.then_some(app))
    }

    fn inspect(dir: &Path) -> Result<Self, Failure> {
        win::check_no_reparse_components(dir).map_err(Failure::for_read)?;
        let dir = autostart::canonical_missing_path(dir, "app directory")?;
        let sid = win::current_user_sid_string().map_err(Failure::for_read)?;
        let id = registration_hash(Path::new(&display(&dir)), &sid)?;
        let lock = win::try_acquire_global_event(&format!(r"Global\EliotSwarmApp.{id}"))
            .map_err(Failure::for_read)?
            .ok_or_else(|| Failure::new(5, "Another app change is in progress"))?;
        let installed = dir.try_exists().map_err(io)?;
        if installed {
            win::validate_private_root(&dir).map_err(Failure::for_read)?;
            let marker = eliot_client::data_dir::read_private_bytes(&dir.join(MARKER), 4096)
                .map_err(Failure::for_read)?;
            let record: Value = serde_json::from_slice(&marker).map_err(|_| foreign())?;
            if record["id"] != id {
                return Err(foreign());
            }
        }
        Ok(Self {
            dir,
            id,
            installed,
            _lock: lock,
        })
    }

    fn create(&self) -> Result<(), Failure> {
        // Publish the directory with its identity already inside. A bare
        // folder, even an empty one, is never evidence of an interrupted install.
        let stage = self
            .dir
            .with_file_name(format!(".swarm-{}", ulid::Ulid::generate()));
        fs::create_dir_all(stage.parent().unwrap()).map_err(io)?;
        create_stand_root(&stage).map_err(Failure::for_mutation)?;
        let marker = json!({"id": self.id}).to_string();
        write_stand_record(&stage, MARKER, marker.as_bytes()).map_err(Failure::for_mutation)?;
        fs::rename(stage, &self.dir).map_err(io)
    }
}

// Several older releases can still be mapped. Give each its own name,
// falling back to the same volume when TEMP is on a different drive.
fn move_aside(dir: &Path, file: &Path) -> Result<PathBuf, Failure> {
    win::check_private_file_shape(file).map_err(Failure::for_read)?;
    let name = format!("swarm-{}.tmp", ulid::Ulid::generate());
    let mut old = std::env::temp_dir().join(&name);
    if fs::rename(file, &old).is_err() {
        old = dir.with_file_name(name);
        fs::rename(file, &old).map_err(io)?;
    }
    Ok(old)
}

fn discard(old: &Path) {
    if fs::remove_file(old).is_err() {
        diag!("Locked image retained at {}", display(old));
    }
}

// A loaded .exe can be renamed but not overwritten. Verify the new file
// before moving the old name, and undo the move on a failed publication.
fn replace(dir: &Path, name: &str, source: &Path, hash: &str) -> Result<(), Failure> {
    let dest = dir.join(name);
    let present = exists(&dest)?;
    if present && binary_sha256(&dest).map_err(Failure::for_read)? == hash {
        return Ok(());
    }
    let stage = dir.join(format!("{name}.new"));
    let bytes = fs::read(source).map_err(io)?;
    if eliot_core::api::sha256_hex(&bytes) != hash {
        return Err(Failure::new(4, "Release image changed during copy"));
    }
    write_stand_record(dir, &format!("{name}.new"), &bytes).map_err(Failure::for_mutation)?;
    if let Err(error) = fs::rename(&stage, &dest) {
        if !present {
            return Err(io(error));
        }
        let old = move_aside(dir, &dest)?;
        if let Err(error) = fs::rename(&stage, &dest) {
            let _ = fs::rename(&old, &dest);
            return Err(io(error));
        }
        discard(&old);
    }
    Ok(())
}

pub(super) fn installed_binary(data: &Path) -> Option<PathBuf> {
    App::for_update(data).ok()?.map(|app| app.dir.join(CLI))
}

pub(super) fn sync(
    data: &Path,
    binary: &Path,
    hash: &str,
    desktop: Option<&(PathBuf, String)>,
) -> Result<Option<PathBuf>, Failure> {
    let Some(app) = App::for_update(data)? else {
        return Ok(None);
    };
    eliot_client::data_dir::refuse_unverified_write(&app.dir).map_err(Failure::for_mutation)?;
    replace(&app.dir, CLI, binary, hash)?;
    if let Some((source, hash)) = desktop {
        replace(&app.dir, DESKTOP, source, hash)?;
    }
    Ok(Some(app.dir))
}

async fn drain(data: &Path, id: Option<String>) -> Result<(), Failure> {
    if data.try_exists().map_err(io)?
        && let Some(info) = eliot_client::data_dir::daemon_info(data).map_err(Failure::for_read)?
        && eliot_client::daemon_alive(&info).map_err(Failure::for_read)?
    {
        let request = DaemonShutdownRequest::new(mutation_id(id)?, ShutdownMode::Drain);
        super::daemon::shutdown_daemon(data, &request).await?;
        super::operator::wait_for_exit(
            &info,
            eliot_client::startup::startup_wait(data).map_err(Failure::for_read)?,
        )
        .await?;
    }
    Ok(())
}

fn remove_files(dir: &Path) -> Result<(), Failure> {
    for name in [DESKTOP, CLI] {
        for suffix in [".new", ""] {
            let file = dir.join(format!("{name}{suffix}"));
            if exists(&file)? && fs::remove_file(&file).is_err() {
                discard(&move_aside(dir, &file)?);
            }
        }
    }
    fs::remove_file(dir.join(MARKER)).map_err(io)?;
    if fs::read_dir(dir).map_err(io)?.next().is_none() {
        fs::remove_dir(dir).map_err(io)?;
    }
    Ok(())
}

pub(crate) async fn run_app(
    args: AppArgs,
    data: PathBuf,
    json: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    if eliot_client::inherited_non_owner_context() {
        return Err(Failure::for_mutation(eliot_core::Error::new(
            eliot_core::ErrorCode::NotAllowed,
            "app changes require the local Owner",
        )));
    }
    let dry = args.dry_run;
    let base = win::account_local_app_data().map_err(Failure::for_read)?;
    if !dry {
        eliot_client::data_dir::refuse_unverified_write(&base).map_err(Failure::for_mutation)?;
    }
    let app = App::inspect(&base.join("Programs").join(NAME))?;
    let dir = &app.dir;
    let link = win::known_folder(&FOLDERID_Programs)
        .map_err(Failure::for_read)?
        .join(format!("{NAME}.lnk"));
    let linked = exists(&link)?;
    let registered = entry_exists(&app.id)?;
    let desktop = dir.join(DESKTOP);
    if linked {
        windows::shortcut(&link, &desktop, false)?;
    }
    let install = matches!(args.action, AppAction::Install);
    let operation = if install { "install" } else { "uninstall" };
    let data = fs::canonicalize(&data).unwrap_or(data);
    let state = if install {
        let cli = std::env::current_exe().map_err(io)?;
        let companion = cli.with_file_name(DESKTOP);
        let cli_hash = binary_sha256(&cli).map_err(Failure::for_read)?;
        let hash = binary_sha256(&companion).map_err(Failure::for_read)?;
        if !dry {
            if !app.installed {
                app.create()?;
            }
            replace(dir, CLI, &cli, &cli_hash)?;
            replace(dir, DESKTOP, &companion, &hash)?;
            if !linked {
                let stage = link.with_file_name(format!("{}.lnk", ulid::Ulid::generate()));
                windows::shortcut(&stage, &desktop, true)?;
                fs::hard_link(&stage, &link).map_err(io)?;
                fs::remove_file(stage).map_err(io)?;
            }
            register(dir, &app.id)?;
        }
        "installed"
    } else if !app.installed && !linked && !registered {
        "not_installed"
    } else {
        if eliot_core::workspace_paths_equal(&display(dir), &display(&data)) {
            return Err(Failure::new(4, "The app folder is also the data directory"));
        }
        if !dry {
            drain(&data, id).await?;
        }
        autostart::uninstall(&data, false, dry).await?;
        if !dry {
            if linked {
                // The drain may have taken time. Recheck before removal.
                windows::shortcut(&link, &desktop, false)?;
                fs::remove_file(&link).map_err(io)?;
            }
            if registered && entry_exists(&app.id)? {
                // SAFETY: only the verified leaf, never a tree.
                let status = unsafe { RegDeleteKeyW(HKCU, wide(KEY).as_ptr()) };
                if status != ERROR_SUCCESS {
                    return Err(io(std::io::Error::from_raw_os_error(status as i32)));
                }
            }
            if app.installed {
                remove_files(dir)?;
            }
        }
        "removed"
    };
    let state = if dry { "dry_run" } else { state };
    let report = json!({
        "operation": operation, "state": state, "directory": display(dir),
        "shortcut": display(&link), "uninstall_key": format!(r"HKCU\{KEY}"),
        "autostart": if install { "unchanged" } else { "remove" },
        "data_dir": display(&data), "data_preserved": true, "os_mutations": !dry && state != "not_installed",
    });
    print_value_or_human(&report, json, || {
        outln!("{state}: {operation} {NAME} in {}", display(dir));
        if !install {
            outln!("Data kept in {}", display(&data));
        }
    });
    Ok(0)
}
