use super::io_error;
use eliot_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};

const OWNER_TOKEN_FILE: &str = "owner.token";
pub(crate) const DATA_DIR_ACL_LOCATION: &str = "data_dir.acl";
pub(crate) const DATA_DIR_OWNER_LOCATION: &str = "data_dir.owner";
pub(crate) const DATA_DIR_ACL_UNREPAIRABLE_LOCATION: &str = "data_dir.acl.unrepairable";

pub(crate) fn unrepairable_root_acl(error: &Error) -> bool {
    matches!(
        error.failure_where.as_deref(),
        Some(DATA_DIR_OWNER_LOCATION | DATA_DIR_ACL_UNREPAIRABLE_LOCATION)
    )
}

pub fn repairable_data_dir_acl(error: &Error) -> bool {
    error.code == "unsafe_data_dir" && error.failure_where.as_deref() == Some(DATA_DIR_ACL_LOCATION)
}

/// Confirm an existing unsafe target was initialized by Swarm without reading
/// its token or any data from the root.
pub fn check_acl_repair_target(path: &Path, mut problem: Error) -> Result<()> {
    let token = path.join(OWNER_TOKEN_FILE);
    if let Err(error) = validate_private_file(&token) {
        if error.code == "unsafe_private_file" {
            return Err(error);
        }
        let missing = fs::symlink_metadata(&token)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound);
        *problem.message = if missing {
            format!(
                "{}. The directory has no {OWNER_TOKEN_FILE}, so Swarm did not create it and will not change its permissions, whoever owns it. Move it aside or delete it if it is empty, and start again so Swarm creates it itself, or choose another directory with --data-dir",
                problem.message
            )
        } else {
            format!(
                "{}. Cannot identify this directory as initialized by Swarm: {}",
                problem.message, error.message
            )
        };
        return Err(problem);
    }
    #[cfg(windows)]
    super::windows::check_acl_write_access(path, &problem)?;
    Ok(())
}

pub(crate) fn repair_startup_data_root(path: &Path) -> Result<Vec<ForeignDataDirAce>> {
    // DataDir::open handles a new root and reports any other refusal.
    #[cfg(windows)]
    if let Err(error) = DataDir::open_existing(path)
        && repairable_data_dir_acl(&error)
    {
        check_acl_repair_target(path, error)?;
        validate_root_files_before_repair(path)?;
        return repair_managed_dir_acl(path);
    }
    let _ = path;
    Ok(Vec::new())
}

pub(crate) fn repair_live_data_root(path: &Path) -> Result<Vec<ForeignDataDirAce>> {
    match validate_private_root(path) {
        Ok(()) => Ok(Vec::new()),
        Err(error) if repairable_data_dir_acl(&error) => {
            validate_root_files_before_repair(path)?;
            repair_managed_dir_acl(path)
        }
        Err(error) if error.code == "unsafe_data_dir" && error.failure_where.is_none() => {
            Err(error.with_where(DATA_DIR_ACL_UNREPAIRABLE_LOCATION))
        }
        Err(error) => Err(error),
    }
}

fn validate_root_files_before_repair(path: &Path) -> Result<()> {
    let checked = validate_existing_file(&path.join(OWNER_TOKEN_FILE), validate_private_file)
        .and_then(|()| validate_existing_file(&path.join(DAEMON_LOCK_FILE), validate_private_file))
        .and_then(|()| validate_store_files(path));
    checked.map_err(|error| {
        if error.code == "unsafe_private_file" {
            error.with_where(DATA_DIR_ACL_UNREPAIRABLE_LOCATION)
        } else {
            error
        }
    })
}

/// Validate existing SQLite files before opening a database or repairing its
/// directory, where NTFS might otherwise replace inherited file access.
pub(crate) fn validate_store_files(root: &Path) -> Result<()> {
    #[cfg(windows)]
    for name in [
        "eliot.db",
        "eliot.db-wal",
        "eliot.db-shm",
        "eliot.db-journal",
    ] {
        validate_existing_file(&root.join(name), super::windows::validate_store_file)?;
    }
    let _ = root;
    Ok(())
}

fn validate_existing_file(path: &Path, validate: fn(&Path) -> Result<()>) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => validate(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(&format!("inspect {}", path.display()), error)),
    }
}

/// Check a daemon-owned directory, changing its ACL only if it needs repair.
pub(crate) fn repair_managed_dir_acl(path: &Path) -> Result<Vec<ForeignDataDirAce>> {
    #[cfg(windows)]
    {
        super::windows::repair_managed_dir_acl(path)
    }
    #[cfg(not(windows))]
    {
        let _ = path;
        Ok(Vec::new())
    }
}

/// Claim a directory the daemon just created with the protected
/// managed-directory DACL, without an Owner notice: a normal creation must
/// log nothing. Only inherited entries can exist on a directory created
/// seconds ago by our own effect (git passes no security descriptor), and
/// the daemon-owned parents it inherits from carry no other inheritable
/// entries, so there is nothing to report. The downstream lifecycle repair
/// stays as the safety net for anything that changes afterwards.
pub(crate) fn protect_new_managed_dir(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        super::windows::repair_managed_dir_acl(path).map(|_| ())
    }
    #[cfg(not(windows))]
    {
        let _ = path;
        Ok(())
    }
}

/// Missing managed directories are initialized by their existing creation
/// path. Existing directories are checked before daemon state is opened.
pub(crate) fn repair_existing_managed_dir_acl(path: &Path) -> Result<Vec<ForeignDataDirAce>> {
    #[cfg(windows)]
    match fs::symlink_metadata(path) {
        Ok(_) => repair_managed_dir_acl(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(io_error("inspect daemon-owned directory", error)),
    }
    #[cfg(not(windows))]
    repair_managed_dir_acl(path)
}

/// An entry outside the expected current-user entry on a Windows private root.
#[derive(Serialize)]
pub struct ForeignDataDirAce {
    pub path: PathBuf,
    pub sid: Option<String>,
    pub rights: Option<u32>,
    pub ace_type: u8,
    pub flags: u8,
    pub allowed: bool,
}

/// Read the ACL of an existing root for local diagnostics, including entries
/// that fail private-root validation. No state or credentials are opened.
pub fn data_dir_acl_report(path: &Path) -> Result<Vec<ForeignDataDirAce>> {
    #[cfg(windows)]
    {
        super::windows::data_dir_acl_report(&absolute_path(path)?)
    }
    #[cfg(not(windows))]
    {
        let _ = path;
        Ok(Vec::new())
    }
}
const DAEMON_LOCK_FILE: &str = "daemon.lock";
#[cfg(not(windows))]
const OPERATOR_LOCK_FILE: &str = "operator.lock";
const DAEMON_INFO_FILE: &str = "daemon.json";
/// Present from an Owner's `daemon.shutdown` until the next daemon start:
/// the daemon stopped because the Owner asked, not because it failed.
const OWNER_STOP_FILE: &str = "owner-stop";
const MAX_SELECTED_ROOT_BYTES: usize = 32 * 1024;
const AGENT_ROOT_LOCATOR: &str = "swarm-data-root";

/// The small local endpoint record consumed by the CLI during daemon discovery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonInfo {
    pub boot_id: String,
    pub pid: u32,
    pub process_birth: String,
    pub endpoint: String,
    pub diagnostic_version: String,
}

/// Private local state shared by the daemon and its clients.
///
/// Opening an existing directory validates its permissions without changing them;
/// a new directory is created privately. The daemon lock is acquired separately so
/// clients can read the owner token while the daemon is live.
pub struct DataDir {
    path: PathBuf,
    owner_token: Option<String>,
}

/// Holds the OS file lock for a daemon or an offline operation.
pub struct DaemonLock {
    root: PathBuf,
    _file: File,
    #[cfg(windows)]
    _start_removal: Option<OperatorLock>,
}

#[cfg(windows)]
impl DaemonLock {
    pub(crate) fn file_identity(&self) -> Result<eliot_plugin::FileIdentity> {
        eliot_plugin::file_identity(&self._file)
            .map_err(|error| io_error("identify daemon lock", error))
    }
}

#[cfg(windows)]
pub type OperatorLock = std::os::windows::io::OwnedHandle;
#[cfg(not(windows))]
pub type OperatorLock = File;

pub const READ_ONLY_STAND_STORE: &str = ".eliot-stand-read-only.db";

pub fn read_only_stand_exists(root: &Path) -> Result<bool> {
    match fs::symlink_metadata(root.join(READ_ONLY_STAND_STORE)) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error("inspect read-only stand", error)),
    }
}

impl DataDir {
    pub(crate) fn initialize_retention_config(&self, lock: &DaemonLock) -> Result<()> {
        if lock.root != self.path {
            return Err(Error::new(
                "invalid",
                "daemon lock belongs to another data directory",
            ));
        }
        for name in ["eliot.db", "config.toml"] {
            match fs::symlink_metadata(self.path.join(name)) {
                Ok(_) => return Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io_error("inspect retention configuration", error)),
            }
        }
        let target = self.path.join("config.toml");
        let temporary = self
            .path
            .join(format!(".config.toml.{}.tmp", ulid::Ulid::new()));
        let mut file = create_new_private_file(&temporary)
            .map_err(|error| io_error("create retention configuration", error))?;
        let result = (|| {
            file.write_all(crate::config::NEW_STORE_RETENTION_CONFIG.as_bytes())
                .and_then(|()| file.sync_all())
                .map_err(|error| io_error("write retention configuration", error))?;
            drop(file);
            // Publish without replacing a config the Owner supplied in the meantime.
            match fs::hard_link(&temporary, &target) {
                Ok(()) => sync_directory(&self.path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
                Err(error) => Err(io_error("publish retention configuration", error)),
            }
        })();
        let removed = fs::remove_file(temporary)
            .map_err(|error| io_error("remove temporary retention configuration", error));
        result.and(removed)
    }

    /// Open or initialize a private data root and its persistent owner token.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = absolute_path(path.as_ref())?;
        refuse_package_redirected(&path)?;
        if read_only_stand_exists(&path)? {
            return Err(Error::new(
                "read_only_stand",
                "a read-only Store stand cannot start a daemon",
            ));
        }
        // A new root or a missing owner token is new state other processes
        // will read. A root whose token exists only needs the check above.
        let is_missing = |target: &Path| {
            fs::symlink_metadata(target)
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        };
        let token = path.join(OWNER_TOKEN_FILE);
        if is_missing(&path) {
            refuse_unverified_write(&path)?;
        } else if is_missing(&token) {
            refuse_unverified_write(&token)?;
        }
        ensure_private_root(&path).map_err(|error| {
            if error.code == "unsafe_data_dir" {
                unsafe_data_dir_error(&path, error)
            } else {
                error
            }
        })?;
        let owner_token = load_or_create_owner_token(&path)?;
        Ok(Self {
            path,
            owner_token: Some(owner_token),
        })
    }

    /// Open a previously initialized data root for a client without creating
    /// or opening daemon.lock, the database, or any missing root/token files.
    pub fn open_existing(path: impl AsRef<Path>) -> Result<Self> {
        let path = absolute_path(path.as_ref())?;
        refuse_package_redirected(&path)?;
        match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(unavailable("data directory does not exist"));
            }
            Err(error) => return Err(io_error("inspect existing data directory", error)),
            Ok(_) => {}
        }
        validate_private_root(&path).map_err(|error| {
            if error.code == "unsafe_data_dir" {
                unsafe_data_dir_error(&path, error)
            } else {
                error
            }
        })?;
        Ok(Self {
            path,
            owner_token: None,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Create or validate the fixed updater image directory under this already
    /// verified private root. The CLI holds the operator transition lock.
    pub(crate) fn update_images_directory(&self) -> Result<PathBuf> {
        validate_private_root(&self.path)?;
        let directory = self.path.join("update-images");
        ensure_private_root(&directory)?;
        validate_private_root(&directory)?;
        Ok(directory)
    }

    /// Read the bearer token from the current-user-only owner.token file.
    pub fn owner_token(&self) -> &str {
        self.owner_token
            .as_deref()
            .expect("owner token is present when opened for daemon")
    }

    /// Read and validate the bearer token from owner.token for a client.
    pub fn read_owner_token(&self) -> Result<String> {
        read_existing_owner_token(&self.path)
    }

    /// Acquire the single-daemon lock. The returned guard releases it on drop.
    pub fn acquire_daemon_lock(&self) -> Result<DaemonLock> {
        let path = self.path.join(DAEMON_LOCK_FILE);
        let file = open_or_create_lock_file(&path)?;
        validate_private_file(&path)?;

        match file.try_lock() {
            Ok(()) => Ok(DaemonLock {
                root: self.path.clone(),
                _file: file,
                #[cfg(windows)]
                _start_removal: None,
            }),
            Err(std::fs::TryLockError::WouldBlock) => Err(Error::new(
                "daemon_already_running",
                "another daemon holds this data-directory lock",
            )),
            Err(std::fs::TryLockError::Error(error)) => {
                Err(io_error("lock daemon data directory", error))
            }
        }
    }

    pub(crate) fn acquire_offline_daemon_lock(&self) -> Result<DaemonLock> {
        #[cfg(windows)]
        {
            let fence = super::windows::acquire_start_removal_event(&self.path)?;
            self.acquire_daemon_lock().map(|lock| DaemonLock {
                _start_removal: Some(fence),
                ..lock
            })
        }
        #[cfg(not(windows))]
        self.acquire_daemon_lock()
    }

    #[cfg(windows)]
    pub(crate) fn acquire_operator_lock(&self, _exclusive: bool) -> Result<OperatorLock> {
        super::windows::acquire_operator_event(&self.path)
    }

    #[cfg(not(windows))]
    pub(crate) fn acquire_operator_lock(&self, exclusive: bool) -> Result<OperatorLock> {
        let path = self.path.join(OPERATOR_LOCK_FILE);
        let file = open_or_create_lock_file(&path)?;
        ensure_private_file(&path)?;
        let acquired = if exclusive {
            file.try_lock()
        } else {
            file.try_lock_shared()
        };
        match acquired {
            Ok(()) => Ok(file),
            Err(std::fs::TryLockError::WouldBlock) => Err(Error::new(
                "operator_busy",
                "another local operator or daemon startup holds this data directory",
            )),
            Err(std::fs::TryLockError::Error(error)) => {
                Err(io_error("lock local operator operation", error))
            }
        }
    }

    /// Atomically publish this daemon's boot, process-birth and endpoint identity.
    pub fn publish_daemon(
        &self,
        lock: &DaemonLock,
        endpoint: &str,
        diagnostic_version: &str,
    ) -> Result<DaemonInfo> {
        self.check_lock(lock)?;
        validate_text("endpoint", endpoint, 4096)?;
        validate_text("diagnostic_version", diagnostic_version, 128)?;

        #[cfg(any(windows, unix))]
        {
            #[cfg(windows)]
            let (boot_id, process_birth) = (
                super::windows::host_boot_id()?,
                super::windows::current_process_birth()?,
            );
            #[cfg(unix)]
            let (boot_id, process_birth) = (
                super::unix::host_boot_id()?,
                super::unix::current_process_birth()?,
            );

            let info = DaemonInfo {
                boot_id,
                pid: std::process::id(),
                process_birth,
                endpoint: endpoint.to_owned(),
                diagnostic_version: diagnostic_version.to_owned(),
            };
            let bytes = serde_json::to_vec_pretty(&info)
                .map_err(|error| Error::new("daemon_metadata", error.to_string()))?;
            let target = self.path.join(DAEMON_INFO_FILE);
            match fs::symlink_metadata(&target) {
                Ok(_) => validate_private_file(&target)?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io_error("inspect daemon metadata", error)),
            }

            let temporary = self
                .path
                .join(format!(".daemon.json.{}.tmp", ulid::Ulid::new()));
            let mut temporary_created = false;
            let result = (|| {
                let mut file = create_new_private_file(&temporary)
                    .map_err(|error| io_error("create daemon metadata", error))?;
                temporary_created = true;
                ensure_private_file(&temporary)?;
                file.write_all(&bytes)
                    .map_err(|error| io_error("write daemon metadata", error))?;
                file.sync_all()
                    .map_err(|error| io_error("sync daemon metadata", error))?;
                drop(file);
                replace_file(&temporary, &target)?;
                validate_private_file(&target)?;
                sync_directory(&self.path)?;
                Ok(info.clone())
            })();

            if result.is_err() && temporary_created {
                let _ = fs::remove_file(&temporary);
            }
            result
        }

        #[cfg(not(any(windows, unix)))]
        {
            Err(Error::new(
                "platform_unsupported",
                "daemon process identity is supported on Windows and Unix",
            ))
        }
    }

    /// Read daemon.json without taking or changing the daemon lock.
    pub fn read_daemon_info(&self) -> Result<Option<DaemonInfo>> {
        let path = self.path.join(DAEMON_INFO_FILE);
        match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(io_error("inspect daemon metadata", error)),
            Ok(_) => {}
        }
        validate_private_file(&path)?;
        let bytes = fs::read(&path).map_err(|error| io_error("read daemon metadata", error))?;
        let info: DaemonInfo = serde_json::from_slice(&bytes)
            .map_err(|error| Error::new("daemon_metadata", error.to_string()))?;
        validate_daemon_info(&info)?;
        Ok(Some(info))
    }

    pub(crate) fn check_lock(&self, lock: &DaemonLock) -> Result<()> {
        if lock.root == self.path {
            Ok(())
        } else {
            Err(Error::new(
                "invalid_daemon_lock",
                "daemon lock belongs to another data directory",
            ))
        }
    }

    /// A starting daemon clears the previous Owner stop.
    pub(crate) fn clear_owner_stop(&self, lock: &DaemonLock) -> Result<()> {
        self.check_lock(lock)?;
        match fs::remove_file(self.path.join(OWNER_STOP_FILE)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                Err(io_error("clear owner stop marker", error))
            }
            _ => Ok(()),
        }
    }

    /// Only the daemon holding this root's lock may create its private log directory.
    pub(crate) fn daemon_log_directory(&self, lock: &DaemonLock) -> Result<PathBuf> {
        self.check_lock(lock)?;
        validate_private_root(&self.path)?;
        let directory = self.path.join("logs");
        ensure_private_root(&directory)?;
        validate_private_root(&directory)?;
        Ok(directory)
    }
}

fn unsafe_data_dir_error(path: &Path, mut error: Error) -> Error {
    if repairable_data_dir_acl(&error) {
        return error;
    }
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or("Eliot");
    let remedy = match fresh_data_dir(path, &format!("{name}-{}", ulid::Ulid::new())) {
        Ok(fresh_path) => {
            // PowerShell single-quoted literals double embedded apostrophes.
            let command_path = fresh_path.to_string_lossy().replace('\'', "''");
            format!(
                "Create a fresh private directory with `swarm --data-dir '{command_path}' daemon` (the desktop offers the same remedy)"
            )
        }
        Err(lookup) => format!(
            "Use --data-dir or ELIOT_HOME with a fresh private directory outside AppData ({})",
            lookup.message
        ),
    };
    *error.message = format!(
        "the selected data directory is unsafe and was not changed: {}. {remedy}",
        error.message
    );
    error
}

/// Record, in the serving daemon's validated root, that the Owner asked it to
/// stop (`daemon.shutdown`, drain or force). Written while the daemon still
/// serves, so a client that finds it gone also finds the marker.
pub(crate) fn mark_owner_stop(root: &Path) -> Result<()> {
    replace_file_atomically(root, OWNER_STOP_FILE, b"owner-stop\n", true)
}

/// Whether this root's daemon was last stopped by its Owner and has not
/// started since. A desktop does not restart such a daemon on its own.
pub fn owner_stopped(root: &Path) -> bool {
    DataDir::open_existing(root).is_ok_and(|root| root.path().join(OWNER_STOP_FILE).is_file())
}

/// Persist a user-selected private data root so CLI and desktop launches share it.
/// The pointer lives outside the data root, allowing it to redirect away from an
/// unsafe default without changing that directory.
pub fn persist_selected_root(path: &Path) -> Result<()> {
    persist_selected_root_at(path, &selected_root_pointer_dir()?)
}

fn persist_selected_root_at(path: &Path, pointer_dir: &Path) -> Result<()> {
    let selected = DataDir::open_existing(path)?;
    refuse_unverified_write(pointer_dir)?;
    ensure_private_root(pointer_dir)?;
    validate_private_root(pointer_dir)?;
    let root = selected.path().to_str().ok_or_else(|| {
        Error::new(
            "invalid_data_dir_selection",
            "selected data directory path is not valid UTF-8",
        )
    })?;
    replace_file_atomically(pointer_dir, "selected-data-dir", root.as_bytes(), true)
}

/// Resolve the durable root selection, if the user has made one.
fn resolve_selected_root() -> Result<Option<PathBuf>> {
    resolve_selected_root_at(&selected_root_pointer_dir()?)
}

fn resolve_selected_root_at(pointer_dir: &Path) -> Result<Option<PathBuf>> {
    match fs::symlink_metadata(pointer_dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error("inspect selected-root directory", error)),
        Ok(_) => validate_private_root(pointer_dir)?,
    }
    let pointer = pointer_dir.join("selected-data-dir");
    match fs::symlink_metadata(&pointer) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(io_error("inspect selected-root pointer", error)),
        Ok(_) => {
            validate_private_file(&pointer)?;
            let bytes = read_private_bytes(&pointer, MAX_SELECTED_ROOT_BYTES).map_err(|_| {
                Error::new(
                    "invalid_data_dir_selection",
                    "selected-root pointer is unsafe or exceeds its size limit",
                )
            })?;
            let text = std::str::from_utf8(&bytes).map_err(|_| {
                Error::new(
                    "invalid_data_dir_selection",
                    "selected-root pointer is not UTF-8",
                )
            })?;
            let path = PathBuf::from(text);
            if !path.is_absolute() || text.contains(['\n', '\r', '\0']) {
                return Err(Error::new(
                    "invalid_data_dir_selection",
                    "selected-root pointer is not an absolute path",
                ));
            }
            if let Err(error) = DataDir::open_existing(&path)
                && !repairable_data_dir_acl(&error)
            {
                return Err(error);
            }
            Ok(Some(path))
        }
    }
}

/// Resolve the data root shared by CLI and desktop startup. Explicit arguments
/// and `ELIOT_HOME` take precedence over the durable user selection and default.
pub fn resolve_data_dir(explicit: Option<&Path>) -> Result<PathBuf> {
    let env_home = std::env::var_os("ELIOT_HOME").filter(|value| !value.is_empty());
    if explicit.is_none()
        && env_home.is_none()
        && let Some(scope) = std::env::var_os(crate::daemon::AGENT_DATA_SCOPE_ENV)
    {
        return resolve_agent_data_dir(&scope);
    }
    resolve_data_dir_with(
        explicit,
        env_home.as_deref(),
        resolve_selected_root,
        default_data_dir,
    )
}

pub(crate) fn write_agent_root_locator(artifact_root: &Path, data_root: &Path) -> Result<()> {
    let root = data_root
        .to_str()
        .filter(|root| root.len() <= MAX_SELECTED_ROOT_BYTES)
        .ok_or_else(|| unavailable("Agent daemon directory cannot be recorded"))?;
    replace_file_atomically(artifact_root, AGENT_ROOT_LOCATOR, root.as_bytes(), true)
}

fn resolve_agent_data_dir(scope: &std::ffi::OsStr) -> Result<PathBuf> {
    let invalid = || {
        unavailable(
            "Agent daemon directory binding is unavailable; supply --data-dir or use managed Swarm MCP",
        )
    };
    let root = std::env::var_os("ELIOT_ARTIFACT_ROOT")
        .map(PathBuf::from)
        .filter(|root| root.is_absolute())
        .ok_or_else(invalid)?;
    let bytes = read_private_bytes(&root.join(AGENT_ROOT_LOCATOR), MAX_SELECTED_ROOT_BYTES)
        .map_err(|_| invalid())?;
    let path = std::str::from_utf8(&bytes)
        .ok()
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or_else(invalid)?;
    if scope != std::ffi::OsStr::new(&crate::daemon::identity_data_scope(&path)) {
        return Err(invalid());
    }
    Ok(path)
}

fn resolve_data_dir_with(
    explicit: Option<&Path>,
    env_home: Option<&std::ffi::OsStr>,
    selected: impl FnOnce() -> Result<Option<PathBuf>>,
    default: impl FnOnce() -> Result<PathBuf>,
) -> Result<PathBuf> {
    if let Some(path) = explicit {
        return absolute_path(path);
    }
    if let Some(path) = env_home {
        return absolute_path(Path::new(path));
    }
    if let Some(path) = selected()? {
        return absolute_path(&path);
    }
    default()
}

/// Every daemon root this process could resolve as its own: the resolved
/// root, `ELIOT_HOME`, the durable selection and the default, from the
/// environment and from the account's fixed profile location alike.
pub(crate) fn protected_daemon_roots() -> Vec<PathBuf> {
    let mut roots = Vec::new();
    roots.extend(resolve_data_dir(None).ok());
    roots.extend(
        std::env::var_os("ELIOT_HOME")
            .filter(|value| !value.is_empty())
            .map(PathBuf::from),
    );
    roots.extend(default_data_dir().ok());
    roots.extend(
        selected_root_pointer_dir()
            .ok()
            .and_then(|dir| protected_selection(&dir)),
    );
    #[cfg(windows)]
    if let Ok(local) = super::windows::account_local_app_data() {
        roots.push(local.join("Eliot"));
        roots.extend(protected_selection(&local.join("Eliot-bootstrap")));
    }
    #[cfg(unix)]
    if let Ok(home) = super::unix::account_home() {
        roots.push(home.join(".local").join("share").join("eliot"));
        roots.extend(protected_selection(
            &home.join(".config").join("eliot-bootstrap"),
        ));
    }
    roots
}

/// The selected root named by a pointer, read without the private-file
/// checks that gate using it: an unsafe pointer must never reduce protection.
fn protected_selection(pointer_dir: &Path) -> Option<PathBuf> {
    let pointer = pointer_dir.join("selected-data-dir");
    let metadata = fs::symlink_metadata(&pointer).ok()?;
    if !metadata.is_file() || metadata.len() > MAX_SELECTED_ROOT_BYTES as u64 {
        return None;
    }
    let text = String::from_utf8(fs::read(&pointer).ok()?).ok()?;
    let path = PathBuf::from(text.trim());
    path.is_absolute().then_some(path)
}

pub(crate) fn default_data_dir() -> Result<PathBuf> {
    #[cfg(windows)]
    let path = std::env::var_os("LOCALAPPDATA")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .map(|path| path.join("Eliot"));
    #[cfg(unix)]
    let path = {
        let xdg = std::env::var_os("XDG_DATA_HOME").filter(|value| !value.is_empty());
        match xdg.map(PathBuf::from) {
            Some(path) if path.is_absolute() => Some(path.join("eliot")),
            Some(_) => {
                return Err(Error::new(
                    "data_dir_unavailable",
                    "XDG_DATA_HOME must be absolute",
                ));
            }
            None => std::env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
                .or_else(|| crate::platform::unix::account_home().ok())
                .map(|path| path.join(".local").join("share").join("eliot")),
        }
    };
    #[cfg(not(any(windows, unix)))]
    let path: Option<PathBuf> = None;
    path.map(|path| absolute_path(&path))
        .transpose()?
        .ok_or_else(|| {
            unavailable("cannot determine the data directory; set --data-dir or ELIOT_HOME")
        })
}

fn selected_root_pointer_dir() -> Result<PathBuf> {
    #[cfg(windows)]
    let base = std::env::var_os("LOCALAPPDATA")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| Error::new("data_dir_unavailable", "LOCALAPPDATA is not set"))?;
    #[cfg(unix)]
    let base = {
        let configured = std::env::var_os("XDG_CONFIG_HOME").filter(|value| !value.is_empty());
        let home = std::env::var_os("HOME").filter(|value| !value.is_empty());
        match configured.map(PathBuf::from) {
            Some(path) if path.is_absolute() => path,
            Some(_) => {
                return Err(Error::new(
                    "data_dir_unavailable",
                    "XDG_CONFIG_HOME must be absolute",
                ));
            }
            None => match home {
                Some(home) => PathBuf::from(home),
                None => crate::platform::unix::account_home()?,
            }
            .join(".config"),
        }
    };
    #[cfg(not(any(windows, unix)))]
    let base = return Err(Error::new(
        "platform_unsupported",
        "selected data roots are unsupported on this platform",
    ));
    #[cfg(windows)]
    let dirname = "Eliot-bootstrap";
    #[cfg(unix)]
    let dirname = "eliot-bootstrap";
    Ok(base.join(dirname))
}

/// Create or validate a private data directory before an explicit first use.
///
/// This is the safe remedy for an unsafe default root: callers must pass the
/// user's chosen fresh path. It does not repair, inspect, or copy an unsafe
/// existing root.
pub(crate) fn ensure_private_data_dir(path: impl AsRef<Path>) -> Result<PathBuf> {
    let data_dir = DataDir::open(path)?;
    Ok(data_dir.path().to_path_buf())
}

/// Creation uses the same TokenUser/protected-DACL path as owner.token on Windows.
/// Existing files must already be private; never take ownership or follow a link.
pub(crate) fn open_private_log_file(path: &Path) -> Result<File> {
    let parent = path
        .parent()
        .ok_or_else(|| Error::new("invalid_log_path", "log file has no private parent"))?;
    validate_private_root(parent)?;
    match create_new_private_file(path) {
        Ok(file) => drop(file),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(io_error("create private daemon log", error)),
    }
    validate_private_file(path)?;
    #[cfg(unix)]
    let mut options = private_file_options();
    #[cfg(not(unix))]
    let mut options = OpenOptions::new();
    let mut file = options
        .read(true)
        .write(true)
        .open(path)
        .map_err(|error| io_error("open private daemon log", error))?;
    validate_private_file(path)?;
    file.seek(SeekFrom::End(0))
        .map_err(|error| io_error("seek private daemon log", error))?;
    Ok(file)
}

/// The caller closes its log handle first, including on Windows. Replacement is
/// confined to the same validated private directory and an owned regular backup.
pub(crate) fn rotate_private_log_file(path: &Path, backup: &Path) -> Result<File> {
    let parent = path
        .parent()
        .filter(|parent| Some(*parent) == backup.parent() && path != backup)
        .ok_or_else(|| {
            Error::new(
                "invalid_log_path",
                "log rotation must stay in one directory",
            )
        })?;
    validate_private_root(parent)?;
    validate_private_file(path)?;
    match fs::symlink_metadata(backup) {
        Ok(_) => validate_private_file(backup)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_error("inspect daemon log backup", error)),
    }
    replace_file(path, backup)?;
    let file = open_private_log_file(path)?;
    sync_directory(parent)?;
    Ok(file)
}

fn absolute_path(path: &Path) -> Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|error| io_error("resolve data directory", error))?
            .join(path)
    };
    if absolute
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(Error::new(
            "invalid_data_dir",
            "data directory paths may not contain parent traversal",
        ));
    }
    Ok(absolute)
}

fn load_or_create_owner_token(root: &Path) -> Result<String> {
    let path = root.join(OWNER_TOKEN_FILE);
    let token = format!("{}{}", ulid::Ulid::new(), ulid::Ulid::new());
    match create_new_private_file(&path) {
        Ok(mut file) => {
            if let Err(error) = ensure_private_file(&path) {
                let _ = fs::remove_file(&path);
                return Err(error);
            }
            if let Err(error) = file
                .write_all(token.as_bytes())
                .and_then(|()| file.sync_all())
            {
                let _ = fs::remove_file(&path);
                return Err(io_error("initialize owner token", error));
            }
            Ok(token)
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            read_existing_owner_token(root)
        }
        Err(error) => Err(io_error("create owner token", error)),
    }
}

pub(crate) fn read_existing_owner_token(root: &Path) -> Result<String> {
    let path = root.join(OWNER_TOKEN_FILE);
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(unavailable("owner.token does not exist"));
        }
        Err(error) => return Err(io_error("inspect owner token", error)),
        Ok(_) => {}
    }
    validate_private_file(&path)?;
    let token = fs::read_to_string(&path).map_err(|error| io_error("read owner token", error))?;
    validate_owner_token(&token)?;
    Ok(token)
}

fn validate_owner_token(token: &str) -> Result<()> {
    if !(32..=128).contains(&token.len())
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.')
    {
        return Err(Error::new(
            "invalid_owner_token",
            "owner.token is malformed",
        ));
    }
    Ok(())
}

fn validate_daemon_info(info: &DaemonInfo) -> Result<()> {
    if info.pid == 0 {
        return Err(Error::new("daemon_metadata", "daemon PID must be positive"));
    }
    validate_text("boot_id", &info.boot_id, 256)?;
    validate_text("process_birth", &info.process_birth, 256)?;
    validate_text("endpoint", &info.endpoint, 4096)?;
    validate_text("diagnostic_version", &info.diagnostic_version, 128)
}

fn validate_text(field: &str, value: &str, max_bytes: usize) -> Result<()> {
    if value.is_empty() || value.len() > max_bytes || value.chars().any(char::is_control) {
        return Err(Error::new(
            "invalid_daemon_metadata",
            format!("{field} is empty or outside its supported boundary"),
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn private_file_options() -> OpenOptions {
    use std::os::unix::fs::OpenOptionsExt;

    let mut options = OpenOptions::new();
    options
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
    options
}

pub(crate) fn create_new_private_file(path: &Path) -> std::io::Result<File> {
    #[cfg(windows)]
    {
        super::windows::create_private_file_new(path)
    }
    #[cfg(unix)]
    {
        let mut options = private_file_options();
        options.write(true).create_new(true);
        options.open(path)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "private files are unsupported on this platform",
        ))
    }
}

fn open_or_create_lock_file(path: &Path) -> Result<File> {
    #[cfg(windows)]
    {
        match create_new_private_file(path) {
            Ok(file) => Ok(file),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                validate_private_file(path)?;
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(path)
                    .map_err(|error| io_error("open daemon lock", error))?;
                validate_private_file(path)?;
                Ok(file)
            }
            Err(error) => Err(io_error("create daemon lock", error)),
        }
    }
    #[cfg(unix)]
    {
        let mut options = private_file_options();
        options.create(true).read(true).write(true);
        options
            .open(path)
            .map_err(|error| io_error("open daemon lock", error))
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(Error::new(
            "platform_unsupported",
            "daemon locks are unsupported on this platform",
        ))
    }
}

/// Refuse a directory Windows definitely redirects for this process; see the
/// packaged-process rule in `docs/spec/configuration.md`.
pub(crate) fn refuse_package_redirected(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        super::windows::refuse_package_redirected(path)
    }
    #[cfg(not(windows))]
    {
        let _ = path;
        Ok(())
    }
}

/// Refuse new state at a location that is redirected for this process or whose
/// redirection cannot be determined; see the same rule.
pub(crate) fn refuse_unverified_write(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        super::windows::refuse_unverified_write(path)
    }
    #[cfg(not(windows))]
    {
        let _ = path;
        Ok(())
    }
}

/// Where a new private data directory named `name` goes: beside `current`, or
/// in the account profile when Windows would redirect that location for this
/// process, so a remedy never names a directory the process must refuse. A
/// failed profile lookup is an error, never a fallback to `current`'s folder.
pub(crate) fn fresh_data_dir(current: &Path, name: &str) -> Result<PathBuf> {
    #[cfg(windows)]
    if refuse_unverified_write(current).is_err() {
        return super::windows::account_profile().map(|profile| profile.join(name));
    }
    Ok(current.with_file_name(name))
}

/// Check the former AppData stand registry before trusting a record in it. A
/// packaged process may read it, so this does not apply the redirection refusal.
pub(crate) fn validate_former_registry(path: &Path) -> Result<()> {
    validate_private_root(path)
}

pub(crate) fn ensure_private_root(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        super::windows::ensure_private_root(path)
    }
    #[cfg(unix)]
    {
        super::unix::ensure_private_root(path)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(Error::new(
            "platform_unsupported",
            "private data-directory permissions are unsupported on this platform",
        ))
    }
}

pub(crate) fn ensure_private_file(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        super::windows::ensure_private_file(path)
    }
    #[cfg(unix)]
    {
        super::unix::ensure_private_file(path)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(Error::new(
            "platform_unsupported",
            "private file permissions are unsupported on this platform",
        ))
    }
}

fn validate_private_root(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        super::windows::validate_private_root(path)
    }
    #[cfg(unix)]
    {
        super::unix::validate_private_root(path)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(Error::new(
            "platform_unsupported",
            "private data-directory validation is unsupported on this platform",
        ))
    }
}

/// Atomically replace one private file directly under a private data
/// directory (used for `config.toml` profile saves). See
/// [`replace_file_atomically`].
pub(crate) fn replace_private_file(dir: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    replace_file_atomically(dir, name, bytes, true)
}

/// Clear daemon-owned MCP startup leftovers under the lock and before any
/// new tunnel or plugin can publish its configuration.
pub(crate) fn remove_abandoned_mcp_temps(data: &DataDir, lock: &DaemonLock) -> Result<()> {
    if lock.root != data.path {
        return Err(Error::new(
            "invalid",
            "daemon lock belongs to another data directory",
        ));
    }
    let root =
        fs::canonicalize(data.path()).map_err(|error| io_error("resolve data directory", error))?;
    for entry in fs::read_dir(&root).map_err(|error| io_error("read data directory", error))? {
        let entry = entry.map_err(|error| io_error("read data directory entry", error))?;
        let name = entry.file_name();
        let is_tunnel_config = name
            .to_str()
            .and_then(|name| name.strip_prefix(".cloud-mcp-")?.strip_suffix(".yml"))
            .is_some_and(|id| ulid::Ulid::from_string(id).is_ok());
        if is_tunnel_config
            && entry
                .file_type()
                .map_err(|error| io_error("inspect abandoned Cloud MCP config", error))?
                .is_file()
        {
            match fs::remove_file(entry.path()) {
                Ok(()) => (),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => return Err(io_error("remove abandoned Cloud MCP config", error)),
            }
        }
    }
    let plugins = root.join("plugins");
    let metadata = match fs::symlink_metadata(&plugins) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(io_error("inspect plugin directory", error)),
    };
    if !metadata.is_dir() || fs::canonicalize(&plugins).ok().as_ref() != Some(&plugins) {
        return Err(Error::new("not_allowed", "plugin directory was redirected"));
    }
    let entries =
        fs::read_dir(&plugins).map_err(|error| io_error("read plugin directory", error))?;
    let prefixes: Vec<_> = eliot_core::api::HarnessCapabilities::declarations()
        .iter()
        .filter_map(|(_, caps)| caps.prepared_mcp_config)
        .map(|layout| format!(".{}.", layout.file))
        .collect();
    for entry in entries {
        let entry = entry.map_err(|error| io_error("read plugin instance", error))?;
        let name = entry.file_name();
        if !name.to_str().is_some_and(is_plugin_instance_name)
            || !entry.file_type().is_ok_and(|kind| kind.is_dir())
        {
            continue;
        }
        let instance = plugins.join(&name);
        if fs::canonicalize(&instance).ok().as_ref() != Some(&instance) {
            continue;
        }
        for file in
            fs::read_dir(&instance).map_err(|error| io_error("read plugin instance", error))?
        {
            let file = file.map_err(|error| io_error("read plugin instance entry", error))?;
            let name = file.file_name();
            let is_mcp_temp = name.to_str().is_some_and(|name| {
                prefixes.iter().any(|prefix| {
                    name.strip_prefix(prefix)
                        .and_then(|id| id.strip_suffix(".tmp"))
                        .is_some_and(|id| ulid::Ulid::from_string(id).is_ok())
                })
            });
            if is_mcp_temp && file.file_type().is_ok_and(|kind| kind.is_file()) {
                match fs::remove_file(file.path()) {
                    Ok(()) => (),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                    Err(error) => {
                        return Err(io_error("remove abandoned MCP temporary file", error));
                    }
                }
            }
        }
    }
    Ok(())
}

fn is_plugin_instance_name(name: &str) -> bool {
    let Some((subject, suffix)) = name.rsplit_once('-') else {
        return false;
    };
    let Some((agent, generation)) = subject.rsplit_once("-g") else {
        return false;
    };
    !agent.is_empty()
        && agent
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        && generation.bytes().all(|c| c.is_ascii_digit())
        && generation.parse::<i64>().is_ok_and(|n| n > 0)
        && ulid::Ulid::from_string(suffix).is_ok()
}

/// Atomically replace one existing-or-new file directly under `dir`: a new
/// temporary file in the same directory is written and synced, then renamed
/// over the target. With `private`, both files must stay current-user-only
/// (data-directory files); without it the new file takes the directory's
/// inherited permissions (a registered project checkout). On failure before
/// the rename the previous file is untouched and the temporary is removed;
/// a failure after the rename is `unknown`, never "unchanged".
pub(crate) fn replace_file_atomically(
    dir: &Path,
    name: &str,
    bytes: &[u8],
    private: bool,
) -> Result<()> {
    validate_text("file name", name, 255)?;
    if name.contains(['/', '\\', ':']) || name.starts_with('.') {
        return Err(Error::new(
            "invalid",
            "replaced file name must be a plain file name",
        ));
    }
    #[cfg(any(windows, unix))]
    {
        let target = dir.join(name);
        match fs::symlink_metadata(&target) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(Error::new(
                    "not_allowed",
                    "replaced file must not be a link",
                ));
            }
            Ok(_) if private => validate_private_file(&target)?,
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io_error("inspect replaced file", error)),
        }
        let temporary = dir.join(format!(".{name}.{}.tmp", ulid::Ulid::new()));
        let mut temporary_created = false;
        let result = (|| {
            let mut file = if private {
                create_new_private_file(&temporary)
            } else {
                fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&temporary)
            }
            .map_err(|error| io_error("create temporary file", error))?;
            temporary_created = true;
            if private {
                ensure_private_file(&temporary)?;
            }
            file.write_all(bytes)
                .map_err(|error| io_error("write temporary file", error))?;
            file.sync_all()
                .map_err(|error| io_error("sync temporary file", error))?;
            drop(file);
            replace_file(&temporary, &target)?;
            let after = if private {
                validate_private_file(&target)
            } else {
                Ok(())
            };
            after.and_then(|()| sync_directory(dir)).map_err(|error| {
                Error::new(
                    "unknown",
                    format!("{name} was replaced, then {}", error.message),
                )
            })
        })();
        if result.is_err() && temporary_created {
            let _ = fs::remove_file(&temporary);
        }
        result
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = (dir, bytes, private);
        Err(Error::new(
            "platform_unsupported",
            "atomic file replacement is unsupported on this platform",
        ))
    }
}

pub(crate) fn validate_private_file(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        super::windows::validate_private_file(path)
    }
    #[cfg(unix)]
    {
        super::unix::validate_private_file(path)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(Error::new(
            "platform_unsupported",
            "private file validation is unsupported on this platform",
        ))
    }
}

/// Small private immutable inference artifacts. Callers supply only daemon-owned
/// names; existing links, nonregular files and oversized content fail closed.
pub(crate) fn read_private_bytes(path: &Path, max: usize) -> Result<Vec<u8>> {
    use std::io::Read;
    validate_private_file(path)?;
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
        options.share_mode(windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ);
    }
    let file = options
        .open(path)
        .map_err(|e| io_error("open private inference file", e))?;
    let metadata = file
        .metadata()
        .map_err(|e| io_error("inspect private inference file", e))?;
    if !metadata.is_file() || super::is_reparse_point(&metadata) || metadata.len() > max as u64 {
        return Err(Error::new(
            "source_integrity",
            "invalid private inference artifact",
        ));
    }
    let mut bytes = Vec::new();
    file.take(max as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| io_error("read private inference file", e))?;
    if bytes.len() > max {
        return Err(Error::new(
            "source_integrity",
            "private inference artifact exceeds bound",
        ));
    }
    Ok(bytes)
}

pub(crate) fn replace_file(source: &Path, target: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        super::windows::replace_file(source, target)
    }
    #[cfg(unix)]
    {
        fs::rename(source, target).map_err(|error| io_error("replace daemon metadata", error))
    }
}

pub(crate) fn sync_directory(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        File::open(path)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| io_error("sync data directory", error))
    }
    #[cfg(windows)]
    {
        let _ = path;
        Ok(())
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Ok(())
    }
}

fn unavailable(message: &str) -> Error {
    Error::new("data_dir_unavailable", message)
}
