use super::{io_error, is_reparse_point};
use crate::common::now_ms;
#[cfg(windows)]
use eliot_client::data_dir::check_acl_repair_target;
use eliot_client::data_dir::{
    AGENT_ROOT_LOCATOR, DAEMON_INFO_FILE, DATA_DIR_ACL_UNREPAIRABLE_LOCATION,
    DATA_DIR_OWNER_LOCATION, OWNER_STOP_FILE, OWNER_TOKEN_FILE, SUPERVISOR_IMAGE, absolute_path,
    default_data_dir, read_existing_owner_token, read_only_stand_exists, refuse_package_redirected,
    refuse_unverified_write, repairable_data_dir_acl, selected_root_pointer_dir, unavailable,
    unsafe_data_dir_error, validate_private_root, validate_text,
};
pub(crate) use eliot_client::data_dir::{read_private_bytes, validate_private_file};
use eliot_client::{DaemonInfo, ForeignDataDirAce, resolve_data_dir};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use serde::{Deserialize, Serialize};

use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

pub(crate) use eliot_store::MAX_CONFIG_BYTES;

pub fn lock_transition(path: &Path) -> Result<OperatorLock> {
    DataDir::open_existing(path)?.acquire_operator_lock(true)
}

// Serialize entry only. An updater keeps its place while the current removal
// finishes. Retention never queues and drops this guard before doing any work.
// The original operator lock still excludes startup, stands and older releases.
pub(crate) fn transition_entry(root: &DataDir) -> Result<OperatorLock> {
    #[cfg(windows)]
    {
        let path = fs::canonicalize(root.path())
            .map_err(|error| io_error("resolve operator data root", error))?;
        let hash = eliot_core::api::inference::sha256_hex(
            path.to_string_lossy().to_lowercase().as_bytes(),
        );
        eliot_client::platform::windows::try_acquire_global_event(&format!(
            r"Global\EliotSwarmOperatorEntry.{hash}"
        ))?
        .ok_or_else(|| Error::new(ErrorCode::OperatorBusy, "operator transition is pending"))
    }
    #[cfg(not(windows))]
    {
        // Advisory directory lock, independent of operator.lock. No stale
        // waiter file to clean up after process exit or stand removal.
        let directory =
            File::open(root.path()).map_err(|error| io_error("open operator data root", error))?;
        eliot_client::data_dir::lock_operator_file(directory, true)
    }
}

pub(crate) fn lock_retention(path: &Path) -> Result<OperatorLock> {
    let root = DataDir::open_existing(path)?;
    let _entry = transition_entry(&root)?;
    root.acquire_operator_lock(true)
}

pub async fn lock_update_transition(path: &Path) -> Result<OperatorLock> {
    use tokio::time::{Instant, sleep_until};

    async fn acquire(
        deadline: Instant,
        attempt: impl Fn() -> Result<OperatorLock>,
    ) -> Result<OperatorLock> {
        loop {
            match attempt() {
                Err(error)
                    if error.code == ErrorCode::OperatorBusy && Instant::now() < deadline =>
                {
                    // Older daemons leave only short gaps between removals.
                    sleep_until(deadline.min(Instant::now() + Duration::from_millis(10))).await;
                }
                result => return result,
            }
        }
    }

    let root = DataDir::open_existing(path)?;
    let deadline = Instant::now() + eliot_client::startup::STARTUP_WAIT;
    let _entry = acquire(deadline, || transition_entry(&root)).await?;
    acquire(deadline, || lock_transition(path)).await
}

/// Hold the Windows fence across removal even after daemon.lock is closed.
pub struct StandRemovalLock {
    path: PathBuf,
    #[cfg(windows)]
    _start_removal: OperatorLock,
}

impl StandRemovalLock {
    pub fn lock_offline(&self) -> Result<DaemonLock> {
        DataDir::open_existing(&self.path)?.acquire_daemon_lock()
    }
}

pub fn lock_stand_removal(path: &Path) -> Result<StandRemovalLock> {
    Ok(StandRemovalLock {
        path: path.to_owned(),
        #[cfg(windows)]
        _start_removal: crate::platform::windows::acquire_start_removal_event(path)?,
    })
}

pub fn create_stand_root(path: &Path) -> Result<()> {
    eliot_client::data_dir::refuse_unverified_write(path)?;
    #[cfg(windows)]
    {
        if !crate::platform::windows::create_private_directory(path)? {
            return Err(Error::new(
                ErrorCode::StandExists,
                "stand root must be a fresh directory",
            ));
        }
        Ok(())
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .map_err(|error| {
                Error::new(
                    ErrorCode::PlatformIo,
                    format!("create private stand: {error}"),
                )
            })
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(Error::new(
            ErrorCode::PlatformUnsupported,
            "private stands are unsupported on this platform",
        ))
    }
}

pub fn check_directory_chain(path: &Path) -> Result<()> {
    if path.components().any(|part| part == Component::ParentDir) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "stand path must not contain a parent-directory component",
        ));
    }
    for ancestor in path
        .ancestors()
        .filter(|ancestor| !ancestor.as_os_str().is_empty())
    {
        let metadata = fs::symlink_metadata(ancestor).map_err(|error| {
            Error::new(
                if error.kind() == std::io::ErrorKind::NotFound {
                    ErrorCode::NotFound
                } else {
                    ErrorCode::PlatformIo
                },
                format!("inspect stand directory: {error}"),
            )
        })?;
        if !metadata.is_dir() || is_reparse_point(&metadata) || metadata.file_type().is_symlink() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "stand path must name a directory without symbolic links or reparse points",
            ));
        }
    }
    Ok(())
}

pub fn validate_stand_directory(path: &Path) -> Result<()> {
    DataDir::open_existing(path)?;
    Ok(())
}

pub fn write_stand_record(path: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    DataDir::open_existing(path)?;
    crate::platform::data_dir::replace_file_atomically(path, name, bytes, true)
}

pub(crate) fn unrepairable_root_acl(error: &Error) -> bool {
    matches!(
        error.failure_where.as_deref(),
        Some(DATA_DIR_OWNER_LOCATION | DATA_DIR_ACL_UNREPAIRABLE_LOCATION)
    )
}

pub fn repair_startup_data_root(path: &Path) -> Result<Vec<ForeignDataDirAce>> {
    // DataDir::open handles a new root and reports any other refusal.
    #[cfg(windows)]
    if let Err(error) = DataDir::open_existing(path)
        && repairable_data_dir_acl(&error)
    {
        check_acl_repair_target(path, error)?;
        return repair_data_root(path);
    }
    let _ = path;
    Ok(Vec::new())
}

pub(crate) fn repair_live_data_root(path: &Path) -> Result<Vec<ForeignDataDirAce>> {
    match validate_private_root(path) {
        Ok(()) => Ok(Vec::new()),
        Err(error) if repairable_data_dir_acl(&error) => repair_data_root(path),
        Err(error) if error.code == ErrorCode::UnsafeDataDir && error.failure_where.is_none() => {
            Err(error.with_where(DATA_DIR_ACL_UNREPAIRABLE_LOCATION))
        }
        Err(error) => Err(error),
    }
}

fn repair_data_root(path: &Path) -> Result<Vec<ForeignDataDirAce>> {
    let checked = validate_existing_file(&path.join(OWNER_TOKEN_FILE), validate_private_file)
        .and_then(|()| validate_existing_file(&path.join(DAEMON_LOCK_FILE), validate_private_file));
    #[cfg(windows)]
    let checked = checked.and_then(|()| {
        validate_store_files_with(path, super::windows::validate_store_file_before_root_repair)
    });
    checked.map_err(|error| {
        if matches!(
            error.code,
            ErrorCode::UnsafePrivateFile | ErrorCode::UnsafeDataDir
        ) {
            error.with_where(DATA_DIR_ACL_UNREPAIRABLE_LOCATION)
        } else {
            error
        }
    })?;
    let removed = repair_managed_dir_acl(path)?;
    // A repaired parent won't trigger another pass over the files.
    validate_store_files(path)
        .map_err(|error| error.with_where(DATA_DIR_ACL_UNREPAIRABLE_LOCATION))?;
    Ok(removed)
}

/// Strict check before opening SQLite and after repairing its parent.
pub(crate) fn validate_store_files(root: &Path) -> Result<()> {
    #[cfg(windows)]
    validate_store_files_with(root, super::windows::validate_store_file)?;
    let _ = root;
    Ok(())
}

#[cfg(windows)]
fn validate_store_files_with(root: &Path, validate: fn(&Path) -> Result<()>) -> Result<()> {
    for name in [
        "eliot.db",
        "eliot.db-wal",
        "eliot.db-shm",
        "eliot.db-journal",
    ] {
        validate_existing_file(&root.join(name), validate)?;
    }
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

const DAEMON_LOCK_FILE: &str = "daemon.lock";
const MAX_SELECTED_ROOT_BYTES: usize = 32 * 1024;

pub(crate) const NEW_STORE_RETENTION_CONFIG: &str = "
[daemon.retention]
events_days = 30
processes_seconds = 86400
commands_days = 90
mail_days = 90

[automation]
auto_cleanup = true
";

/// Private local state used by the daemon and offline operators.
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

impl DataDir {
    pub(crate) fn initialize_retention_config(&self, lock: &DaemonLock) -> Result<()> {
        if lock.root != self.path {
            return Err(Error::new(
                ErrorCode::Invalid,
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
            .join(format!(".config.toml.{}.tmp", ulid::Ulid::generate()));
        let mut file = create_new_private_file(&temporary)
            .map_err(|error| io_error("create retention configuration", error))?;
        let result = (|| {
            file.write_all(NEW_STORE_RETENTION_CONFIG.as_bytes())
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
    /// The serving root keeps one spelling on every platform: the verbatim
    /// `\\?\` form on Windows, unchanged elsewhere. The logon entry and the
    /// updater pass the verbatim form while an ordinary command passes the
    /// plain form; every stored row and derived path below keeps this one.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = eliot_core::verbatim_path(&absolute_path(path.as_ref())?);
        refuse_package_redirected(&path)?;
        if read_only_stand_exists(&path)? {
            return Err(Error::new(
                ErrorCode::ReadOnlyStand,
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
            if error.code == ErrorCode::UnsafeDataDir {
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

    /// Validate an existing root before using server or offline operator APIs.
    /// The root keeps the same single spelling as [`DataDir::open`].
    pub fn open_existing(path: impl AsRef<Path>) -> Result<Self> {
        let existing = eliot_client::DataDir::open_existing(path)?;
        let root = existing.into_path();
        Ok(Self {
            path: eliot_core::verbatim_path(&root),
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

    /// Only the supervisor holds this lock. The daemon lock still
    /// exclusively authorizes opening the Store.
    pub fn try_supervisor_lock(&self) -> Result<Option<File>> {
        let path = self.path.join(eliot_client::data_dir::SUPERVISOR_LOCK);
        let file = open_or_create_lock_file(&path)?;
        validate_private_file(&path)?;
        match file.try_lock() {
            Ok(()) => Ok(Some(file)),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(error)) => {
                Err(io_error("lock daemon supervisor", error))
            }
        }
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
                ErrorCode::DaemonAlreadyRunning,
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
        eliot_client::platform::windows::acquire_operator_event(&self.path)
    }

    #[cfg(not(windows))]
    pub(crate) fn acquire_operator_lock(&self, exclusive: bool) -> Result<OperatorLock> {
        let path = self.path.join("operator.lock");
        let file = open_or_create_lock_file(&path)?;
        ensure_private_file(&path)?;
        eliot_client::data_dir::lock_operator_file(file, exclusive)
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
                super::windows::legacy_host_boot_id().to_owned(),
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
                rpc_protocol: Some(eliot_core::rpc::DAEMON_RPC_PROTOCOL),
                supports_rpc_intent: true,
            };
            let bytes = serde_json::to_vec_pretty(&info)
                .map_err(|error| Error::new(ErrorCode::DaemonMetadata, error.to_string()))?;
            let target = self.path.join(DAEMON_INFO_FILE);
            match fs::symlink_metadata(&target) {
                Ok(_) => validate_private_file(&target)?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io_error("inspect daemon metadata", error)),
            }

            let temporary = self
                .path
                .join(format!(".daemon.json.{}.tmp", ulid::Ulid::generate()));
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
                ErrorCode::PlatformUnsupported,
                "daemon process identity is supported on Windows and Unix",
            ))
        }
    }

    pub(crate) fn check_lock(&self, lock: &DaemonLock) -> Result<()> {
        if lock.root == self.path {
            Ok(())
        } else {
            Err(Error::new(
                ErrorCode::InvalidDaemonLock,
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

/// Record, in the serving daemon's validated root, that the Owner asked it to
/// stop (`daemon.shutdown`, drain or force). Written while the daemon still
/// serves, so a client that finds it gone also finds the marker.
pub(crate) fn mark_owner_stop(root: &Path) -> Result<()> {
    replace_file_atomically(root, OWNER_STOP_FILE, b"owner-stop\n", true)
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
            ErrorCode::InvalidDataDirSelection,
            "selected data directory path is not valid UTF-8",
        )
    })?;
    replace_file_atomically(pointer_dir, "selected-data-dir", root.as_bytes(), true)
}

pub(crate) fn write_agent_root_locator(artifact_root: &Path, data_root: &Path) -> Result<()> {
    let root = data_root
        .to_str()
        .filter(|root| root.len() <= MAX_SELECTED_ROOT_BYTES)
        .ok_or_else(|| unavailable("Agent daemon directory cannot be recorded"))?;
    replace_file_atomically(artifact_root, AGENT_ROOT_LOCATOR, root.as_bytes(), true)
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
    if let Ok(local) = eliot_client::platform::windows::account_local_app_data() {
        roots.push(local.join("Eliot"));
        roots.extend(protected_selection(&local.join("Eliot-bootstrap")));
    }
    #[cfg(unix)]
    if let Ok(home) = eliot_client::platform::unix::account_home() {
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
        .ok_or_else(|| Error::new(ErrorCode::InvalidLogPath, "log file has no private parent"))?;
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
                ErrorCode::InvalidLogPath,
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

fn load_or_create_owner_token(root: &Path) -> Result<String> {
    let path = root.join(OWNER_TOKEN_FILE);
    let token = format!("{}{}", ulid::Ulid::generate(), ulid::Ulid::generate());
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
            ErrorCode::PlatformUnsupported,
            "daemon locks are unsupported on this platform",
        ))
    }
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
            ErrorCode::PlatformUnsupported,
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
            ErrorCode::PlatformUnsupported,
            "private file permissions are unsupported on this platform",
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
            ErrorCode::Invalid,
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
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "plugin directory was redirected",
        ));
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
            ErrorCode::Invalid,
            "replaced file name must be a plain file name",
        ));
    }
    #[cfg(any(windows, unix))]
    {
        let target = dir.join(name);
        match fs::symlink_metadata(&target) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "replaced file must not be a link",
                ));
            }
            Ok(_) if private => validate_private_file(&target)?,
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(io_error("inspect replaced file", error)),
        }
        let temporary = dir.join(format!(".{name}.{}.tmp", ulid::Ulid::generate()));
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
                    ErrorCode::Unknown,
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
            ErrorCode::PlatformUnsupported,
            "atomic file replacement is unsupported on this platform",
        ))
    }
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

pub(crate) const MAX_MARKERS_PER_CODE: usize = 64;
const MAX_RESTART_FAILURE_BYTES: usize = 512;
const RESTART_FAILURE_PREFIX: &str = "daemon.restart-exhausted-";

/// Marker directory under the data root. Private to the data directory,
/// like the daemon log.
pub fn crash_dir(data_root: &Path) -> PathBuf {
    data_root.join("crashes")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartManager {
    Systemd,
    WindowsTaskScheduler,
    ContainerSupervisor,
    Configuration,
    StoreSchema,
    Release,
    CrashLoop,
}

impl RestartManager {
    pub const RESTART: u8 = 75;
    pub const CONFIGURATION: u8 = 78;
    pub const STORE_SCHEMA: u8 = 79;
    pub const NESTED_JOB: u8 = 80;

    pub fn permanent(code: Option<i32>) -> Option<Self> {
        match u8::try_from(code?).ok()? {
            Self::CONFIGURATION => Some(Self::Configuration),
            Self::STORE_SCHEMA => Some(Self::StoreSchema),
            _ => None,
        }
    }

    pub fn report_once(self, root: &Path) -> Result<()> {
        self.report(root, None)
    }

    fn report(self, root: &Path, failure: Option<LaunchFailure>) -> Result<()> {
        validate_private_root(root)?;
        if restart_failures(root)?.iter().any(|f| f.manager == self) {
            return Ok(());
        }
        let dir = crash_dir(root);
        ensure_private_root(&dir)?;
        if restart_failure_ids(root)?.len() == MAX_MARKERS_PER_CODE {
            return Err(restart_evidence_error());
        }
        let id = ulid::Ulid::generate();
        let bytes = serde_json::to_vec(&RestartFailure {
            id: id.to_string(),
            manager: self,
            occurred_at: now_ms(),
            failure,
        })
        .map_err(|_| restart_evidence_error())?;
        replace_private_file(&dir, &restart_failure_name(id), &bytes)
    }

    pub fn input(self, root: &Path) -> [Option<std::time::SystemTime>; 3] {
        let stamp = |name| {
            fs::metadata(root.join(name))
                .and_then(|m| m.modified())
                .ok()
        };
        let (source, sidecar) = match self {
            Self::Configuration => (stamp("config.toml"), None),
            Self::StoreSchema => (stamp("eliot.db"), stamp("eliot.db-wal")),
            _ => (None, None),
        };
        [source, sidecar, stamp(SUPERVISOR_IMAGE)]
    }

    pub fn next_delay(
        root: &Path,
        delay: Duration,
        uptime: Duration,
        failure: Option<LaunchFailure>,
    ) -> Duration {
        let next = if uptime >= eliot_client::startup::STARTUP_WAIT {
            Duration::from_secs(1)
        } else {
            delay.saturating_add(Duration::from_secs(1))
        };
        // One notice per streak, even if a later start imports the marker.
        if next == Duration::from_secs(3)
            && let Err(error) = Self::CrashLoop.report(root, failure)
        {
            eprintln!("Cannot record repeated daemon failures: {error}");
        }
        next
    }

    fn reason(self) -> &'static str {
        match self {
            Self::Configuration => "Daemon startup rejected the configuration.",
            Self::StoreSchema => "The daemon cannot open this Store schema.",
            Self::Release => "The approved daemon image or update decision cannot be verified.",
            Self::CrashLoop => {
                "The daemon repeatedly failed to start or exited shortly after launch."
            }
            Self::Systemd => {
                "The user systemd manager rejected the Swarm daemon start (start-limit-hit)."
            }
            Self::WindowsTaskScheduler => {
                "The Windows scheduled action exhausted its Swarm daemon starts."
            }
            Self::ContainerSupervisor => {
                "The container supervisor exhausted its Swarm daemon starts."
            }
        }
    }

    pub fn recovery_action(self) -> &'static str {
        match self {
            Self::Configuration => "Correct config.toml using the daemon startup diagnostic.",
            Self::StoreSchema => "Install a compatible release or restore a verified Store backup.",
            Self::Release => {
                "Preserve the Store and update evidence; verify the release and reinstall daemon autostart."
            }
            Self::CrashLoop => {
                "Check the daemon log and crash evidence. The supervisor keeps retrying."
            }
            Self::Systemd => {
                "Review the Swarm user unit in the journal, correct the failure, then reset its failed state and start it."
            }
            Self::WindowsTaskScheduler => "Reinstall daemon autostart from the current release.",
            Self::ContainerSupervisor => {
                "Review the container logs, correct the failure, then start the container."
            }
        }
    }
}

/// Only typed causes cross the supervisor boundary, never child output or paths.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LaunchFailure {
    Os(i32),
    Exit(i32),
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RestartFailure {
    pub id: String,
    pub manager: RestartManager,
    pub occurred_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure: Option<LaunchFailure>,
}

impl RestartFailure {
    pub fn reason(&self) -> String {
        let reason = self.manager.reason();
        match self.failure {
            Some(LaunchFailure::Os(code)) => {
                format!("{reason} {}", std::io::Error::from_raw_os_error(code))
            }
            Some(LaunchFailure::Exit(code)) if code == i32::from(RestartManager::NESTED_JOB) => {
                format!(
                    "{reason} Exit code: {code}. {}",
                    Error::windows_nested_job()
                )
            }
            Some(LaunchFailure::Exit(code)) => format!("{reason} Exit code: {code}."),
            None => reason.to_owned(),
        }
    }
}

pub(crate) fn restart_failure_name(id: ulid::Ulid) -> String {
    format!("{RESTART_FAILURE_PREFIX}{id}.json")
}

pub(crate) fn restart_evidence_error() -> eliot_core::Error {
    eliot_core::Error::new(
        ErrorCode::SourceIntegrity,
        "Daemon restart evidence is unavailable",
    )
}

fn restart_failure_ids(data_root: &Path) -> eliot_core::Result<Vec<ulid::Ulid>> {
    let dir = crash_dir(data_root);
    match std::fs::symlink_metadata(&dir) {
        Ok(_) => eliot_client::data_dir::validate_private_root(&dir)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err(restart_evidence_error()),
    }
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(|_| restart_evidence_error())? {
        let entry = entry.map_err(|_| restart_evidence_error())?;
        let name = entry.file_name();
        if let Some(id) = name.to_str().and_then(|name| {
            let id = name
                .strip_prefix(RESTART_FAILURE_PREFIX)?
                .strip_suffix(".json")?;
            ulid::Ulid::from_string(id)
                .ok()
                .filter(|parsed| parsed.to_string() == id)
        }) {
            ids.push(id);
            if ids.len() == MAX_MARKERS_PER_CODE {
                break;
            }
        }
    }
    Ok(ids)
}

pub fn restart_failures(data_root: &Path) -> eliot_core::Result<Vec<RestartFailure>> {
    let dir = crash_dir(data_root);
    let mut records = Vec::new();
    for id in restart_failure_ids(data_root)? {
        let path = dir.join(restart_failure_name(id));
        let record = read_private_bytes(&path, MAX_RESTART_FAILURE_BYTES)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<RestartFailure>(&bytes).ok())
            .filter(|record| record.id == id.to_string() && record.occurred_at > 0);
        if let Some(record) = record {
            records.push(record);
        }
    }
    records.sort_by_key(|record| record.occurred_at);
    Ok(records)
}
