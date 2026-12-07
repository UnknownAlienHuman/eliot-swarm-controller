//! Private data-root discovery and validated local reads.
use crate::io_error;
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::fs::{self, OpenOptions};
use std::num::NonZeroU16;
use std::path::{Component, Path, PathBuf};

pub const OWNER_TOKEN_FILE: &str = "owner.token";
pub use crate::platform::{
    DATA_DIR_ACL_LOCATION, DATA_DIR_ACL_UNREPAIRABLE_LOCATION, DATA_DIR_OWNER_LOCATION,
    ForeignDataDirAce,
};

pub const DAEMON_INFO_FILE: &str = "daemon.json";
pub const AGENT_MCP_PORT_FILE: &str = "agent-mcp-port";
/// Present from an Owner's `daemon.shutdown` until the next daemon start:
/// the daemon stopped because the Owner asked, not because it failed.
pub const OWNER_STOP_FILE: &str = "owner-stop";
const MAX_SELECTED_ROOT_BYTES: usize = 32 * 1024;
pub const AGENT_ROOT_LOCATOR: &str = "swarm-data-root";

/// A loopback bind hint. Invalid or unavailable records are cache misses.
pub fn retained_agent_mcp_port(root: &Path) -> Option<NonZeroU16> {
    let bytes = read_private_bytes(&root.join(AGENT_MCP_PORT_FILE), 5).ok()?;
    std::str::from_utf8(&bytes).ok()?.parse().ok()
}

/// Keep filesystem spelling for opens. Drive aliases, separators and casing
/// must compare consistently for all Windows chat-root containment checks.
pub fn path_comparison_key(path: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        PathBuf::from(eliot_core::workspace_path_key(&path.to_string_lossy()).as_ref())
    }
    #[cfg(not(windows))]
    {
        path.to_path_buf()
    }
}

/// Match an alternate spelling of the displayed default without accepting
/// paths that fail the ordinary chat-root component checks.
pub fn equivalent_chat_roots(left: &str, right: &str) -> bool {
    match (
        resolve_chat_directory(Path::new(left)),
        resolve_chat_directory(Path::new(right)),
    ) {
        (Ok(left), Ok(right)) => path_comparison_key(&left) == path_comparison_key(&right),
        _ => false,
    }
}

pub fn chats_root_error(reason: &str) -> Error {
    Error::new(
        ErrorCode::ProfileError,
        format!("daemon.chats_root {reason}"),
    )
}

pub fn resolve_chat_directory(root: &Path) -> Result<PathBuf> {
    use std::path::Component;

    let text = root
        .to_str()
        .ok_or_else(|| chats_root_error("must be valid UTF-8"))?;
    eliot_core::api::validate_absolute_setting_path(text).map_err(chats_root_error)?;

    // Inspect the supplied spelling before canonicalization can erase a link
    // or junction. Nonexistent suffixes are allowed for exclusive creation.
    let mut prefix = PathBuf::new();
    for component in root.components() {
        match component {
            Component::ParentDir | Component::CurDir => {
                return Err(chats_root_error("must not contain traversal components"));
            }
            #[cfg(windows)]
            Component::Prefix(drive) => {
                if !matches!(
                    drive.kind(),
                    std::path::Prefix::Disk(_) | std::path::Prefix::VerbatimDisk(_)
                ) {
                    return Err(chats_root_error("must use a local Windows drive"));
                }
                // A drive prefix by itself is not a filesystem location.
                // Inspect it once the root separator has been appended.
                prefix.push(component);
                continue;
            }
            #[cfg(windows)]
            Component::Normal(name)
                if name
                    .to_str()
                    .is_none_or(|name| name.ends_with(['.', ' ']) || name.contains(':')) =>
            {
                return Err(chats_root_error(
                    "contains an invalid Windows path component",
                ));
            }
            _ => prefix.push(component),
        }
        match std::fs::symlink_metadata(&prefix) {
            Ok(metadata)
                if metadata.file_type().is_symlink()
                    || crate::platform::is_reparse_point(&metadata) =>
            {
                return Err(chats_root_error("traverses a link or reparse point"));
            }
            Ok(metadata) if !metadata.is_dir() => {
                return Err(chats_root_error(
                    "contains a component that is not a directory",
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(chats_root_error(&format!(
                    "could not be inspected: {error}"
                )));
            }
        }
    }

    resolve_existing_prefix(root)
        .map_err(|error| chats_root_error(&format!("could not be resolved: {error}")))
}

pub fn resolve_existing_prefix(path: &Path) -> std::io::Result<PathBuf> {
    let mut existing = std::path::absolute(path)?;
    let mut suffix = Vec::new();
    loop {
        match std::fs::canonicalize(&existing) {
            Ok(mut resolved) => {
                resolved.extend(suffix.into_iter().rev());
                return Ok(resolved);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let Some(name) = existing.file_name() else {
                    return Err(error);
                };
                suffix.push(name.to_owned());
                if !existing.pop() {
                    return Err(error);
                }
            }
            Err(error) => return Err(error),
        }
    }
}

/// The small local endpoint record consumed by the CLI during daemon discovery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonInfo {
    pub boot_id: String,
    pub pid: u32,
    pub process_birth: String,
    pub endpoint: String,
    pub diagnostic_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpc_protocol: Option<u64>,
    #[serde(default)]
    pub supports_rpc_intent: bool,
}

impl DaemonInfo {
    /// Identifies the daemon process within the host boot.
    pub fn instance_id(&self) -> String {
        let identity = format!("{}:{}:{}", self.pid, self.process_birth, self.boot_id);
        eliot_core::api::inference::sha256_hex(identity.as_bytes())
    }
}

pub const READ_ONLY_STAND_STORE: &str = ".eliot-stand-read-only.db";

pub fn read_only_stand_exists(root: &Path) -> Result<bool> {
    match fs::symlink_metadata(root.join(READ_ONLY_STAND_STORE)) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error("inspect read-only stand", error)),
    }
}

/// Read the ACL of an existing root for local diagnostics, including entries
/// that fail private-root validation. No state or credentials are opened.
pub fn data_dir_acl_report(path: &Path) -> Result<Vec<ForeignDataDirAce>> {
    #[cfg(windows)]
    {
        crate::platform::windows::data_dir_acl_report(&absolute_path(path)?)
    }
    #[cfg(not(windows))]
    {
        let _ = path;
        Ok(Vec::new())
    }
}
/// An existing private daemon root, verified without changing it.
pub struct DataDir {
    path: PathBuf,
}

impl DataDir {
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
            if error.code == ErrorCode::UnsafeDataDir {
                unsafe_data_dir_error(&path, error)
            } else {
                error
            }
        })?;
        Ok(Self { path })
    }

    pub fn into_path(self) -> PathBuf {
        self.path
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Read and validate the bearer token from owner.token for a client.
    pub fn read_owner_token(&self) -> Result<String> {
        read_existing_owner_token(&self.path)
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
            .map_err(|error| Error::new(ErrorCode::DaemonMetadata, error.to_string()))?;
        validate_daemon_info(&info)?;
        Ok(Some(info))
    }
}

/// Read private daemon metadata without acquiring its lock.
pub fn daemon_info(path: &Path) -> Result<Option<DaemonInfo>> {
    DataDir::open_existing(path)?.read_daemon_info()
}

pub fn repairable_data_dir_acl(error: &Error) -> bool {
    error.code == ErrorCode::UnsafeDataDir
        && error.failure_where.as_deref() == Some(DATA_DIR_ACL_LOCATION)
}

/// Confirm an existing unsafe target was initialized by Swarm without reading
/// its token or any data from the root.
pub fn check_acl_repair_target(path: &Path, mut problem: Error) -> Result<()> {
    let token = path.join(OWNER_TOKEN_FILE);
    if let Err(error) = validate_private_file(&token) {
        if error.code == ErrorCode::UnsafePrivateFile {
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
    crate::platform::windows::check_acl_write_access(path, &problem)?;
    Ok(())
}

pub fn unsafe_data_dir_error(path: &Path, mut error: Error) -> Error {
    if repairable_data_dir_acl(&error) {
        return error;
    }
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or("Eliot");
    let remedy = match fresh_data_dir(path, &format!("{name}-{}", ulid::Ulid::generate())) {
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

pub fn absolute_path(path: &Path) -> Result<PathBuf> {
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
            ErrorCode::InvalidDataDir,
            "data directory paths may not contain parent traversal",
        ));
    }
    Ok(absolute)
}

pub fn read_existing_owner_token(root: &Path) -> Result<String> {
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
            ErrorCode::InvalidOwnerToken,
            "owner.token is malformed",
        ));
    }
    Ok(())
}

fn validate_daemon_info(info: &DaemonInfo) -> Result<()> {
    if info.pid == 0 {
        return Err(Error::new(
            ErrorCode::DaemonMetadata,
            "daemon PID must be positive",
        ));
    }
    validate_text("boot_id", &info.boot_id, 256)?;
    validate_text("process_birth", &info.process_birth, 256)?;
    validate_text("endpoint", &info.endpoint, 4096)?;
    validate_text("diagnostic_version", &info.diagnostic_version, 128)
}

pub fn validate_text(field: &str, value: &str, max_bytes: usize) -> Result<()> {
    if value.is_empty() || value.len() > max_bytes || value.chars().any(char::is_control) {
        return Err(Error::new(
            ErrorCode::InvalidDaemonMetadata,
            format!("{field} is empty or outside its supported boundary"),
        ));
    }
    Ok(())
}

/// Whether this root's daemon was last stopped by its Owner and has not
/// started since. A desktop does not restart such a daemon on its own.
pub fn owner_stopped(root: &Path) -> bool {
    DataDir::open_existing(root).is_ok_and(|root| root.path().join(OWNER_STOP_FILE).is_file())
}

/// Refuse a directory Windows definitely redirects for this process; see the
/// packaged-process rule in `docs/spec/configuration.md`.
pub fn refuse_package_redirected(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        crate::platform::windows::refuse_package_redirected(path)
    }
    #[cfg(not(windows))]
    {
        let _ = path;
        Ok(())
    }
}

/// Refuse new state at a location that is redirected for this process or whose
/// redirection cannot be determined; see the same rule.
pub fn refuse_unverified_write(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        crate::platform::windows::refuse_unverified_write(path)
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
pub fn fresh_data_dir(current: &Path, name: &str) -> Result<PathBuf> {
    #[cfg(windows)]
    if refuse_unverified_write(current).is_err() {
        return crate::platform::windows::account_profile().map(|profile| profile.join(name));
    }
    Ok(current.with_file_name(name))
}

pub fn validate_private_root(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        crate::platform::windows::validate_private_root(path)
    }
    #[cfg(unix)]
    {
        crate::platform::unix::validate_private_root(path)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(Error::new(
            ErrorCode::PlatformUnsupported,
            "private data-directory validation is unsupported on this platform",
        ))
    }
}

pub fn validate_private_file(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        crate::platform::windows::validate_private_file(path)
    }
    #[cfg(unix)]
    {
        crate::platform::unix::validate_private_file(path)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = path;
        Err(Error::new(
            ErrorCode::PlatformUnsupported,
            "private file validation is unsupported on this platform",
        ))
    }
}

/// Small private immutable inference artifacts. Callers supply only daemon-owned
/// names; existing links, nonregular files and oversized content fail closed.
pub fn read_private_bytes(path: &Path, max: usize) -> Result<Vec<u8>> {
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
    if !metadata.is_file()
        || crate::platform::is_reparse_point(&metadata)
        || metadata.len() > max as u64
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "invalid private inference artifact",
        ));
    }
    let mut bytes = Vec::new();
    file.take(max as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| io_error("read private inference file", e))?;
    if bytes.len() > max {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "private inference artifact exceeds bound",
        ));
    }
    Ok(bytes)
}

pub fn unavailable(message: &str) -> Error {
    Error::new(ErrorCode::DataDirUnavailable, message)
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
                    ErrorCode::InvalidDataDirSelection,
                    "selected-root pointer is unsafe or exceeds its size limit",
                )
            })?;
            let text = std::str::from_utf8(&bytes).map_err(|_| {
                Error::new(
                    ErrorCode::InvalidDataDirSelection,
                    "selected-root pointer is not UTF-8",
                )
            })?;
            let path = PathBuf::from(text);
            if !path.is_absolute() || text.contains(['\n', '\r', '\0']) {
                return Err(Error::new(
                    ErrorCode::InvalidDataDirSelection,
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
        && let Some(scope) = std::env::var_os(crate::AGENT_DATA_SCOPE_ENV)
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
    if scope != std::ffi::OsStr::new(&crate::identity_data_scope(&path)) {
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

pub fn default_data_dir() -> Result<PathBuf> {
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
                    ErrorCode::DataDirUnavailable,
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

pub fn selected_root_pointer_dir() -> Result<PathBuf> {
    #[cfg(windows)]
    let base = std::env::var_os("LOCALAPPDATA")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| Error::new(ErrorCode::DataDirUnavailable, "LOCALAPPDATA is not set"))?;
    #[cfg(unix)]
    let base = {
        let configured = std::env::var_os("XDG_CONFIG_HOME").filter(|value| !value.is_empty());
        let home = std::env::var_os("HOME").filter(|value| !value.is_empty());
        match configured.map(PathBuf::from) {
            Some(path) if path.is_absolute() => path,
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::DataDirUnavailable,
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
        ErrorCode::PlatformUnsupported,
        "selected data roots are unsupported on this platform",
    ));
    #[cfg(windows)]
    let dirname = "Eliot-bootstrap";
    #[cfg(unix)]
    let dirname = "eliot-bootstrap";
    Ok(base.join(dirname))
}

/// Take the separate operator transition lock in an already validated root.
#[cfg(not(windows))]
pub fn lock_unix_operator(root: &Path, exclusive: bool) -> Result<fs::File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let path = root.join("operator.lock");
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
            .map_err(|error| io_error("open operator lock", error))?;
        validate_private_file(&path)?;
        lock_operator_file(file, exclusive)
    }
    #[cfg(not(unix))]
    {
        let _ = (root, exclusive);
        Err(Error::new(
            ErrorCode::PlatformUnsupported,
            "operator locks are unsupported on this platform",
        ))
    }
}

/// Apply the operator transition fence to an opened Unix lock file.
#[cfg(not(windows))]
pub fn lock_operator_file(file: fs::File, exclusive: bool) -> Result<fs::File> {
    let acquired = if exclusive {
        file.try_lock()
    } else {
        file.try_lock_shared()
    };
    match acquired {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(Error::new(
            ErrorCode::OperatorBusy,
            "another local operator or daemon startup holds this data directory",
        )),
        Err(std::fs::TryLockError::Error(error)) => {
            Err(io_error("lock local operator operation", error))
        }
    }
}
