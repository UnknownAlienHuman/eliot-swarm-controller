//! Authority inherited from a launcher, bound to the selected daemon root.
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use std::path::{Path, PathBuf};

pub(crate) enum ClientIdentity {
    Owner,
    Agent {
        id: String,
        generation: i64,
        token: String,
    },
    Attempt {
        token: String,
    },
}

const AGENT_IDENTITY_ENV: [&str; 3] = [
    "ELIOT_AGENT_ID",
    "ELIOT_AGENT_GENERATION",
    "ELIOT_AGENT_TOKEN",
];
/// Issuing data directory of the inherited Agent identity, normalized by the
/// spawning daemon (see [`normalize_identity_data_dir`]).
pub const AGENT_DATA_DIR_ENV: &str = "ELIOT_AGENT_DATA_DIR";
pub const AGENT_DATA_SCOPE_ENV: &str = "ELIOT_AGENT_DATA_SCOPE";
pub const TASK_CREDENTIAL_ENV: &str = "ELIOT_TASK_CREDENTIAL";
pub const TASK_DATA_SCOPE_ENV: &str = "ELIOT_TASK_DATA_SCOPE";
pub const SHELL_IDENTITY_DISABLED_ENV: &str = "ELIOT_SHELL_IDENTITY_DISABLED";
const LEGACY_RUN_IDENTITY_ENV: [&str; 2] = ["ELIOT_RUN_COMMAND_ID", "ELIOT_RUN_TOKEN"];
const OWNER_IDENTITY_ENV: [&str; 3] = [
    "ELIOT_OWNER_ID",
    "ELIOT_OWNER_TOKEN",
    "ELIOT_OWNER_CREDENTIAL",
];

/// Lexically normalize a data directory for identity-scope comparison. This
/// performs no filesystem I/O: a relative path resolves against the current
/// directory, `.` segments and redundant separators drop out, and `..`
/// segments pop the previous normal segment. A `..` that cannot pop stays in
/// place so the comparison safely misses instead of escaping the root.
pub fn normalize_identity_data_dir(path: &Path) -> PathBuf {
    use std::path::Component;
    #[cfg(windows)]
    let owned: Option<PathBuf> = path
        .to_str()
        .and_then(|text| text.strip_prefix("\\\\?\\"))
        .map(|rest| {
            match rest
                .strip_prefix("UNC\\")
                .or_else(|| rest.strip_prefix("unc\\"))
            {
                // The verbatim prefix names the same directory as the plain
                // spelling: a supervisor-started daemon and an ordinary command
                // compare as one identity.
                Some(server) => PathBuf::from(format!("\\\\{server}")),
                None => PathBuf::from(rest),
            }
        });
    #[cfg(windows)]
    let path = owned.as_ref().map_or(path, PathBuf::as_path);
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    let mut out = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push("..");
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    if out.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        out
    }
}

/// Compare two data directories after [`normalize_identity_data_dir`].
/// Directory paths compare case-insensitively on Windows and exactly
/// elsewhere, matching environment-name handling on each platform.
pub fn identity_data_dirs_equal(left: &Path, right: &Path) -> bool {
    let left = normalize_identity_data_dir(left);
    let right = normalize_identity_data_dir(right);
    #[cfg(windows)]
    {
        left.as_os_str()
            .as_encoded_bytes()
            .eq_ignore_ascii_case(right.as_os_str().as_encoded_bytes())
    }
    #[cfg(not(windows))]
    {
        left.as_os_str() == right.as_os_str()
    }
}

/// Carry the issuing root in the shell as a fingerprint rather than a path.
pub fn identity_data_scope(path: &Path) -> String {
    let path = normalize_identity_data_dir(path);
    #[cfg(windows)]
    let bytes = path.to_str().map_or_else(
        || path.as_os_str().as_encoded_bytes().to_ascii_lowercase(),
        |path| {
            eliot_core::display_path(path)
                .to_ascii_lowercase()
                .into_bytes()
        },
    );
    #[cfg(windows)]
    let bytes = bytes.as_slice();
    #[cfg(not(windows))]
    let bytes = path.as_os_str().as_encoded_bytes();
    eliot_core::api::inference::sha256_hex(bytes)
}

pub(crate) fn caller_identity_for_target(target: &Path) -> Result<ClientIdentity> {
    let identity = caller_identity_from(
        target,
        AGENT_IDENTITY_ENV.map(std::env::var_os),
        std::env::var_os(AGENT_DATA_DIR_ENV),
        std::env::var_os(AGENT_DATA_SCOPE_ENV),
        [
            std::env::var_os(TASK_CREDENTIAL_ENV),
            std::env::var_os(TASK_DATA_SCOPE_ENV),
        ],
        LEGACY_RUN_IDENTITY_ENV.map(std::env::var_os),
        OWNER_IDENTITY_ENV.map(std::env::var_os),
    )?;
    if matches!(identity, ClientIdentity::Owner)
        && std::env::var_os(SHELL_IDENTITY_DISABLED_ENV).is_some()
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "this Agent shell has no scoped identity; use its managed Swarm MCP connection",
        ));
    }
    Ok(identity)
}

/// Whether the effective inherited identity for `target` is the local Owner.
/// Startup uses the same target scoping and malformed-identity checks as RPC
/// calls before deciding whether it may issue the Owner-only readiness probe.
pub fn client_is_owner(target: &Path) -> Result<bool> {
    caller_identity_for_target(target).map(|identity| matches!(identity, ClientIdentity::Owner))
}

/// Validate the managed Attempt bootstrap even before its revision ACK.
pub fn require_attempt_identity(target: &Path) -> Result<()> {
    if matches!(
        caller_identity_for_target(target)?,
        ClientIdentity::Attempt { .. }
    ) {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::NotAllowed,
        "managed MCP requires a Task Attempt identity",
    ))
}

fn foreign_identity_scope(role: &str) -> Error {
    Error::new(
        ErrorCode::NotAllowed,
        format!("{role} belong to another daemon data directory"),
    )
}

fn caller_identity_from(
    target: &Path,
    agent_values: [Option<std::ffi::OsString>; 3],
    agent_data_dir: Option<std::ffi::OsString>,
    agent_data_scope: Option<std::ffi::OsString>,
    task_values: [Option<std::ffi::OsString>; 2],
    legacy_run_values: [Option<std::ffi::OsString>; 2],
    owner_values: [Option<std::ffi::OsString>; 3],
) -> Result<ClientIdentity> {
    let has_agent = agent_values.iter().any(Option::is_some)
        || agent_data_dir.is_some()
        || agent_data_scope.is_some();
    let has_task = task_values.iter().any(Option::is_some);
    if legacy_run_values.iter().any(Option::is_some) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "legacy Run credentials are no longer accepted",
        ));
    }
    let has_owner = owner_values.iter().any(Option::is_some);
    let managed_roles = [has_agent, has_task]
        .into_iter()
        .filter(|present| *present)
        .count();
    if has_owner || managed_roles > 1 {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "managed role credentials conflict",
        ));
    }

    if has_task {
        let credential = task_values[0]
            .as_ref()
            .and_then(|value| value.to_str())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "Task Attempt credentials are incomplete",
                )
            })?;
        let scope = task_values[1]
            .as_ref()
            .and_then(|value| value.to_str())
            .ok_or_else(|| {
                Error::new(ErrorCode::NotAllowed, "Task Attempt data scope is invalid")
            })?;
        if scope != identity_data_scope(target) {
            return Err(foreign_identity_scope("Task Attempt credentials"));
        }
        return Ok(ClientIdentity::Attempt {
            token: credential.to_owned(),
        });
    }

    if has_agent {
        if agent_data_dir.is_none() && agent_data_scope.is_none() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "managed Agent credentials require an issuing data directory binding",
            ));
        }
        if let Some(scope) = agent_data_scope.as_deref()
            && scope != std::ffi::OsStr::new(&identity_data_scope(target))
        {
            return Err(foreign_identity_scope("managed Agent credentials"));
        }
        if let Some(issuing) = agent_data_dir.as_deref() {
            if issuing.is_empty() || !Path::new(issuing).is_absolute() {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "managed Agent issuing data directory is invalid",
                ));
            }
            if !identity_data_dirs_equal(target, Path::new(issuing)) {
                return Err(foreign_identity_scope("managed Agent credentials"));
            }
        }
        if agent_values.iter().any(Option::is_none) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "managed Agent credentials are incomplete",
            ));
        }
        let id = agent_values[0]
            .as_ref()
            .and_then(|value| value.to_str())
            .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "managed Agent id is invalid"))?;
        let generation = agent_values[1]
            .as_ref()
            .and_then(|value| value.to_str())
            .and_then(|value| value.parse::<i64>().ok())
            .filter(|value| *value > 0)
            .ok_or_else(|| {
                Error::new(ErrorCode::NotAllowed, "managed Agent generation is invalid")
            })?;
        let token = agent_values[2]
            .as_ref()
            .and_then(|value| value.to_str())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "managed Agent token is invalid"))?;
        if eliot_core::parse_agent_id(id).is_err() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "managed Agent id is invalid",
            ));
        }
        return Ok(ClientIdentity::Agent {
            id: id.to_owned(),
            generation,
            token: token.to_owned(),
        });
    }

    Ok(ClientIdentity::Owner)
}

/// The offline owner tools refuse inherited managed or legacy Run contexts.
pub fn inherited_non_owner_context() -> bool {
    AGENT_IDENTITY_ENV
        .iter()
        .chain(&LEGACY_RUN_IDENTITY_ENV)
        .any(|name| std::env::var_os(name).is_some())
        || std::env::var_os(AGENT_DATA_DIR_ENV).is_some()
        || std::env::var_os(AGENT_DATA_SCOPE_ENV).is_some()
        || std::env::var_os(TASK_CREDENTIAL_ENV).is_some()
        || std::env::var_os(TASK_DATA_SCOPE_ENV).is_some()
        || std::env::var_os(SHELL_IDENTITY_DISABLED_ENV).is_some()
}

/// Identify a local Owner for offline operations without a daemon target.
pub fn inherited_local_owner_context() -> bool {
    !inherited_non_owner_context()
        && OWNER_IDENTITY_ENV
            .iter()
            .all(|name| std::env::var_os(name).is_none())
}
