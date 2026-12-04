//! Metadata readback for a selected integration in the native launch store.

use std::{ffi::OsStr, path::Path};

use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::native_cli::{BoundedReadLabels, run_bounded};
use serde::Deserialize;
use tokio::time::Instant;

use super::models::ReaderContext;

const MAX_LIST_BYTES: usize = 64 * 1024;

pub(crate) fn database_for_store_root(store_root: &Path) -> Result<std::path::PathBuf> {
    store_root
        .parent()
        .map(crate::native_login_database)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "OpenCode store root has no daemon data directory",
            )
        })
}

pub(crate) fn has_environment_references(pass_env: Option<&serde_json::Value>) -> bool {
    pass_env
        .and_then(serde_json::Value::as_array)
        .is_some_and(|names| !names.is_empty())
}

pub(crate) fn prepare_login_database(login_database: &Path) -> Result<()> {
    let directory = login_database
        .parent()
        .expect("OpenCode login database has a parent");
    std::fs::create_dir_all(directory).map_err(|_| {
        Error::new(
            ErrorCode::NativeSpawn,
            "OpenCode login directory could not be prepared",
        )
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionStore {
    Isolated,
    Login,
}

impl SessionStore {
    pub(crate) fn database(self, login_database: &Path) -> Option<&Path> {
        (self == Self::Login).then_some(login_database)
    }

    pub(crate) fn scope(self, data_dir: &Path) -> String {
        let mut hash = 0xcbf29ce484222325u64;
        let path = data_dir.to_string_lossy();
        let canonical = if cfg!(windows) {
            path.to_lowercase()
        } else {
            path.into_owned()
        };
        for byte in canonical.bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        match self {
            Self::Isolated => format!("opencode-store:{hash:016x}"),
            Self::Login => format!("opencode-login-store:{hash:016x}"),
        }
    }

    pub(crate) fn retained(scope: &str, data_dir: &Path) -> Result<Self> {
        [Self::Isolated, Self::Login]
            .into_iter()
            .find(|store| store.scope(data_dir) == scope && data_dir.is_dir())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "OpenCode retained session belongs to a different or unavailable native store",
                )
            })
    }
}

#[derive(Clone)]
pub(crate) struct IntegrationSelector(String);

impl IntegrationSelector {
    pub(crate) fn new(selector: &str) -> Result<Self> {
        let selector = selector.trim();
        if selector.is_empty()
            || selector.len() > 128
            || selector.starts_with('-')
            || selector.chars().any(char::is_control)
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode auth integration selector is invalid",
            ));
        }
        Ok(Self(selector.to_owned()))
    }
}

#[derive(Deserialize)]
struct ListEntry {
    id: String,
    name: String,
    connections: Vec<serde::de::IgnoredAny>,
}

/// A fresh launch prefers an explicitly supplied connection in its isolated
/// store. A retained session always reads its original database.
pub(crate) async fn select_store<'a>(
    program: &OsStr,
    selector: &IntegrationSelector,
    mut context: ReaderContext<'a>,
    login_database: &'a Path,
    retained: Option<SessionStore>,
    prefer_isolated: bool,
    deadline: Instant,
) -> Result<SessionStore> {
    if retained == Some(SessionStore::Isolated) || retained.is_none() && prefer_isolated {
        match require_selected_login(program, selector, &context, deadline).await {
            Ok(()) => return Ok(SessionStore::Isolated),
            Err(error) if retained.is_some() || error.code != ErrorCode::AuthRequired => {
                return Err(error);
            }
            Err(_) => {}
        }
    }
    prepare_login_database(login_database)?;
    context.database = Some(login_database);
    require_selected_login(program, selector, &context, deadline).await?;
    Ok(SessionStore::Login)
}

async fn require_selected_login(
    program: &OsStr,
    selector: &IntegrationSelector,
    context: &ReaderContext<'_>,
    deadline: Instant,
) -> Result<()> {
    let _timing = super::startup::Step::new("auth_list");
    let mut command = context.command(program);
    for (name, _) in context.environment {
        if name
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("ELIOT_")
        {
            command.env_remove(name);
        }
    }
    command.args(crate::capabilities::AUTH_LIST_ARGS);
    let output = run_bounded(
        command,
        MAX_LIST_BYTES,
        deadline,
        &BoundedReadLabels {
            start: "OpenCode auth list could not start",
            deadline: "OpenCode auth list did not finish before its deadline",
            unreadable: "OpenCode auth list metadata was unreadable",
            status: "OpenCode auth list metadata was unreadable",
        },
    )
    .await?;
    let entries: Vec<ListEntry> = serde_json::from_slice(&output).map_err(|_| {
        Error::new(
            ErrorCode::NativeReadback,
            "OpenCode auth list metadata was unreadable",
        )
    })?;
    let mut matches = entries
        .iter()
        .filter(|entry| entry.id == selector.0 || entry.name == selector.0);
    match (matches.next(), matches.next()) {
        (Some(entry), None) if entry.connections.len() == 1 => Ok(()),
        (None, None) => Err(login_required()),
        (Some(entry), None) if entry.connections.is_empty() => Err(login_required()),
        _ => Err(Error::new(
            ErrorCode::ProfileError,
            "OpenCode selected integration is ambiguous. Configure one connection for the selected integration in this launch profile",
        )),
    }
}

fn login_required() -> Error {
    Error::new(
        ErrorCode::AuthRequired,
        "OpenCode selected integration has no connection. Sign in with `swarm auth login opencode` for this daemon, or configure the provider credential environment reference in the launch profile",
    )
}
