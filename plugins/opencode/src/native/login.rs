//! Metadata readback for a selected integration in the native launch store.

use std::{ffi::OsStr, path::Path};

use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::{
    native_cli::{BoundedReadLabels, run_bounded},
    session::is_passed_env,
};
use serde::Deserialize;
use serde_json::Value;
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
    Environment,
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
            Self::Environment => format!("opencode-env-store:{hash:016x}"),
            Self::Login => format!("opencode-login-store:{hash:016x}"),
        }
    }

    pub(crate) fn retained(scope: &str, data_dir: &Path) -> Result<Self> {
        [Self::Isolated, Self::Environment, Self::Login]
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
    connections: Vec<Connection>,
}

#[derive(Deserialize)]
struct Connection {
    #[serde(rename = "type")]
    kind: String,
    name: Option<String>,
}

/// Select the database before checking credentials. A fresh profile with
/// approved environment references must prove its connection in isolation.
/// The native scope binds that choice for retained readback and resume.
pub(crate) async fn select_store<'a>(
    program: &OsStr,
    selector: &IntegrationSelector,
    mut context: ReaderContext<'a>,
    login_database: &'a Path,
    retained: Option<SessionStore>,
    pass_env: Option<&Value>,
    deadline: Instant,
) -> Result<SessionStore> {
    let store = retained.unwrap_or(
        if pass_env
            .and_then(Value::as_array)
            .is_some_and(|names| !names.is_empty())
        {
            SessionStore::Environment
        } else {
            SessionStore::Login
        },
    );
    context.database = store.database(login_database);
    if context.database.is_some() {
        prepare_login_database(login_database)?;
    }
    let output = read_auth_list(program, &context, deadline).await?;
    let entries: Vec<ListEntry> = serde_json::from_slice(&output).map_err(|_| unreadable())?;
    let connections =
        selected_integration(&entries, selector)?.map(|entry| entry.connections.as_slice());
    match (store, connections) {
        (SessionStore::Environment, Some([connection]))
            if connection.kind == "env"
                && connection
                    .name
                    .as_deref()
                    .is_some_and(|name| is_passed_env(name, pass_env)) =>
        {
            Ok(store)
        }
        (SessionStore::Login, Some([connection])) if connection.kind == "credential" => Ok(store),
        (SessionStore::Isolated, Some([_])) => Ok(store),
        (_, None | Some([] | [_])) => Err(credential_required(store)),
        (_, Some(_)) => Err(ambiguous()),
    }
}

async fn read_auth_list(
    program: &OsStr,
    context: &ReaderContext<'_>,
    deadline: Instant,
) -> Result<Vec<u8>> {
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
    run_bounded(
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
    .await
}

fn selected_integration<'a>(
    entries: &'a [ListEntry],
    selector: &IntegrationSelector,
) -> Result<Option<&'a ListEntry>> {
    let mut matches = entries
        .iter()
        .filter(|entry| entry.id == selector.0 || entry.name == selector.0);
    let first = matches.next();
    if matches.next().is_some() {
        return Err(ambiguous());
    }
    Ok(first)
}

fn unreadable() -> Error {
    Error::new(
        ErrorCode::NativeReadback,
        "OpenCode auth list metadata was unreadable",
    )
}

fn ambiguous() -> Error {
    Error::new(
        ErrorCode::ProfileError,
        "OpenCode selected integration is ambiguous. Configure one connection for the selected integration in this launch profile",
    )
}

fn credential_required(store: SessionStore) -> Error {
    Error::new(
        ErrorCode::AuthRequired,
        match store {
            SessionStore::Environment => {
                "OpenCode selected integration requires its approved provider environment credential. Set the configured variable in the daemon environment and retry"
            }
            SessionStore::Login => {
                "OpenCode selected integration has no saved connection. Sign in with `swarm auth login opencode` for this daemon and retry"
            }
            SessionStore::Isolated => {
                "OpenCode selected integration has no connection in the retained store. Restore the original profile's provider credential and retry"
            }
        },
    )
}
