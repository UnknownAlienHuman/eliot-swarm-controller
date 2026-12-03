//! Metadata readback for a selected integration in the native launch store.

use std::ffi::OsStr;

use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::native_cli::{BoundedReadLabels, run_bounded};
use serde::Deserialize;
use tokio::time::Instant;

use super::models::ReaderContext;

const MAX_LIST_BYTES: usize = 64 * 1024;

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

pub(crate) async fn require_selected_login(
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
        "OpenCode selected integration has no connection in this launch store. Configure its provider credential environment reference in the launch profile",
    )
}
