mod auth;
mod client;
mod mcp_config;
pub(crate) mod models;
pub(crate) mod types;

pub(crate) use auth::require_auth;
pub(crate) use client::{ClaudeClient, ClaudeFrame, ClaudeProcess};
pub(crate) use mcp_config::{ClaudeMcpConfigFile, MCP_TOKEN_ENV};

use eliot_core::{Error, ErrorCode, Result};
use serde_json::{Value, json};
use tokio::time::Instant;

pub(crate) const SHELL_CREDENTIAL_VERSION: &str = "2.1.335";
const BWRAP: &str = "/usr/bin/bwrap";
const SOCAT: &str = "/usr/bin/socat";
const PROTECTED_ENV: &[&str] = &[
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "CLAUDE_CODE_OAUTH_TOKEN",
];

pub(crate) fn shell_credential_settings() -> Value {
    let env_vars: Vec<_> = PROTECTED_ENV
        .iter()
        .map(|name| json!({"name": name, "mode": "deny"}))
        .collect();
    json!({
        "enabled": true,
        "failIfUnavailable": true,
        "allowUnsandboxedCommands": false,
        "enableWeakerNestedSandbox": false,
        "bwrapPath": BWRAP,
        "socatPath": SOCAT,
        "credentials": {"envVars": env_vars}
    })
}

pub(crate) async fn probe_shell_credentials(deadline: Instant) -> Result<()> {
    use eliot_core::api::RouteQualificationRefusal as Refusal;

    if !cfg!(target_os = "linux") {
        let refusal = if cfg!(windows) {
            Refusal::ClaudeShellProtectionNativeWindows
        } else {
            Refusal::ShellCredentialProtectionUnsupported
        };
        return Err(Error::new(ErrorCode::Unsupported, refusal.description()));
    }
    probe_shell_dependency(SOCAT, &["-V"], deadline).await?;
    probe_shell_dependency(
        BWRAP,
        &[
            "--unshare-all",
            "--die-with-parent",
            "--ro-bind",
            "/",
            "/",
            "--proc",
            "/proc",
            "--",
            "/bin/true",
        ],
        deadline,
    )
    .await
}

async fn probe_shell_dependency(program: &str, args: &[&str], deadline: Instant) -> Result<()> {
    use eliot_plugin::native_cli::{BoundedReadLabels, run_bounded};

    #[expect(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "Bounded dependency checks on fixed system executables with an empty environment."
    )]
    let mut command = tokio::process::Command::new(program);
    command.env_clear().args(args);
    run_bounded(
        command,
        4096,
        deadline,
        &BoundedReadLabels {
            start: "Claude shell protection dependency did not start",
            deadline: "Claude shell protection dependency check timed out",
            unreadable: "Claude shell protection dependency output was unreadable",
            status: "Claude shell protection dependency check failed",
        },
    )
    .await
    .map(|_| ())
    .map_err(|_| {
        Error::new(
            ErrorCode::Unsupported,
            eliot_core::api::RouteQualificationRefusal::ShellCredentialProtectionUnverified
                .description(),
        )
    })
}

pub(crate) fn check_shell_credential_settings(initialize: &Value, readback: &Value) -> Result<()> {
    use eliot_core::api::RouteQualificationRefusal as Refusal;

    if initialize["claude_code_version"].as_str() != Some(SHELL_CREDENTIAL_VERSION) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            Refusal::ShellCredentialProtectionVersionUnverified.description(),
        ));
    }
    let effective = &readback["effective"]["sandbox"];
    let required = shell_credential_settings();
    let settings_match = [
        "enabled",
        "failIfUnavailable",
        "allowUnsandboxedCommands",
        "enableWeakerNestedSandbox",
        "bwrapPath",
        "socatPath",
        "credentials",
    ]
    .into_iter()
    .all(|key| effective[key] == required[key]);
    if initialize["sandbox_enabled"].as_bool() == Some(true)
        && settings_match
        && effective["excludedCommands"]
            .as_array()
            .is_none_or(Vec::is_empty)
        && effective["filesystem"]["disabled"].as_bool() != Some(true)
        && effective["allowNestedUserNamespaces"].as_bool() != Some(true)
    {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::Unsupported,
        "Claude effective shell credential protection does not match the required settings. Correct the managed override and retry.",
    ))
}
