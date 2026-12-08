//! Delete one retained conversation through `agy conversations clean`.
//!
//! A missing conversation counts as deleted so cleanup replays stay
//! idempotent. Only the exact retained conversation id is ever named; raw
//! store files are never touched.

use std::ffi::{OsStr, OsString};
use std::time::Duration;
use tokio::time::Instant;

use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use eliot_plugin::native_cli::{BoundedReadLabels, run_bounded_status};

/// How long the clean child may run before it is killed and reaped.
pub(crate) const DELETE_TIMEOUT: Duration = Duration::from_secs(60);

/// Output cap for the clean call: one status line is expected.
const MAX_DELETE_BYTES: usize = 64 * 1024;

/// Run `agy conversations clean <id> --yes` with the frozen native exe.
/// Exit success deletes; the documented not-found refusal proves absence.
/// Every other outcome stays a definitive failure or unknown effect.
pub(crate) async fn run_conversation_clean(
    program: &OsStr,
    environment: &[(OsString, OsString)],
    conversation_id: &str,
    secrets: &[String],
    deadline: Instant,
) -> Result<()> {
    if conversation_id.is_empty()
        || conversation_id.len() > 512
        || conversation_id.chars().any(char::is_control)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Antigravity conversation delete reference is invalid",
        ));
    }
    let policy = SecretPolicy::new(secrets.iter().cloned());
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement constructs the owned Antigravity conversation-clean child."
    )]
    #[expect(
        clippy::disallowed_types,
        reason = "This command deletes one retained Antigravity conversation."
    )]
    let mut command = tokio::process::Command::new(program);
    command
        .args(["conversations", "clean", "--yes", conversation_id])
        .envs(environment.iter().map(|(name, value)| (name, value)));
    let outcome = run_bounded_status(
        command,
        MAX_DELETE_BYTES,
        deadline,
        &BoundedReadLabels {
            start: "Antigravity conversation clean could not start",
            deadline: "Antigravity conversation clean did not finish before its deadline",
            unreadable: "Antigravity conversation clean output was unreadable",
            status: "Antigravity conversation clean did not return a status",
        },
        &policy,
    )
    .await
    .map_err(|error| {
        if error.code == ErrorCode::NativeSpawn
            && error.message.as_str() != "Antigravity conversation clean could not start"
        {
            // Deadline: the clean may have taken effect.
            Error::new(ErrorCode::Unknown, (*error.message).clone())
        } else if error.code == ErrorCode::NativeReadback {
            Error::new(ErrorCode::Unknown, (*error.message).clone())
        } else {
            error
        }
    })?;
    if outcome.success {
        return Ok(());
    }
    if outcome
        .stderr
        .contains(&format!("conversation \"{conversation_id}\" not found"))
    {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::NativeDeleteFailed,
        "Antigravity conversation clean did not confirm the session",
    ))
}
