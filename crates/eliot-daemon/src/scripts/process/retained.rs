//! Local integration checks and bounded failure diagnostics.

use super::IntegrationLease;
use super::{
    ProcessCapture, ProcessFailure, ProcessLease, ProcessOutcome, TASK_BASE_ENV,
    local_process_command, run_check_process,
};
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::watch;

const MAX_FAILURE_CONTEXT_BYTES: usize = 6 * 1024;

pub(crate) enum CheckOutcome {
    Passed,
    Failed { exit_code: i32, output: String },
    Unknown,
}

pub(crate) async fn run_retained_check(
    argv: &[String],
    workspace: &str,
    deadline_ms: i64,
    policy: Arc<SecretPolicy>,
    cancellation: watch::Receiver<bool>,
    base_oid: &str,
    (index_file, lease): (&Path, IntegrationLease),
) -> Result<CheckOutcome> {
    let (program, args) = argv
        .split_first()
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "project command argv is empty"))?;
    let mut command = local_process_command(program)?;
    command.args(args).current_dir(workspace);
    command.env(TASK_BASE_ENV, base_oid);
    command.env(
        "GIT_INDEX_FILE",
        crate::git_monitor::git_path_argument(index_file)?,
    );
    let timeout = Duration::from_millis(deadline_ms as u64);
    let outcome = run_check_process(
        command,
        Vec::new(),
        timeout,
        policy.clone(),
        cancellation,
        Some(ProcessLease::Integration(lease)),
    )
    .await;
    classify_outcome(outcome, &policy)
}

fn classify_outcome(outcome: ProcessOutcome, policy: &SecretPolicy) -> Result<CheckOutcome> {
    Ok(match outcome {
        ProcessOutcome::NotSpawned(error) | ProcessOutcome::ProgramUnrunnable(error) => {
            return Err(error);
        }
        ProcessOutcome::Completed(capture) => classify_capture(capture, policy),
        ProcessOutcome::Failed {
            reason: ProcessFailure::Exit,
            capture: Some(capture),
        } => classify_capture(capture, policy),
        ProcessOutcome::Failed { .. } | ProcessOutcome::Unknown { .. } => CheckOutcome::Unknown,
    })
}

fn classify_capture(capture: ProcessCapture, policy: &SecretPolicy) -> CheckOutcome {
    if !custody_proven_for_capture(&capture) {
        return CheckOutcome::Unknown;
    }
    match capture.status.code() {
        Some(0) if capture.status.success() => CheckOutcome::Passed,
        Some(exit_code) => CheckOutcome::Failed {
            exit_code,
            output: captured_output(&capture, policy),
        },
        None => CheckOutcome::Unknown,
    }
}

fn captured_output(capture: &ProcessCapture, policy: &SecretPolicy) -> String {
    let stdout = policy.redact_text(&String::from_utf8_lossy(&capture.stdout));
    let stderr = policy.redact_text(&capture.stderr.text);
    let content = match (stdout.trim().is_empty(), stderr.trim().is_empty()) {
        (true, true) => "No diagnostic output was captured.".to_owned(),
        (false, true) => format!("[stdout]\n{stdout}"),
        (true, false) => format!("[stderr]\n{stderr}"),
        (false, false) => format!("[stdout]\n{stdout}\n[stderr]\n{stderr}"),
    };
    let (bounded, _) = eliot_core::api::truncate_bytes(&content, MAX_FAILURE_CONTEXT_BYTES);
    bounded
}

#[cfg(windows)]
fn custody_proven_for_capture(_: &ProcessCapture) -> bool {
    true
}

#[cfg(unix)]
fn custody_proven_for_capture(capture: &ProcessCapture) -> bool {
    !matches!(capture.custody, crate::platform::CustodyGuarantee::Unknown)
}
