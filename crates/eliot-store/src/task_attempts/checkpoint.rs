//! Read-side identity and scope checks for the existing checkpoint journal.
use super::workspaces::{TaskCheckpointWatch, task_checkpoint_watch_on};
use crate::projects::verify_publication_target;
use crate::{Connection, Error, ErrorCode, OptionalExtension, Result, core};
use eliot_core::{
    CommandScope, ProcessIdentity,
    api::{FrozenGitFetch, SecretScanKey, TaskPublicationMode},
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskCheckpointInput {
    pub scope: CommandScope,
    pub workspace: TaskCheckpointWatch,
    pub tree: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaskCheckpointPhase {
    Pin,
    Pinned,
    PinFailed,
    Send {
        expected_old: Option<String>,
        scan_key: SecretScanKey,
        scan_receipt: String,
    },
    Release {
        observed_tip: String,
    },
    Released {
        observed_tip: String,
    },
    Skipped {
        reason: TaskCheckpointDisposition,
    },
    Retained {
        reason: TaskCheckpointDisposition,
    },
    PublishedRetained {
        observed_tip: String,
        reason: TaskCheckpointDisposition,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskCheckpointDisposition {
    ScopeChanged,
    ScopeDenied,
    ScanFinding,
    ScanUnavailable,
    ScanChanged,
    SendAdmissionChanged,
    LeaseRejected,
    RemoteRejected,
    PushNotObserved,
    UnrecognizedRemoteTip,
    AlreadyPresent,
    PinOwnershipUnproven,
    ReleaseOwnershipUnproven,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskCheckpointStep {
    pub input: TaskCheckpointInput,
    pub transport: FrozenGitFetch,
    pub tip: String,
    pub phase: TaskCheckpointPhase,
    pub lease_rejected: bool,
    pub sender_boot: Option<String>,
    pub sender_armed: bool,
    pub sender_started: bool,
    pub sender_process: Option<ProcessIdentity>,
}

impl TaskCheckpointInput {
    pub(crate) fn validate(&self, tip: &str, transport: &FrozenGitFetch) -> Result<()> {
        self.scope.validate()?;
        transport.validate()?;
        let owner = &self.workspace.runtime;
        let scope = &self.scope;
        let valid_oid = |oid: &str| {
            oid.len() == tip.len()
                && core::api::is_git_oid(oid)
                && oid.bytes().any(|byte| byte != b'0')
        };
        if scope.task != owner.task
            || scope.r#gen != owner.r#gen
            || scope.attempt_id != owner.attempt_id
            || scope.rev != self.workspace.revision
            || scope.op_id == owner.op_id
            || !ulid::Ulid::from_string(&scope.op_id).is_ok_and(|id| id.to_string() == scope.op_id)
            || transport.repository != self.workspace.project_id
            || transport.advertised_oid != self.workspace.comparison_base
            || transport.registration_revision != self.workspace.registration_revision
            || transport.common_dir != self.workspace.common_dir
            || transport.canonical_checkout != self.workspace.repo_path
            || transport.hardened.is_some()
            || !valid_oid(tip)
            || !valid_oid(&self.tree)
            || !valid_oid(&self.workspace.comparison_base)
            || self.workspace.head_ref
                != format!(
                    "refs/heads/{}",
                    scope.workspace_branch(core::AttemptRole::Executor)
                )
        {
            return Err(Error::invalid_field(
                "checkpoint",
                "exact managed Attempt, target, and Git object binding",
            ));
        }
        Ok(())
    }
}

/// If this operation names a checkpoint, never fall back to ordinary
/// Candidate authority, even after revocation or phase advancement.
pub(crate) fn checkpoint_scan_authorized_on(
    conn: &Connection,
    scope: &CommandScope,
    key: &SecretScanKey,
) -> Result<Option<bool>> {
    let Some(step) = checkpoint_step_on(conn, &scope.op_id)? else {
        return Ok(None);
    };
    Ok(Some(
        step.input.scope == *scope
            && step.phase == TaskCheckpointPhase::Pinned
            && !step.sender_armed
            && step.sender_process.is_none()
            && key.base == step.input.workspace.comparison_base
            && key.tree == step.input.tree
            && key.tip == step.tip
            && checkpoint_authorized(conn, &step.input, &step.transport)?,
    ))
}

pub(crate) fn checkpoint_authorized(
    conn: &Connection,
    input: &TaskCheckpointInput,
    transport: &FrozenGitFetch,
) -> Result<bool> {
    if task_checkpoint_watch_on(conn, &input.scope.task)?.as_ref() != Some(&input.workspace) {
        return Ok(false);
    }
    let publication = verify_publication_target(conn, &input.workspace.project_id, transport)?;
    // A registration authorizing main alone does not authorize a branch
    // checkpoint. Hardened branch credentials are not supported by this path.
    Ok(publication.task_publication != TaskPublicationMode::Main && publication.hardened.is_none())
}

pub(crate) fn checkpoint_step_on(
    conn: &Connection,
    id: &str,
) -> Result<Option<TaskCheckpointStep>> {
    type Row = (
        String,
        String,
        String,
        String,
        String,
        i64,
        i64,
        String,
        String,
        Option<String>,
        bool,
        bool,
        Option<String>,
        Option<String>,
        bool,
    );
    let row: Option<Row> = db!(conn
        .query_row(
            "SELECT input,transport,new_oid,admissions,task_id,rev,gen,common_dir,state,
                sender_boot,sender_armed,sender_started,sender_process,observed_oid,
                state='planned' AND outcome IS 'checkpoint_lease_rejected'
         FROM integration_steps WHERE id=?1 AND kind='checkpoint_branch'",
            [id],
            |row| Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
                row.get(7)?,
                row.get(8)?,
                row.get(9)?,
                row.get(10)?,
                row.get(11)?,
                row.get(12)?,
                row.get(13)?,
                row.get(14)?,
            )),
        )
        .optional());
    let Some((
        input,
        transport,
        tip,
        phase,
        task,
        rev,
        generation,
        common,
        state,
        sender_boot,
        sender_armed,
        sender_started,
        sender_process,
        observed_oid,
        lease_rejected,
    )) = row
    else {
        return Ok(None);
    };
    let input: TaskCheckpointInput = decode_checkpoint(&input)?;
    let transport: FrozenGitFetch = decode_checkpoint(&transport)?;
    let phase: TaskCheckpointPhase = decode_checkpoint(&phase)?;
    input.validate(&tip, &transport)?;
    let custody_matches = match (&phase, state.as_str()) {
        (TaskCheckpointPhase::Pin, "planned") => !sender_started && !sender_armed,
        (TaskCheckpointPhase::Pin, "sending") => sender_started && sender_armed,
        (TaskCheckpointPhase::Pinned, "planned") | (TaskCheckpointPhase::PinFailed, "failed") => {
            sender_started && !sender_armed
        }
        (TaskCheckpointPhase::Send { .. } | TaskCheckpointPhase::Release { .. }, "planned") => {
            !sender_started && !sender_armed
        }
        (
            TaskCheckpointPhase::Send { .. } | TaskCheckpointPhase::Release { .. },
            "sending" | "unknown",
        ) => sender_started && sender_armed,
        (TaskCheckpointPhase::Released { .. }, "done") => sender_started && !sender_armed,
        (TaskCheckpointPhase::PublishedRetained { .. }, "done") => !sender_armed,
        (TaskCheckpointPhase::Skipped { .. }, "cancelled") => !sender_started && !sender_armed,
        (TaskCheckpointPhase::Retained { .. }, "failed") => !sender_armed,
        _ => false,
    } && sender_boot.is_some() == sender_armed
        && (sender_process.is_none() || sender_armed);
    let remote_receipt_matches = match &phase {
        TaskCheckpointPhase::Release { observed_tip }
        | TaskCheckpointPhase::Released { observed_tip }
        | TaskCheckpointPhase::PublishedRetained { observed_tip, .. } => {
            observed_tip == &tip && observed_oid.as_deref() == Some(tip.as_str())
        }
        _ => observed_oid.is_none(),
    };
    if input.scope.task != task
        || input.scope.rev != rev
        || input.scope.r#gen != generation
        || input.scope.op_id != id
        || transport.common_dir != common
        || !custody_matches
        || !remote_receipt_matches
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Checkpoint journal and frozen identity differ",
        ));
    }
    Ok(Some(TaskCheckpointStep {
        input,
        transport,
        tip,
        phase,
        lease_rejected,
        sender_boot,
        sender_armed,
        sender_started,
        sender_process: sender_process
            .as_deref()
            .map(decode_checkpoint)
            .transpose()?,
    }))
}

fn decode_checkpoint<T: serde::de::DeserializeOwned>(raw: &str) -> Result<T> {
    serde_json::from_str(raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid retained checkpoint Step",
        )
    })
}
