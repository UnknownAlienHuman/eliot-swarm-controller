use super::persistence::{apply_removed_workspace, removal_marker};
use super::preparation::{preparation_command, require_workspace_sources_ready_for};
use super::recovery::{
    request_workspace_cancel_tx, settle_workspace_cancel_tx, workspace_cancel_marker,
};
use super::*;
use crate::lifecycle::cancel_unstarted_resume_input_tx;

struct CheckoutEvidence<'a> {
    target: &'a str,
    git_checkout: Option<&'a core::WorkspaceGitCheckout>,
    native_event_seq: Option<i64>,
    native_start_seq: Option<i64>,
    native_generation: Option<i64>,
    native_at_ms: Option<i64>,
    native_started_at_ms: Option<i64>,
}

fn valid_checkout_evidence(
    tx: &Transaction<'_>,
    agent: i64,
    workspace: &str,
    evidence: CheckoutEvidence<'_>,
) -> Result<bool> {
    if let Some(proof) = evidence.git_checkout {
        validate_git_oid(&proof.head)?;
        let Some(generation) = evidence.native_generation else {
            return Ok(false);
        };
        // The workspace manager matches the live checkout and its reflog to
        // the receipt. Confirm the process that could have emitted the receipt.
        return tx
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM commands
              WHERE id=?1 AND target=?2 AND generation=?3 AND state='applied'
                AND verb IN ('launch','resume') AND created_at<=?4)",
                params![
                    proof.start_command_id,
                    agent,
                    generation,
                    proof.at_ms.saturating_add(999)
                ],
                |row| row.get(0),
            )
            .map_err(sql_error!());
    }
    let (
        Some(terminal_seq),
        Some(start_seq),
        Some(generation),
        Some(completed_at),
        Some(started_at),
    ) = (
        evidence.native_event_seq,
        evidence.native_start_seq,
        evidence.native_generation,
        evidence.native_at_ms,
        evidence.native_started_at_ms,
    )
    else {
        return Ok(false);
    };
    if start_seq >= terminal_seq {
        return Ok(false);
    }
    let pair: Option<(String, i64, String)> = tx
        .query_row(
            "SELECT s.data, s.ts, c.data FROM events s JOIN events c
               ON s.agent = c.agent AND s.generation = c.generation
             WHERE s.seq = ?1 AND c.seq = ?2 AND s.agent = ?3 AND s.generation = ?4
               AND s.source = 'stream' AND c.source = 'stream'
               AND s.native_id IS NOT NULL AND c.native_id IS NOT NULL
               AND s.kind = 'tool.started' AND c.kind = 'tool.completed'",
            params![start_seq, terminal_seq, agent, generation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((start, start_ts, terminal)) = pair else {
        return Ok(false);
    };
    let start: Value = serde_json::from_str(&start).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "invalid persisted native tool start",
        )
    })?;
    let terminal: Value = serde_json::from_str(&terminal).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "invalid persisted native tool completion",
        )
    })?;
    Ok(
        native_branch_checkout(&start, &terminal, start_ts).is_some_and(|checkout| {
            checkout_target_matches(&checkout, evidence.target)
                && core::workspace_path_key(&checkout.cwd) == core::workspace_path_key(workspace)
                && checkout.started_at_ms == started_at
                && checkout.completed_at_ms == completed_at
        }),
    )
}

fn valid_branch_switch_evidence(
    tx: &Transaction<'_>,
    agent: i64,
    drift: &core::WorkspaceBranchDrift,
    workspace: &str,
) -> Result<bool> {
    if drift.native_from_branch.as_deref() == Some(drift.observed_branch.as_str()) {
        return Ok(false);
    }
    valid_checkout_evidence(
        tx,
        agent,
        workspace,
        CheckoutEvidence {
            target: &drift.observed_branch,
            git_checkout: drift.git_checkout.as_ref(),
            native_event_seq: drift.native_event_seq,
            native_start_seq: drift.native_start_seq,
            native_generation: drift.native_generation,
            native_at_ms: drift.native_at_ms,
            native_started_at_ms: drift.native_started_at_ms,
        },
    )
}

fn prior_workspace_ready_result(workspace: &WorkspacePreparation) -> Option<&Value> {
    let outcome = workspace
        .outcome
        .as_ref()?
        .get("resume_previous")?
        .get("outcome")?;
    (outcome["stage"] == "creation")
        .then(|| outcome.get("result"))
        .flatten()
        .filter(|result| {
            matches!(
                result["state"].as_str(),
                Some("verified" | "verified_detached")
            )
        })
        .or_else(|| outcome.get("verified_creation"))
}

fn prior_workspace_head_identity(
    workspace: &WorkspacePreparation,
) -> Option<core::WorkspaceHeadIdentity> {
    let result = prior_workspace_ready_result(workspace)?;
    let head = result.get("head")?.as_str()?.to_owned();
    match result.get("state")?.as_str()? {
        "verified" => Some(core::WorkspaceHeadIdentity::Symbolic {
            branch: result.get("branch")?.as_str()?.to_owned(),
            head,
        }),
        "verified_detached" => Some(core::WorkspaceHeadIdentity::Detached { head }),
        _ => None,
    }
}

fn prior_workspace_detached_drift(
    workspace: &WorkspacePreparation,
) -> Option<core::WorkspaceDetachedDrift> {
    let result = prior_workspace_ready_result(workspace)?;
    (result["state"] == "verified_detached")
        .then(|| result.get("checkout_drift"))
        .flatten()
        .and_then(|drift| serde_json::from_value(drift.clone()).ok())
}

fn prior_detached_start_applied(
    tx: &Transaction<'_>,
    agent: i64,
    workspace: &WorkspacePreparation,
) -> Result<bool> {
    let Some(start) = workspace
        .outcome
        .as_ref()
        .and_then(|outcome| outcome["resume_previous"]["start_command_id"].as_str())
    else {
        return Ok(false);
    };
    tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM commands
         WHERE id=?1 AND target=?2 AND generation=?3 AND state='applied'
           AND verb IN ('launch','resume'))",
        params![start, agent, workspace.target_generation.saturating_sub(1)],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

fn preserve_verified_creation(previous: Option<&Value>, outcome: &mut Value) {
    // Setup receipts replace result; retain the creation readback for later
    // branch-scoped reads and resume verification.
    let current = (outcome["stage"] == "creation")
        .then(|| outcome.get("result"))
        .flatten()
        .filter(|result| {
            matches!(
                result["state"].as_str(),
                Some("verified" | "verified_detached")
            )
        });
    let prior = previous.and_then(|value| {
        (value["stage"] == "creation")
            .then(|| value.get("result"))
            .flatten()
            .filter(|result| {
                matches!(
                    result["state"].as_str(),
                    Some("verified" | "verified_detached")
                )
            })
            .or_else(|| value.get("verified_creation"))
    });
    if let Some(verified) = current.or(prior) {
        outcome["verified_creation"] = verified.clone();
    }
}

enum WorkspaceAction {
    Creation(WorkspaceCreationOutcome),
    Begin(usize),
    Setup(usize, WorkspaceSetupOutcome),
    CancelRequest(String),
    Cancel(String, WorkspaceCancelOutcome),
    Removal(WorkspaceRemovalOutcome),
}

impl Store {
    pub fn settle_workspace_creation(
        &mut self,
        command: &str,
        target_generation: i64,
        outcome: WorkspaceCreationOutcome,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            command,
            target_generation,
            WorkspaceAction::Creation(outcome),
            now,
        )
    }

    /// Withdraw an exact managed resume before native dispatch. This remains
    /// available after Project authority changes because it removes an effect
    /// already admitted; it does not authorize a new effect.
    pub fn reject_workspace_resume(
        &mut self,
        command_id: &str,
        error_outcome: &Value,
        now: i64,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            require_nonempty(command_id, "command_id")?;
            let reason = error_outcome
                .get("reason")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::new(ErrorCode::Invalid, "rejection requires a reason"))?;
            require_nonempty(reason, "reason")?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let record = load_command_record(&tx, command_id)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace resume was not found"))?;
            if record.command.verb != "resume"
                || !matches!(record.state, CommandState::Accepted | CommandState::Queued)
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "only an accepted or queued workspace resume can be withdrawn",
                ));
            }
            let agent_num = record.target.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "workspace resume has no Agent")
            })?;
            let old_generation = record.command.generation.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "workspace resume has no retained generation",
                )
            })?;
            let next_generation = old_generation.checked_add(1).ok_or_else(|| {
                Error::new(ErrorCode::StaleGeneration, "resume generation overflow")
            })?;
            let workspace = load_workspace(&tx, agent_num)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleGeneration,
                    "resume workspace marker is absent",
                )
            })?;
            if workspace.start_command_id != command_id
                || workspace.target_generation != next_generation
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "resume no longer owns the exact next-generation workspace marker",
                ));
            }
            let (prepared, agent) = preparation_command(&tx, &workspace)?;
            if prepared.command.id != command_id
                || prepared.state != record.state
                || agent.generation != old_generation
                || !agent.is_terminal()
                || agent.active_turn.is_some()
                || has_pending_resume_tx(&tx, agent_num, old_generation, command_id)?
                || stop_fences_resume_tx(&tx, agent_num, old_generation)?
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "resume withdrawal requires its retained terminal generation without uncertain custody",
                ));
            }

            let mut outcome = error_outcome.clone();
            outcome["stage"] = json!("workspace_resume_rejected");
            outcome["native_dispatched"] = json!(false);
            outcome["target_generation"] = json!(next_generation);
            if encode_json(&outcome)?.len() > MAX_EVENT_BYTES {
                return Err(Error::new(
                    ErrorCode::FrameTooLarge,
                    "workspace resume rejection exceeds 64 KiB",
                ));
            }
            update_command_state(
                &tx,
                command_id,
                CommandState::Rejected,
                Some(&outcome),
                None,
                now,
            )?;
            let mut events = vec![insert_daemon_command_event(
                &tx,
                now,
                "command.rejected",
                Some(agent_num),
                Some(old_generation),
                command_id,
                json!({"command_id": command_id, "outcome": outcome}),
            )?];
            let restored = cancel_unstarted_resume_input_tx(
                &tx,
                agent_num,
                command_id,
                reason,
                now,
                &mut events,
                false,
            )?;
            if restored.is_none() {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "managed resume withdrawal lost its workspace marker",
                ));
            }
            if record.command.principal == "owner" {
                let agent_id = &agent.id;
                let detail = outcome["message"].as_str().unwrap_or(reason);
                let owner_action = if matches!(
                    reason,
                    "workspace_branch_unattributed" | "workspace_branch_other_agent"
                ) {
                    format!(
                        "In the retained worktree, preserve your changes and switch back to the expected branch. Then run swarm resume {agent_id}."
                    )
                } else {
                    format!(
                        "Inspect the refusal with swarm cmd show {command_id}. Correct the workspace precondition, then run swarm resume {agent_id}."
                    )
                };
                let wait = core::api::OwnerWait {
                    reason: reason.to_owned(),
                    next_step: format!(
                        "Resume for Agent {agent_id} was refused before native dispatch. {}. The daemon will not retry it automatically.",
                        core::bound_chars(detail, 1024).trim_end_matches('.')
                    ),
                    next_at_ms: None,
                    owner_action: Some(owner_action),
                };
                crate::coordination::sync_owner_wait_tx(
                    &tx,
                    &format!("workspace-resume:{agent_id}"),
                    Some(&wait),
                    now,
                )?;
            }
            let command = load_command(&tx, command_id)?
                .ok_or_else(|| Error::new(ErrorCode::Internal, "withdrawn resume disappeared"))?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change {
                value: command,
                events,
            })
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn begin_workspace_setup(
        &mut self,
        command: &str,
        target_generation: i64,
        index: usize,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            command,
            target_generation,
            WorkspaceAction::Begin(index),
            now,
        )
    }

    pub fn settle_workspace_setup(
        &mut self,
        command: &str,
        target_generation: i64,
        index: usize,
        outcome: WorkspaceSetupOutcome,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            command,
            target_generation,
            WorkspaceAction::Setup(index, outcome),
            now,
        )
    }

    pub fn request_workspace_cancel(
        &mut self,
        stop_command: &str,
        start_command: &str,
        target_generation: i64,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            start_command,
            target_generation,
            WorkspaceAction::CancelRequest(stop_command.to_owned()),
            now,
        )
    }

    pub fn settle_workspace_cancel(
        &mut self,
        stop_command: &str,
        start_command: &str,
        target_generation: i64,
        outcome: WorkspaceCancelOutcome,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            start_command,
            target_generation,
            WorkspaceAction::Cancel(stop_command.to_owned(), outcome),
            now,
        )
    }

    pub fn settle_workspace_removal(
        &mut self,
        command: &str,
        target_generation: i64,
        outcome: WorkspaceRemovalOutcome,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            command,
            target_generation,
            WorkspaceAction::Removal(outcome),
            now,
        )
    }

    fn workspace_action(
        &mut self,
        command: &str,
        target: i64,
        action: WorkspaceAction,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.ensure_writer_healthy()?;
        let result = self.workspace_action_inner(command, target, action, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn workspace_action_inner(
        &mut self,
        command_id: &str,
        target: i64,
        action: WorkspaceAction,
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let command = load_command_record(&tx, command_id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace command was not found"))?;
        let agent_num = command
            .target
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "workspace command has no Agent"))?;
        let mut workspace = load_workspace(&tx, agent_num)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "workspace preparation was not found")
        })?;
        let old = workspace.clone();
        let removal = matches!(&action, WorkspaceAction::Removal(_));
        if workspace.target_generation != target
            || (!removal && workspace.start_command_id != command_id)
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "workspace command or target generation changed",
            ));
        }
        let reuse = workspace
            .outcome
            .as_ref()
            .and_then(|value| value.get("reuse"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let resume_previous = workspace
            .outcome
            .as_ref()
            .and_then(|value| value.get("resume_previous"))
            .cloned();
        let action = match action {
            WorkspaceAction::Begin(index) => {
                project_assignment::check_dispatch(&tx, &command)?;
                if workspace.phase == WorkspacePhase::SetupRunning {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "setup entry already has a running marker; never spawn it again",
                    ));
                }
                if workspace.phase != WorkspacePhase::SetupReady
                    || index != workspace.setup_index
                    || index >= workspace.frozen_setup.len()
                    || !matches!(command.state, CommandState::Accepted | CommandState::Queued)
                {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "setup requires the exact next unperformed entry",
                    ));
                }
                // The exact SetupReady owner can read its own checkout;
                // every other managed ancestor and cache fence still applies.
                match require_workspace_sources_ready_for(
                    &tx,
                    &workspace.repo_path,
                    std::slice::from_ref(&workspace.frozen_setup[index]),
                    Some(agent_num),
                ) {
                    Ok(()) => WorkspaceAction::Begin(index),
                    Err(error) if error.code == ErrorCode::BadState => WorkspaceAction::Setup(
                        index,
                        WorkspaceSetupOutcome::NotStarted {
                            code: "setup_source_not_ready".to_owned(),
                            message: error.message.to_string(),
                        },
                    ),
                    Err(error) => return Err(error),
                }
            }
            other => other,
        };
        let mut marker = match &action {
            WorkspaceAction::Creation(outcome) => {
                json!({"stage": "creation", "reuse": reuse, "result": outcome})
            }
            WorkspaceAction::Begin(index) => json!({"stage": "setup", "index": index}),
            WorkspaceAction::Setup(index, outcome) => {
                json!({"stage": "setup", "index": index, "result": outcome})
            }
            WorkspaceAction::CancelRequest(stop) => {
                json!({"stage": "cancel", "stop_command_id": stop, "cancel_requested": true})
            }
            WorkspaceAction::Cancel(stop, outcome) => {
                workspace_cancel_marker(&workspace, stop, outcome)?
            }
            WorkspaceAction::Removal(outcome) => {
                removal_marker(&tx, agent_num, &workspace, command_id, outcome)?
            }
        };
        preserve_native_git_write_marker(old.outcome.as_ref(), &mut marker);
        preserve_worktree_creation_identity(old.outcome.as_ref(), &mut marker);
        preserve_verified_creation(old.outcome.as_ref(), &mut marker);
        if reuse
            && matches!(
                &action,
                WorkspaceAction::Creation(_) | WorkspaceAction::Cancel(_, _)
            )
            && let Some(previous) = resume_previous
        {
            marker["resume_previous"] = previous;
        }
        if encode_json(&marker)?.len() > MAX_EVENT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "workspace outcome exceeds its bound",
            ));
        }
        if workspace.outcome.as_ref() == Some(&marker)
            && !matches!(
                &action,
                WorkspaceAction::Begin(_) | WorkspaceAction::CancelRequest(_)
            )
        {
            let mut events = Vec::new();
            if removal && workspace.phase == WorkspacePhase::Removed {
                close_finished_workspace_process_source(&tx, agent_num, target, now, &mut events)?;
            }
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value: workspace,
                events,
            });
        }
        let mut events = Vec::new();
        if let WorkspaceAction::CancelRequest(stop) = &action {
            request_workspace_cancel_tx(&tx, &mut workspace, stop, now, &mut events)?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value: workspace,
                events,
            });
        }
        if let WorkspaceAction::Cancel(stop_id, outcome) = &action {
            let workspace =
                settle_workspace_cancel_tx(&tx, &old, stop_id, outcome, marker, now, &mut events)?;
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change {
                value: workspace,
                events,
            });
        }
        let mut result_state = None;
        if removal {
            let agent = load_agent_by_num(&tx, agent_num)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace owner was not found"))?;
            if command.command.verb != "worktree.remove"
                || command.command.generation != Some(agent.generation)
                || !agent.is_terminal()
                || !matches!(
                    command.state,
                    CommandState::Dispatched | CommandState::Unknown
                )
                || !matches!(
                    workspace.phase,
                    WorkspacePhase::Removing | WorkspacePhase::Unknown
                )
                || workspace
                    .outcome
                    .as_ref()
                    .and_then(|value| value.get("stage"))
                    .and_then(Value::as_str)
                    != Some("removal")
                || workspace
                    .outcome
                    .as_ref()
                    .and_then(|value| value.get("command_id"))
                    .and_then(Value::as_str)
                    != Some(command_id)
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "removal settlement requires its exact removing/unknown marker",
                ));
            }
        } else {
            preparation_command(&tx, &workspace)?;
            if !matches!(
                command.state,
                CommandState::Accepted | CommandState::Queued | CommandState::Unknown
            ) {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "native start was already dispatched or settled",
                ));
            }
            if workspace_cancel_requested(&workspace)
                && !matches!(&action, WorkspaceAction::Cancel(_, _))
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "workspace cancellation is pending",
                ));
            }
        }
        match action {
            WorkspaceAction::Creation(outcome) => {
                let pending =
                    matches!(command.state, CommandState::Accepted | CommandState::Queued);
                let unknown = matches!(&outcome, WorkspaceCreationOutcome::Unknown { .. });
                let ready_resume_unknown = workspace.phase == WorkspacePhase::Ready
                    && command.command.verb == "resume"
                    && workspace.setup_index == workspace.frozen_setup.len()
                    && pending
                    && unknown;
                let manager_identity_unknown = command.command.verb == "launch"
                    && (command
                        .command
                        .args
                        .get(project_assignment::MANAGER_LAUNCH_ARG)
                        .is_some()
                        || command
                            .command
                            .args
                            .get(core::api::SWITCH_PROJECT_REVISION_ARG)
                            .is_some())
                    && matches!(
                        workspace.phase,
                        WorkspacePhase::Ready | WorkspacePhase::SetupReady
                    )
                    && pending
                    && unknown;
                let creation = workspace
                    .outcome
                    .as_ref()
                    .is_some_and(|value| value["stage"] == "creation");
                if manager_identity_unknown || (ready_resume_unknown && !(reuse && creation)) {
                    // A lost identity after verified creation is distinct
                    // from unknown creation. It cannot reopen setup.
                    marker["stage"] = json!("identity");
                } else if !(matches!(
                    workspace.phase,
                    WorkspacePhase::Creating | WorkspacePhase::Unknown
                ) || ready_resume_unknown)
                    || !creation
                    || workspace.setup_index
                        != if reuse {
                            workspace.frozen_setup.len()
                        } else {
                            0
                        }
                {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "creation readback cannot resolve an unknown setup/removal",
                    ));
                }
                match outcome {
                    WorkspaceCreationOutcome::Verified {
                        repo_path,
                        repo_common_dir,
                        worktree_path,
                        branch,
                        head,
                        worktree_identity,
                        branch_drift,
                    } => {
                        if worktree_identity
                            .as_deref()
                            .is_some_and(|identity| identity.trim().is_empty())
                            || (reuse && worktree_identity.is_some())
                        {
                            return Err(Error::new(
                                ErrorCode::IdentityChanged,
                                "workspace creation identity is invalid for this readback",
                            ));
                        }
                        validate_git_oid(&head)?;
                        let branch_identity_valid = match branch_drift {
                            Some(drift) => {
                                let owner = load_agent_by_num(&tx, agent_num)?;
                                let prior_generation_branch = workspace
                                    .outcome
                                    .as_ref()
                                    .and_then(|value| value.get("resume_previous"))
                                    .and_then(|value| value.get("outcome"))
                                    .and_then(|value| {
                                        value
                                            .get("verified_creation")
                                            .or_else(|| value.get("result"))
                                    })
                                    .and_then(|value| value.get("branch"))
                                    .and_then(Value::as_str);
                                reuse
                                    && command.command.verb == "resume"
                                    && matches!(
                                        command.state,
                                        CommandState::Accepted | CommandState::Queued
                                    )
                                    && drift.original_branch == workspace.requested_branch
                                    && drift.observed_branch == branch
                                    && drift.prior_generation_branch.as_deref()
                                        == prior_generation_branch
                                    && core::api::validate_integration_branch(
                                        &drift.observed_branch,
                                    )
                                    .is_ok()
                                    && drift.native_generation.is_some_and(|generation| {
                                        generation <= command.command.generation.unwrap_or(-1)
                                    })
                                    && valid_branch_switch_evidence(
                                        &tx,
                                        agent_num,
                                        drift.as_ref(),
                                        &workspace.worktree_path,
                                    )?
                                    && owner.is_some_and(|agent| {
                                        command.command.generation == Some(agent.generation)
                                            && agent.is_terminal()
                                            && agent.active_turn.is_none()
                                            && agent.workspace.as_deref()
                                                == Some(workspace.worktree_path.as_str())
                                    })
                            }
                            None => branch == workspace.requested_branch,
                        };
                        if repo_path != workspace.repo_path
                            || repo_common_dir != workspace.repo_common_dir
                            || worktree_path != workspace.worktree_path
                            || !branch_identity_valid
                            || (!reuse && head != workspace.base_oid)
                        {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                format!(
                                    "worktree readback does not match its frozen identity: original branch '{}' and observed branch '{}'",
                                    workspace.requested_branch, branch
                                ),
                            ));
                        }
                        workspace.phase = if workspace.setup_index == workspace.frozen_setup.len() {
                            WorkspacePhase::Ready
                        } else {
                            WorkspacePhase::SetupReady
                        };
                        if command.state == CommandState::Unknown {
                            if command
                                .command
                                .args
                                .get(project_assignment::MANAGER_LAUNCH_ARG)
                                .is_some()
                                || command
                                    .command
                                    .args
                                    .get(core::api::SWITCH_PROJECT_REVISION_ARG)
                                    .is_some()
                            {
                                project_assignment::check_dispatch(&tx, &command)?;
                            }
                            if !core::workspace_preparation_transition_allowed(
                                command.state,
                                CommandState::Accepted,
                            ) {
                                return Err(Error::new(
                                    ErrorCode::BadState,
                                    "workspace creation readback transition is not allowed",
                                ));
                            }
                            write_command_state(
                                &tx,
                                command_id,
                                CommandState::Accepted,
                                None,
                                None,
                                now,
                            )?;
                            events.push(insert_daemon_command_event(
                                &tx,
                                now,
                                "command.accepted",
                                Some(agent_num),
                                command.command.generation,
                                command_id,
                                json!({"command_id": command_id, "reason": "exact_workspace_creation_readback"}),
                            )?);
                        }
                    }
                    WorkspaceCreationOutcome::VerifiedDetached {
                        repo_path,
                        repo_common_dir,
                        worktree_path,
                        head,
                        worktree_identity,
                        checkout_drift,
                    } => {
                        validate_git_oid(&head)?;
                        let prior = prior_workspace_head_identity(&workspace);
                        let prior_detached_proof = prior_workspace_detached_drift(&workspace);
                        let owner = load_agent_by_num(&tx, agent_num)?;
                        let owner_ready = owner.is_some_and(|agent| {
                            command.command.generation == Some(agent.generation)
                                && agent.is_terminal()
                                && agent.active_turn.is_none()
                                && agent.workspace.as_deref()
                                    == Some(workspace.worktree_path.as_str())
                        });
                        let identity_valid = match checkout_drift {
                            Some(drift) => {
                                let reflog_target = drift.reflog_to.as_bytes();
                                let inherited = matches!(
                                    prior,
                                    Some(core::WorkspaceHeadIdentity::Detached { .. })
                                ) && prior_detached_proof.as_ref() == Some(&drift);
                                let head_valid = if inherited {
                                    match prior.as_ref() {
                                        Some(core::WorkspaceHeadIdentity::Detached {
                                            head: prior_head,
                                        }) => {
                                            head == *prior_head
                                                || prior_detached_start_applied(
                                                    &tx, agent_num, &workspace,
                                                )?
                                        }
                                        _ => false,
                                    }
                                } else {
                                    prior.as_ref() == Some(&drift.prior)
                                        && (head == drift.reflog_to
                                            || prior_detached_start_applied(
                                                &tx, agent_num, &workspace,
                                            )?)
                                        && drift
                                            .git_checkout
                                            .as_ref()
                                            .is_none_or(|proof| proof.head == drift.reflog_to)
                                        && drift.native_generation == command.command.generation
                                };
                                drift.original_branch == workspace.requested_branch
                                    && !drift.reflog_from.is_empty()
                                    && drift.reflog_from != drift.reflog_to
                                    && (7..=64).contains(&reflog_target.len())
                                    && reflog_target.iter().all(u8::is_ascii_hexdigit)
                                    && head_valid
                                    && (!inherited
                                        || drift.native_generation.is_some_and(|generation| {
                                            generation < workspace.target_generation
                                        }))
                                    && valid_checkout_evidence(
                                        &tx,
                                        agent_num,
                                        &workspace.worktree_path,
                                        CheckoutEvidence {
                                            target: &drift.reflog_to,
                                            git_checkout: drift.git_checkout.as_ref(),
                                            native_event_seq: drift.native_event_seq,
                                            native_start_seq: drift.native_start_seq,
                                            native_generation: drift.native_generation,
                                            native_at_ms: drift.native_at_ms,
                                            native_started_at_ms: drift.native_started_at_ms,
                                        },
                                    )?
                            }
                            None => false,
                        };
                        if !reuse
                            || command.command.verb != "resume"
                            || !matches!(
                                command.state,
                                CommandState::Accepted | CommandState::Queued
                            )
                            || !owner_ready
                            || worktree_identity.is_some()
                            || repo_path != workspace.repo_path
                            || repo_common_dir != workspace.repo_common_dir
                            || worktree_path != workspace.worktree_path
                            || !identity_valid
                        {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "detached Workspace readback does not match its retained custody",
                            ));
                        }
                        workspace.phase = WorkspacePhase::Ready;
                    }
                    WorkspaceCreationOutcome::Failed { .. } => {
                        if old.phase == WorkspacePhase::Unknown
                            && (reuse || command.command.verb != "launch")
                        {
                            return Err(Error::new(
                                ErrorCode::Unknown,
                                "reused workspace creation cannot settle absent",
                            ));
                        }
                        workspace.phase = WorkspacePhase::Failed;
                        result_state = Some(CommandState::Failed);
                    }
                    WorkspaceCreationOutcome::Unknown { .. } => {
                        workspace.phase = WorkspacePhase::Unknown;
                        result_state = Some(CommandState::Unknown);
                    }
                }
            }
            WorkspaceAction::Begin(_) => workspace.phase = WorkspacePhase::SetupRunning,
            WorkspaceAction::Setup(index, outcome) => {
                let not_started = matches!(&outcome, WorkspaceSetupOutcome::NotStarted { .. });
                if !(workspace.phase == WorkspacePhase::SetupRunning
                    || not_started && workspace.phase == WorkspacePhase::SetupReady)
                    || index != workspace.setup_index
                    || index >= workspace.frozen_setup.len()
                    || !matches!(command.state, CommandState::Accepted | CommandState::Queued)
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "setup result does not match its live running marker",
                    ));
                }
                match outcome {
                    WorkspaceSetupOutcome::Succeeded => {
                        workspace.setup_index += 1;
                        workspace.phase = if workspace.setup_index == workspace.frozen_setup.len() {
                            WorkspacePhase::Ready
                        } else {
                            WorkspacePhase::SetupReady
                        };
                    }
                    WorkspaceSetupOutcome::Failed { exit_code: 0 } => {
                        return Err(Error::new(
                            ErrorCode::Invalid,
                            "zero exit code must use succeeded",
                        ));
                    }
                    WorkspaceSetupOutcome::Failed { .. }
                    | WorkspaceSetupOutcome::NotStarted { .. } => {
                        workspace.phase = WorkspacePhase::Failed;
                        result_state = Some(CommandState::Failed);
                    }
                    WorkspaceSetupOutcome::Unknown { .. } => {
                        workspace.phase = WorkspacePhase::Unknown;
                        result_state = Some(CommandState::Unknown);
                    }
                }
            }
            WorkspaceAction::Cancel(_, _) => {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "workspace cancellation requires its dedicated settlement path",
                ));
            }
            WorkspaceAction::Removal(outcome) => {
                let write_guard = old
                    .outcome
                    .as_ref()
                    .and_then(|value| value.get("removal_write_guard"));
                if write_guard.is_some()
                    && !matches!(outcome, WorkspaceRemovalOutcome::Unknown { .. })
                {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "workspace permissions are still unsettled",
                    ));
                }
                let state = match outcome {
                    WorkspaceRemovalOutcome::Removed { .. } => {
                        apply_removed_workspace(&tx, &mut workspace, &outcome)?;
                        CommandState::Applied
                    }
                    WorkspaceRemovalOutcome::Failed { .. } => {
                        let previous = workspace
                            .outcome
                            .as_ref()
                            .and_then(|value| value.get("previous_phase"))
                            .cloned()
                            .ok_or_else(|| {
                                Error::new(
                                    ErrorCode::SourceIntegrity,
                                    "removal has no previous preparation phase",
                                )
                            })?;
                        let previous: WorkspacePhase =
                            serde_json::from_value(previous).map_err(|_| {
                                Error::new(
                                    ErrorCode::SourceIntegrity,
                                    "invalid previous removal phase",
                                )
                            })?;
                        if !matches!(
                            previous,
                            WorkspacePhase::Ready
                                | WorkspacePhase::Failed
                                | WorkspacePhase::Unknown
                        ) {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "removal cannot restore an active or removed preparation",
                            ));
                        }
                        workspace.phase = previous;
                        CommandState::Failed
                    }
                    WorkspaceRemovalOutcome::Unknown { .. } => {
                        workspace.phase = WorkspacePhase::Unknown;
                        CommandState::Unknown
                    }
                };
                update_command_state(&tx, command_id, state, Some(&marker), None, now)?;
                events.push(insert_daemon_command_event(
                    &tx,
                    now,
                    &format!("command.{}", state.as_str()),
                    Some(agent_num),
                    command.command.generation,
                    command_id,
                    json!({"command_id": command_id, "outcome": marker}),
                )?);
                if let Some(write_guard) = write_guard {
                    marker["removal_write_guard"] = write_guard.clone();
                }
            }
            WorkspaceAction::CancelRequest(_) => unreachable!(),
        }
        workspace.outcome = Some(marker);
        workspace.updated_at = now;
        let mut restored_workspace = None;
        if let Some(state) = result_state {
            restored_workspace =
                settle_preparation_command(&tx, &workspace, state, now, &mut events)?;
        }
        if let Some(restored) = restored_workspace {
            workspace = restored;
        } else {
            persist_workspace(&tx, &old, &workspace)?;
            events.push(workspace_event(&tx, &workspace, now)?);
        }
        if removal && workspace.phase == WorkspacePhase::Removed {
            close_finished_workspace_process_source(&tx, agent_num, target, now, &mut events)?;
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change {
            value: workspace,
            events,
        })
    }
}
