use super::persistence::removal_marker;
use super::preparation::preparation_command;
use super::recovery::{request_workspace_cancel_tx, settle_workspace_cancel_tx};
use super::*;
use crate::lifecycle::cancel_unstarted_resume_input_tx;

enum WorkspaceAction {
    Creation(Result<()>),
    CancelRequest(String),
    Cancel(String),
    Removal(WorkspaceRemovalOutcome),
}

impl Store {
    pub fn settle_workspace_creation(
        &mut self,
        command: &str,
        target_generation: i64,
        outcome: Result<()>,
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
                || has_in_flight_stop_tx(&tx, agent_num, old_generation)?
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
        now: i64,
    ) -> Result<Change<WorkspacePreparation>> {
        self.workspace_action(
            start_command,
            target_generation,
            WorkspaceAction::Cancel(stop_command.to_owned()),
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
        let record = load_command_record(&tx, command_id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace command was not found"))?;
        let command = &record.command;
        let agent_num = record
            .target
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "workspace command has no Agent"))?;
        let mut workspace = load_workspace(&tx, agent_num)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "workspace preparation was not found")
        })?;
        let old = workspace.clone();
        let cancel = matches!(
            &action,
            WorkspaceAction::Cancel(_) | WorkspaceAction::CancelRequest(_)
        );
        let removal = matches!(&action, WorkspaceAction::Removal(_));
        if workspace.target_generation != target
            || (!removal && workspace.start_command_id != command_id)
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "workspace command or target generation changed",
            ));
        }
        let mut events = Vec::new();
        match action {
            WorkspaceAction::CancelRequest(stop) => {
                request_workspace_cancel_tx(&tx, &mut workspace, &stop, now, &mut events)?
            }
            WorkspaceAction::Cancel(stop) => {
                workspace = settle_workspace_cancel_tx(&tx, &old, &stop, now, &mut events)?
            }
            WorkspaceAction::Creation(result) => {
                preparation_command(&tx, &old)?;
                if !matches!(command.state, CommandState::Accepted | CommandState::Queued)
                    || old.phase != WorkspacePhase::Creating
                    || workspace_cancel_requested(&old)
                {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "Workspace start is no longer pending",
                    ));
                }
                workspace.updated_at = now;
                match result {
                    Ok(()) => workspace.phase = WorkspacePhase::Ready,
                    Err(error) => {
                        workspace.phase = if error.code == ErrorCode::AlreadyExists {
                            WorkspacePhase::Removed
                        } else {
                            WorkspacePhase::Failed
                        };
                        workspace.outcome = Some(json!({"stage":"creation","result":{
                            "state":"failed","code":error.code,"message":error.message,
                            "where":"store.dispatch.workspace_gate","origin":"swarm"
                        }}));
                        settle_preparation_command(
                            &tx,
                            &workspace,
                            CommandState::Failed,
                            now,
                            &mut events,
                        )?;
                    }
                }
            }
            WorkspaceAction::Removal(outcome) => {
                if command.verb != "worktree.remove"
                    || old.removal_id() != Some(command_id)
                    || old.phase != WorkspacePhase::Removing
                {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "Worktree is not pending removal",
                    ));
                }
                let marker = removal_marker(&tx, agent_num, &workspace, command_id, &outcome)?;
                let state = match outcome {
                    WorkspaceRemovalOutcome::Removed { .. } => {
                        workspace.phase = WorkspacePhase::Removed;
                        db!(agent_edits::delete_workspace_edits_tx(
                            &tx,
                            &workspace.worktree_path
                        ));
                        CommandState::Applied
                    }
                    WorkspaceRemovalOutcome::Failed { .. } => {
                        workspace.phase = if old
                            .outcome
                            .as_ref()
                            .is_some_and(|v| v["previous_phase"] == "failed")
                        {
                            WorkspacePhase::Failed
                        } else {
                            WorkspacePhase::Ready
                        };
                        CommandState::Failed
                    }
                };
                write_command_state(&tx, command_id, state, Some(&marker), None, now)?;
                events.push(insert_daemon_command_event(
                    &tx,
                    now,
                    &format!("command.{}", state.as_str()),
                    Some(agent_num),
                    command.generation,
                    command_id,
                    json!({"command_id":command_id,"outcome":marker}),
                )?);
                workspace.outcome = Some(marker);
                workspace.updated_at = now;
            }
        }
        if !cancel {
            persist_workspace(&tx, &old, &workspace)?;
            events.push(workspace_event(&tx, &workspace, now)?);
            if removal && workspace.phase == WorkspacePhase::Removed {
                close_finished_workspace_process_source(&tx, agent_num, target, now, &mut events)?;
            }
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change {
            value: workspace,
            events,
        })
    }
}
