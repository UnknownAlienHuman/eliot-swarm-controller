use super::preparation::preparation_command;
use super::removal::require_no_unsettled_workspace_writer;
use super::*;

pub(crate) fn preserve_native_git_write_marker(previous: Option<&Value>, outcome: &mut Value) {
    if let Some(marker) = previous.and_then(|value| value.get("native_git_write_dispatched")) {
        outcome["native_git_write_dispatched"] = marker.clone();
    }
}

fn set_workspace_git_effect_marker(
    workspace: &mut WorkspacePreparation,
    removal_tip: Option<&str>,
    now: i64,
) -> Result<()> {
    let marker = workspace
        .outcome
        .as_mut()
        .and_then(Value::as_object_mut)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "workspace outcome is not an object",
            )
        })?;
    marker.insert("native_git_write_dispatched".to_owned(), Value::Bool(true));
    if let Some(tip) = removal_tip {
        marker.insert("branch_tip_before_remove".to_owned(), json!(tip));
    }
    workspace.updated_at = now;
    Ok(())
}

pub(crate) fn preserve_worktree_creation_identity(previous: Option<&Value>, outcome: &mut Value) {
    let prior = previous
        .and_then(|value| value.get("worktree_identity"))
        .and_then(Value::as_str)
        .or_else(|| {
            previous
                .and_then(|value| value.get("result"))
                .and_then(|result| result.get("worktree_identity"))
                .and_then(Value::as_str)
        });
    let current = outcome
        .get("result")
        .and_then(|result| result.get("worktree_identity"))
        .and_then(Value::as_str);
    if let Some(identity) = prior.or(current) {
        outcome["worktree_identity"] = Value::String(identity.to_owned());
    }
}

pub(crate) fn preserve_workspace_stop_id(previous: Option<&Value>, outcome: &mut Value) {
    if let Some(id) = previous.and_then(|value| value["stop_command_id"].as_str()) {
        outcome["stop_command_id"] = json!(id);
    }
}

impl Store {
    /// Retain original filesystem permissions before changing them, using the
    /// same removal row and command identity. Clear after exact ACL restoration.
    pub fn set_workspace_removal_write_guard(
        &mut self,
        expected: &WorkspacePreparation,
        command_id: &str,
        guard: Option<Value>,
    ) -> Result<WorkspacePreparation> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let agent = parse_agent_id(&expected.agent)?;
        let old = load_workspace(&tx, agent)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace preparation disappeared"))?;
        let mut next = old.clone();
        let outcome = next
            .outcome
            .as_mut()
            .and_then(Value::as_object_mut)
            .ok_or_else(|| Error::new(ErrorCode::BadState, "workspace removal marker is absent"))?;
        if old.target_generation != expected.target_generation
            || old.worktree_path != expected.worktree_path
            || !matches!(
                old.phase,
                WorkspacePhase::Removing | WorkspacePhase::Unknown
            )
            || outcome.get("stage").and_then(Value::as_str) != Some("removal")
            || outcome.get("command_id").and_then(Value::as_str) != Some(command_id)
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "workspace removal marker changed",
            ));
        }
        if let Some(guard) = guard {
            if old.phase != WorkspacePhase::Removing
                || outcome.contains_key("removal_write_guard")
                || encode_json(&guard)?.len() > MAX_WORKTREE_ACL_JOURNAL_BYTES
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "workspace write guard cannot be retained",
                ));
            }
            outcome.insert("removal_write_guard".to_owned(), guard);
        } else {
            outcome.remove("removal_write_guard");
        }
        persist_workspace(&tx, &old, &next)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(next)
    }

    /// Reserve one native managed-worktree Git mutator after read-only preflight.
    /// The durable outcome marker is committed before the caller may spawn Git.
    pub fn begin_workspace_git_effect(
        &mut self,
        command_id: &str,
        expected: &WorkspacePreparation,
        removal_tip: Option<&str>,
        now: i64,
    ) -> Result<WorkspaceGitReservation> {
        self.ensure_writer_healthy()?;
        let result = self.begin_workspace_git_effect_inner(command_id, expected, removal_tip, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn begin_workspace_git_effect_inner(
        &mut self,
        command_id: &str,
        expected: &WorkspacePreparation,
        removal_tip: Option<&str>,
        now: i64,
    ) -> Result<WorkspaceGitReservation> {
        require_nonempty(command_id, "command_id")?;
        validate_ulid(command_id)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let agent_num = parse_agent_id(&expected.agent)?;
        let workspace = load_workspace(&tx, agent_num)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "workspace preparation was not found")
        })?;
        if workspace != *expected {
            return Err(Error::new(
                ErrorCode::BadState,
                "workspace preparation changed before native Git reservation",
            ));
        }
        cleanup::require_cache_workspace_unreserved(&tx, &workspace.worktree_path)?;
        let command = load_command_record(&tx, command_id)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, "workspace Git command was not found")
        })?;
        if command.target != Some(agent_num) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "workspace Git command targets another Agent",
            ));
        }
        project_assignment::check_dispatch(&tx, &command)?;
        let outcome = workspace.outcome.as_ref();
        let stage = outcome
            .and_then(|value| value.get("stage"))
            .and_then(Value::as_str);
        let reuse = outcome
            .and_then(|value| value.get("reuse"))
            .and_then(Value::as_bool)
            == Some(true);
        let resume_previous = outcome
            .and_then(|value| value.get("resume_previous"))
            .is_some();
        if reuse && resume_previous {
            return Err(Error::new(
                ErrorCode::BadState,
                "retained Resume readback does not start a native Git mutation",
            ));
        }
        let creation_identity = stage == Some("creation")
            && workspace.start_command_id == command_id
            && command.command.verb == "launch"
            && !reuse;
        let removal_identity = stage == Some("removal")
            && outcome
                .and_then(|value| value.get("command_id"))
                .and_then(Value::as_str)
                == Some(command_id)
            && command.command.verb == "worktree.remove";
        if !creation_identity && !removal_identity {
            return Err(Error::new(
                ErrorCode::BadState,
                "native Git reservation requires its exact workspace create or remove",
            ));
        }
        if removal_identity != removal_tip.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "only a removal requires its verified branch tip",
            ));
        }
        if let Some(tip) = removal_tip {
            validate_git_oid(tip)?;
        }

        if removal_identity {
            let agent = load_agent_by_num(&tx, agent_num)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace owner was not found"))?;
            if command.command.generation != Some(agent.generation)
                || workspace.target_generation != agent.generation
                || !agent.is_terminal()
                || agent.active_turn.is_some()
                || command.expected_turn_id.is_some()
                || command.command.request_id.is_some()
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "worktree removal no longer targets its terminal workspace generation",
                ));
            }
            require_no_unsettled_workspace_writer(&tx, &agent)?;
            let cleanup_mode = command.command.args["cleanup_mode"].as_str();
            if cleanup_mode == Some("automatic_early") && agent.state != AgentState::Stopped {
                return Err(Error::new(
                    ErrorCode::AgentNotTerminal,
                    "early reclaim requires a stopped Agent generation",
                ));
            }
            if cleanup_mode == Some("automatic_early") && crate::has_unknown_gate(&tx, agent_num)? {
                return Err(Error::new(
                    ErrorCode::AgentNotQuiescent,
                    "early reclaim found an unresolved command or turn",
                ));
            }
            if matches!(cleanup_mode, Some("automatic" | "automatic_early")) {
                crate::child_cleanup::require_automatic_removal_tx(
                    &tx, &agent, &workspace, command_id, now,
                )?;
            }
        } else {
            if preparation_command(&tx, &workspace)?.0.command.id != command_id {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "workspace start command changed before native Git reservation",
                ));
            }
        }

        let native_phase = matches!(
            workspace.phase,
            WorkspacePhase::Creating | WorkspacePhase::Removing | WorkspacePhase::Unknown
        );
        match outcome
            .and_then(|value| value.get("native_git_write_dispatched"))
            .and_then(Value::as_bool)
        {
            Some(true) if native_phase => {
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(WorkspaceGitReservation::MayHaveBegun);
            }
            None if native_phase => {
                // Old in-flight rows have no explicit no-dispatch proof.
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(WorkspaceGitReservation::MayHaveBegun);
            }
            Some(false) => {}
            Some(true) | None => {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "workspace Git marker is outside a native creation/removal phase",
                ));
            }
        }

        let eligible = if creation_identity {
            workspace.phase == WorkspacePhase::Creating
                && matches!(command.state, CommandState::Accepted | CommandState::Queued)
        } else {
            workspace.phase == WorkspacePhase::Removing && command.state == CommandState::Dispatched
        };
        if !eligible {
            return Err(Error::new(
                ErrorCode::BadState,
                "workspace Git command is not at its native mutation boundary",
            ));
        }
        projects::validate_project_command_dispatch_tx(&tx, &command)?;
        if repo_git_write_conflicts_tx(&tx, command_id, &workspace.repo_common_dir)? {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(WorkspaceGitReservation::Deferred);
        }

        // Planned cleanup may have already retired tagged caches. This
        // last-chance no-write veto is for the ordinary removal path.
        if removal_identity
            && command.command.args["cleanup_mode"].is_null()
            && command.command.args["expected_tip"].is_null()
        {
            match crate::work_truth::require_workspace_agents_idle(
                &tx,
                &workspace.worktree_path,
                Some(agent_num),
            ) {
                Ok(()) => {}
                Err(error) if error.code == ErrorCode::Busy => {
                    commit_transaction(tx, &self.write_faulted)?;
                    return Ok(WorkspaceGitReservation::OverlappingAgent);
                }
                Err(error) => return Err(error),
            }
        }

        let mut reserved = workspace.clone();
        set_workspace_git_effect_marker(&mut reserved, removal_tip, now)?;
        persist_workspace(&tx, &workspace, &reserved)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(WorkspaceGitReservation::Reserved)
    }
}
