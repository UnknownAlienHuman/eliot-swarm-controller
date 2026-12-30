//! Workspace custody attached to a Task Attempt's committed start.

use super::*;

impl Store {
    /// Read the Workspace attached to this Attempt from the shared custody
    /// view. The Attempt row owns the binding; this is only a projection.
    pub fn task_workspace_custody(
        &self,
        scope: &CommandScope,
    ) -> Result<Option<TaskWorkspaceCustody>> {
        self.ensure_committed_reads()?;
        Self::task_workspace_custody_on(&self.connection, scope)
    }

    /// Read the Agent-owned Attempt and its Workspace projection together.
    pub(crate) fn task_workspace_custody_on(
        conn: &Connection,
        scope: &CommandScope,
    ) -> Result<Option<TaskWorkspaceCustody>> {
        type WorkspaceRow = (
            String,
            Option<String>,
            String,
            i64,
            Option<String>,
            Option<String>,
            Option<String>,
        );
        let row: Option<WorkspaceRow> = db!(conn
            .query_row(
                "SELECT t.project_id,c.workspace_json,c.workspace_state,
                    c.workspace_ready,c.workspace_process_json,a.stop_proof_json,a.wip_json
             FROM task_attempts a JOIN tasks t ON t.id=a.task_id
             JOIN task_custody_with_workspace c
               ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
             WHERE a.task_id=?1 AND a.gen=?2 AND a.attempt_id=?3",
                params![scope.task, scope.r#gen, scope.attempt_id],
                |row| Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?
                )),
            )
            .optional());
        let Some((project_id, raw, state, ready, process, stop_proof, wip)) = row else {
            return Ok(None);
        };
        let Some(raw) = raw else { return Ok(None) };
        let start = task_start_scope_on(conn, &scope.attempt_id)?;
        let Some(attempt) = load_task_attempt_on(conn, &scope.task, scope.attempt_id.clone())?
        else {
            return Ok(None);
        };
        let readback: TaskWorkspaceReadback = tasks::decode(&raw)?;
        let task_definition = db!(conn.query_row("SELECT p.definition FROM export_pending p JOIN tasks t ON t.id=p.task_id AND t.rev=p.rev WHERE t.id=?1",[&scope.task],|r|r.get::<_,String>(0)).optional()).as_deref().map(tasks::decode).transpose()?;
        let workspace_process = process.as_deref().map(tasks::decode).transpose()?;
        let stop_proof = stop_proof.as_deref().map(tasks::decode).transpose()?;
        let wip = wip.as_deref().map(tasks::decode).transpose()?;
        Ok(Some(TaskWorkspaceCustody {
            scope: start,
            project_id,
            attempt,
            preparation: Some(readback.preparation),
            handoff: readback.handoff,
            ready: ready != 0,
            state,
            workspace_process,
            task_definition,
            stop_proof,
            wip,
        }))
    }

    /// Read in one committed snapshot for the current managed executor Workspace.
    /// It does not admit a checkpoint, freeze an origin or authorize a send.
    pub fn task_checkpoint_watch(&self, task: &str) -> Result<Option<TaskCheckpointWatch>> {
        self.ensure_committed_reads()?;
        task_checkpoint_watch_on(&self.connection, task)
    }

    /// Rebuild native ref hints after startup or EventBus lag. Only occupied
    /// Attempts are candidates; the exact point reader checks live authority.
    pub fn active_task_checkpoint_watches(&self) -> Result<Vec<TaskCheckpointWatch>> {
        self.ensure_committed_reads()?;
        let ids = {
            let mut query = db!(self.connection.prepare_cached(
                "SELECT t.id FROM task_attempts a INDEXED BY task_attempts_account_occupied
                 CROSS JOIN tasks t ON t.id=a.task_id AND t.gen=a.gen AND t.current_attempt_id=a.attempt_id
                 WHERE a.status IN ('starting','running','stopping','lost') AND a.status='running'
                   AND a.role='executor' AND t.status='running' AND t.kind='change'",
            ));
            let mut rows = db!(query.query([]));
            let mut ids = Vec::<String>::new();
            while let Some(row) = db!(rows.next()) {
                ids.push(db!(row.get(0)));
            }
            ids
        };
        let mut watches = Vec::new();
        for task in ids {
            if let Some(watch) = task_checkpoint_watch_on(&self.connection, &task)? {
                watches.push(watch);
            }
        }
        Ok(watches)
    }

    pub fn task_workspace_predecessor(
        &self,
        scope: &CommandScope,
        now: i64,
    ) -> Result<Option<TaskWorkspaceCustody>> {
        self.ensure_committed_reads()?;
        let intent = planned_workspace_intent(&self.connection, scope, now)?;
        workspace_predecessor(&self.connection, &intent)
    }

    pub fn task_integration_rework(
        &self,
        scope: &CommandScope,
    ) -> Result<Option<TaskIntegrationRework>> {
        self.ensure_committed_reads()?;
        task_integration_rework_on(&self.connection, scope)
    }

    /// Save the exact Git snapshot after the Task Agent has stopped. The
    /// Attempt, rather than a runtime intent, owns this handoff evidence.
    pub fn plan_task_wip(&mut self, start: &CommandScope, wip: &TaskWip) -> Result<()> {
        self.task_write(|tx| {
            let workspace = read_workspace(tx, start)?;
            if workspace.scope != *start
                || !workspace.ready
                || workspace.attempt.role != AttemptRole::Executor
                || !launch::task_writer_stopped_on(tx, &start.attempt_id)?
            {
                return Err(stale_workspace());
            }
            transitions::record_wip_tx(tx, start, encode_json(wip)?)
        })
    }

    /// Read the original start fence and WIP snapshot for a stopped Attempt.
    pub fn task_wip_source(&self, scope: &CommandScope) -> Result<(CommandScope, Option<TaskWip>)> {
        self.ensure_committed_reads()?;
        let start = task_start_scope_on(&self.connection, &scope.attempt_id)?;
        if start.task != scope.task
            || start.r#gen != scope.r#gen
            || scope.execution_scope() != start.execution_scope()
        {
            return Err(stale_workspace());
        }
        let (status, wip): (AttemptStatus, Option<String>) = db!(self.connection.query_row(
            "SELECT status,wip_json FROM task_attempts
             WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |row| Ok((read_task_enum(row, 0)?, row.get(1)?)),
        ));
        if !matches!(status, AttemptStatus::Stopping | AttemptStatus::Lost)
            || !super::launch::task_writer_stopped_on(&self.connection, &scope.attempt_id)?
        {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Task Agent stop is not confirmed",
            ));
        }
        let wip = wip.as_deref().map(tasks::decode).transpose()?;
        Ok((start, wip))
    }

    pub fn reserve_task_workspace(
        &mut self,
        scope: &CommandScope,
        input: &WorkspacePreparationInput,
        handoff: Option<&TaskWorkspaceHandoff>,
        now: i64,
    ) -> Result<TaskWorkspaceCustody> {
        self.task_write(|tx| {
            let intent = planned_workspace_intent(tx, scope, now)?;
            let launch = if intent.attempt.role == AttemptRole::Executor {
                crate::tasks::task_launch_binding_on(tx, &scope.task)?
            } else {
                None
            };
            let default_branch = scope.workspace_branch(intent.attempt.role);
            let bound_branch = launch.as_ref().and_then(|binding| binding.branch.as_deref());
            let branch = bound_branch.unwrap_or(&default_branch);
            let comparison_base = handoff.map_or(input.base_oid.as_str(), |handoff| &handoff.comparison_base);
            if input.project != intent.project_id
                || input.requested_branch != branch
                || launch.as_ref().is_some_and(|binding| !binding.matches_workspace(input, comparison_base))
                || !core::api::is_git_oid(&input.base_oid)
                || !Path::new(&input.repo_path).is_absolute()
                || !Path::new(&input.repo_common_dir).is_absolute()
                || !Path::new(&input.worktree_path).is_absolute()
                || !input.frozen_setup.is_empty()
            {
                return Err(Error::new(ErrorCode::Invalid, "Task Workspace reservation is invalid"));
            }
            if let Some(saved) = &intent.workspace {
                if saved.preparation.as_ref() == Some(input) && saved.handoff.as_ref() == handoff {
                    return read_workspace(tx, scope);
                }
                return Err(Error::new(ErrorCode::IdentityChanged, "Task Workspace reservation changed"));
            }
            let predecessor = workspace_predecessor(tx, &intent)?;
            let copy_from = predecessor.as_ref().filter(|_| bound_branch.is_some());
            if let Some(source) = &predecessor {
                let matches = handoff.is_some_and(|handoff| {
                    source.scope == handoff.source
                        && source.attempt.authorized_rev == handoff.source_revision
                        && source.comparison_base() == Some(handoff.comparison_base.as_str())
                        && core::api::is_git_oid(&handoff.comparison_base)
                        && core::api::is_git_oid(&handoff.tip)
                        && source.wip.as_ref().is_none_or(|wip| wip.commit == handoff.tip)
                        && source.preparation.as_ref().is_some_and(|prior| {
                            if copy_from.is_some() {
                                prior == input
                            } else {
                                input.base_oid == handoff.tip
                                    && core::workspace_path_key(&prior.repo_common_dir)
                                        == core::workspace_path_key(&input.repo_common_dir)
                            }
                        })
                });
                if !matches {
                    return Err(Error::new(ErrorCode::SourceIntegrity,
                        "Task Workspace handoff does not match verified predecessor custody"));
                }
            } else {
                let rework = if intent.attempt.role == AttemptRole::Executor {
                    task_integration_rework_on(tx, scope)?
                } else {
                    None
                };
                let expected_handoff = rework.as_ref().and_then(|rework| rework.seed_handoff(
                    launch.as_ref().and_then(|binding| binding.base_oid.as_deref())
                ));
                if handoff != expected_handoff.as_ref()
                    || rework.is_some_and(|rework| {
                        input.base_oid != rework.rejected_commit
                            || core::workspace_path_key(&input.repo_common_dir)
                                != core::workspace_path_key(&rework.common_dir)
                    })
                {
                    return Err(Error::new(ErrorCode::SourceIntegrity,
                        "Task Workspace must retain the exact rejected Candidate and comparison base"));
                }
            }
            let worktree_identity = copy_from.map(|prior| {
                let source = &prior.scope;
                let cleanup_open: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM integration_steps
                     WHERE task_id=?1 AND gen=?2 AND kind='cleanup' AND state IN ('sending','unknown'))",
                    params![source.task, source.r#gen],
                    |row| row.get(0),
                ).map_err(sql_error!())?;
                if cleanup_open {
                    return Err(Error::new(ErrorCode::ProcessCustodyUnproven,
                        "Previous Task Workspace cleanup must settle before handoff"));
                }
                let raw: String = tx.query_row(
                    "SELECT workspace_json FROM task_custody_with_workspace
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND workspace_state='ready'",
                    params![source.task, source.r#gen, source.attempt_id],
                    |row| row.get(0),
                ).map_err(sql_error!())?;
                let retained: TaskWorkspaceReadback = tasks::decode(&raw)?;
                // Keep the original Workspace record for readback, but release its
                // cleanup and writer custody in the same commit as the successor.
                workspace::settle_task_cleanup_workspace_tx(tx, source, None, true, now)?;
                Ok::<_, Error>(retained.worktree_identity)
            }).transpose()?.flatten();
            // A bound predecessor relinquishes its path above in this same transaction.
            workspace::reserve_workspace(tx, scope.execution_scope(), &scope.op_id, input,
                if copy_from.is_some() { core::WorkspacePhase::Ready } else { core::WorkspacePhase::Creating },
                json!({"handoff":handoff,"worktree_identity":worktree_identity}),now)?;
            require_workspace_change(transitions::bind_workspace_tx(tx, scope, now))?;
            read_workspace(tx, scope)
        })
    }

    pub fn require_task_workspace_creation(&self, scope: &CommandScope, now: i64) -> Result<()> {
        self.ensure_writer_healthy()?;
        let intent = planned_workspace_intent(&self.connection, scope, now)?;
        require_unstarted_workspace(intent)
    }

    pub fn record_task_workspace_process(
        &mut self,
        scope: &CommandScope,
        identity: &ProcessIdentity,
        now: i64,
    ) -> Result<()> {
        if identity.pid == 0 || identity.start_time == 0 || identity.host_boot_id.is_empty() {
            return Err(Error::new(
                ErrorCode::ProcessIdentity,
                "Task Workspace process identity is incomplete",
            ));
        }
        self.task_write(|tx| {
            require_unstarted_workspace(planned_workspace_intent(tx, scope, now)?)?;
            workspace::workspace_mutator(tx, scope, None, Some(identity), now)
        })
    }

    /// Resolve a card revision that this Workspace's Attempt could have written.
    pub fn task_cleanup_card_definition(
        &self,
        scope: &CommandScope,
        revision: i64,
    ) -> Result<Option<TaskDefinition>> {
        self.ensure_committed_reads()?;
        // A correction writes the card before dispatch, so even a
        // superseded correction can have left its card in the Workspace.
        let definition: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT e.definition FROM export_pending e
                 WHERE e.task_id=?1 AND e.rev=?4 AND EXISTS (
                   SELECT 1 FROM task_assignment_history i WHERE i.task_id=e.task_id
                     AND i.gen=?2 AND i.attempt_id=?3 AND i.rev=e.rev
                     AND i.kind IN ('start','revision_changed')
                 )",
                params![scope.task, scope.r#gen, scope.attempt_id, revision],
                |row| row.get(0),
            )
            .optional());
        definition.as_deref().map(tasks::decode).transpose()
    }

    /// Accept a closed mutator and authoritative Git readback of an absent
    /// Workspace. The same start may prepare its original target again.
    pub fn clear_task_workspace_process(
        &mut self,
        scope: &CommandScope,
        identity: &ProcessIdentity,
        now: i64,
    ) -> Result<()> {
        self.task_write(|tx| {
            planned_workspace_intent(tx, scope, now)?;
            workspace::workspace_mutator(tx, scope, Some(identity), None, now)
        })
    }

    pub fn confirm_task_workspace(
        &mut self,
        scope: &CommandScope,
        worktree_identity: Option<&str>,
        now: i64,
    ) -> Result<()> {
        self.task_write(|tx| {
            let intent = planned_workspace_intent(tx, scope, now)?;
            let workspace = intent.workspace.ok_or_else(stale_workspace)?;
            if workspace.ready {
                if let Some(identity) = worktree_identity {
                    let retained: Option<String> = db!(tx.query_row(
                        "SELECT json_extract(outcome,'$.worktree_identity') FROM workspaces
                         WHERE id=(SELECT workspace_id FROM task_attempts WHERE attempt_id=?1)",
                        [&scope.attempt_id],
                        |row| row.get(0),
                    ));
                    if retained.as_deref() != Some(identity) {
                        return Err(Error::new(
                            ErrorCode::IdentityChanged,
                            "Task Workspace identity cannot be replaced after confirmation",
                        ));
                    }
                }
                return Ok(());
            }
            workspace::settle_task_creation(tx, scope, worktree_identity, true, false, now)
        })
    }

    /// Retain exact Git readback for a revoked start whose Workspace mutator
    /// had not yet been confirmed when the stop intent committed.
    pub fn confirm_revoked_task_workspace(
        &mut self,
        stop: &CommandScope,
        workspace_process: Option<&ProcessIdentity>,
        present: bool,
        now: i64,
    ) -> Result<()> {
        self.task_write(|tx| {
            let workspace = read_workspace(tx, stop)?;
            if !matches!(
                workspace.attempt.status,
                AttemptStatus::Stopping | AttemptStatus::Lost
            ) || workspace.workspace_process.as_ref() != workspace_process
            {
                return Err(stale_workspace());
            }
            workspace::settle_task_creation(tx, stop, None, present, true, now)
        })
    }
}

pub(crate) fn task_cleanup_workspace_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<(TaskWorkspaceCustody, Option<String>, bool)> {
    let custody = read_workspace(conn, scope)?;
    if custody.scope != *scope {
        return Err(stale_workspace());
    }
    let archive = db!(conn.query_row(
        "SELECT workspace_archive_oid FROM task_custody_with_workspace WHERE attempt_id=?1",
        [&scope.attempt_id],
        |row| row.get(0)
    ));
    let quiescent = custody.ready
        && custody.state == "ready"
        && (custody.attempt.status != AttemptStatus::Lost
            || custody.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent)
        && workspace_writer_stopped(conn, &custody)?;
    Ok((custody, archive, quiescent))
}

pub(crate) fn task_workspace_custody_page_on(
    conn: &Connection,
    after: Option<(&str, i64, &str)>,
    project: Option<&str>,
    limit: usize,
) -> Result<Vec<TaskWorkspaceCustodyRow>> {
    let (task, generation, attempt) = after.unwrap_or(("", 0, ""));
    let scopes = conn.prepare(
        "SELECT (SELECT i.scope_json FROM task_assignment_history i
                 WHERE i.task_id=c.task_id AND i.gen=c.gen AND i.attempt_id=c.attempt_id AND i.kind='start'
                 ORDER BY i.created_at,i.op_id LIMIT 1)
         FROM task_custody_with_workspace c JOIN tasks t ON t.id=c.task_id
         WHERE c.workspace_json IS NOT NULL AND (c.task_id,c.gen,c.attempt_id)>(?1,?2,?3)
           AND (?4 IS NULL OR t.project_id=?4)
           AND EXISTS (SELECT 1 FROM task_assignment_history i
                 WHERE i.task_id=c.task_id AND i.gen=c.gen AND i.attempt_id=c.attempt_id AND i.kind='start')
         ORDER BY c.task_id,c.gen,c.attempt_id LIMIT ?5",
    ).map_err(sql_error!())?.query_map(params![task, generation, attempt, project, workspace_page_size(limit)?], |row| row.get::<_, Option<String>>(0))
        .map_err(sql_error!())?.collect::<rusqlite::Result<Vec<_>>>().map_err(sql_error!())?;
    scopes
        .into_iter()
        // Reservation requires a planned start intent, so production rows
        // always resolve; a reserved custody row without one was never
        // dispatched and has no workspace to page. Skip it instead of
        // failing offline readers such as stand cleanup.
        .flatten()
        .map(|encoded| {
            let scope = parse_workspace_scope(&encoded)?;
            let custody = read_workspace(conn, &scope)?;
            Ok(TaskWorkspaceCustodyRow {
                project_id: custody.project_id.clone(),
                scope,
                attempt_status: custody.attempt.status,
                process_identity: match &custody.stop_proof {
                    Some(TaskStopProof::ProcessExited { identity, .. }) => Some(identity.clone()),
                    _ => None,
                },
                custody,
            })
        })
        .collect()
}

fn workspace_predecessor(
    conn: &Connection,
    start: &WorkspaceAssignment,
) -> Result<Option<TaskWorkspaceCustody>> {
    if start.attempt.role != AttemptRole::Executor || start.scope.r#gen <= 1 {
        return Ok(None);
    }
    let scope = &start.scope;
    let bound_branch = crate::tasks::task_launch_binding_on(conn, &scope.task)?
        .and_then(|binding| binding.branch)
        .is_some();
    let source: Option<(i64, Option<String>, bool)> = db!(conn
        .query_row(
            "SELECT a.gen,
                    (SELECT i.scope_json FROM task_assignment_history i
                     WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
                       AND i.kind='start' ORDER BY i.created_at,i.rev,i.op_id LIMIT 1),
                    EXISTS(SELECT 1 FROM task_assignment_history i
                      WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
                        AND (i.state IN ('sending','unknown')
                            OR (i.kind IN ('start','stop') AND i.state='planned')))
             FROM task_attempts a JOIN task_custody_with_workspace c
               USING(task_id,gen,attempt_id)
             WHERE a.task_id=?1 AND a.gen<?2 AND a.role='executor'
               AND c.workspace_json IS NOT NULL AND c.workspace_state<>'removed'
               AND (?3=1 OR c.workspace_ready=1 OR c.workspace_process_json IS NOT NULL)
             ORDER BY a.gen DESC,a.n DESC LIMIT 1",
            params![scope.task, scope.r#gen, bound_branch],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional());
    let Some((generation, source_scope, has_open_effect)) = source else {
        return Ok(None);
    };
    let unproven = || {
        Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "Previous Task Workspace requires verified process exit before handoff",
        )
    };
    let prior = source_scope
        .as_deref()
        .map(parse_workspace_scope)
        .transpose()?
        .ok_or_else(unproven)?;
    if super::analysis::restart_clean_applied_on(conn, scope, generation)? {
        if bound_branch {
            // The bound clean restart recreates from the released Workspace
            // preparation's fetched base; the launch pin is optional.
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Restart-clean Workspace release awaits journaled Workspace release",
            ));
        }
        return Ok(None);
    }
    if super::admission_gate::claim_authority_on(conn, scope)?
        .and_then(|authority| authority.replacement)
        .is_some_and(|replacement| {
            replacement.quarantined && replacement.prior_attempt_id() == prior.attempt_id
        })
    {
        // The prior custody row and account slot remain reserved. Start from
        // the new generation's base without opening the quarantined checkout.
        if bound_branch {
            return Err(unproven());
        }
        return Ok(None);
    }
    let workspace = read_workspace(conn, &prior)?;
    if has_open_effect
        || !workspace_writer_stopped(conn, &workspace)?
        || !workspace.ready
        || workspace.state != "ready"
        || workspace.scope != prior
        || prior.task != scope.task
        || prior.r#gen != generation
        || workspace.project_id != start.project_id
        || workspace.attempt.role != AttemptRole::Executor
    {
        return Err(unproven());
    }
    Ok(Some(workspace))
}

fn workspace_writer_stopped(conn: &Connection, workspace: &TaskWorkspaceCustody) -> Result<bool> {
    Ok(matches!(
        workspace.attempt.status,
        AttemptStatus::Stopped | AttemptStatus::Parked | AttemptStatus::Lost
    ) && launch::task_writer_stopped_on(conn, &workspace.attempt.id)?)
}

struct WorkspaceAssignment {
    scope: CommandScope,
    project_id: String,
    attempt: TaskAttempt,
    workspace: Option<TaskWorkspaceCustody>,
}

fn planned_workspace_intent(
    conn: &Connection,
    scope: &CommandScope,
    _now: i64,
) -> Result<WorkspaceAssignment> {
    require_current_task_scope_on(conn, scope)?;
    let attempt = load_task_attempt_on(conn, &scope.task, scope.attempt_id.clone())?
        .ok_or_else(stale_workspace)?;
    let workspace = Store::task_workspace_custody_on(conn, scope)?;
    if attempt.role == AttemptRole::Manager {
        require_task_manager_authority(conn, &scope.task, &scope.attempt_id)?;
    }
    Ok(WorkspaceAssignment {
        scope: scope.clone(),
        project_id: task_summary(conn, &scope.task)?.project_id,
        attempt,
        workspace,
    })
}

fn require_unstarted_workspace(intent: WorkspaceAssignment) -> Result<()> {
    if !intent.workspace.is_some_and(|workspace| {
        workspace.state == "reserved"
            && workspace.preparation.is_some()
            && workspace.workspace_process.is_none()
    }) {
        return Err(stale_workspace());
    }
    Ok(())
}

fn read_workspace(conn: &Connection, scope: &CommandScope) -> Result<TaskWorkspaceCustody> {
    Store::task_workspace_custody_on(conn, scope)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task Workspace custody is missing",
        )
    })
}

fn parse_workspace_scope(encoded: &str) -> Result<CommandScope> {
    let scope: CommandScope = serde_json::from_str(encoded).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task Workspace scope could not be decoded",
        )
    })?;
    scope.validate()?;
    Ok(scope)
}

fn workspace_page_size(limit: usize) -> Result<i64> {
    if !(1..=MAX_PAGE_ENTRIES).contains(&limit) {
        return Err(Error::invalid_field("limit", "Task Workspace page size"));
    }
    Ok(limit as i64)
}

fn require_workspace_change(result: rusqlite::Result<usize>) -> Result<()> {
    if result.map_err(sql_error!())? != 1 {
        return Err(stale_workspace());
    }
    Ok(())
}

fn stale_workspace() -> Error {
    Error::new(
        ErrorCode::StaleGeneration,
        "Task Workspace authorization no longer matches its start intent",
    )
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TaskWorkspaceReadback {
    #[serde(flatten)]
    pub(crate) preparation: WorkspacePreparationInput,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) handoff: Option<TaskWorkspaceHandoff>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) worktree_identity: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskWorkspaceHandoff {
    pub source: CommandScope,
    pub source_revision: i64,
    pub tip: String,
    pub comparison_base: String,
}

pub(crate) fn task_checkpoint_watch_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<TaskCheckpointWatch>> {
    type WatchRow = (i64, i64, String, String, String, String);
    let row: Option<WatchRow> = db!(conn.query_row(
        "SELECT t.rev,t.gen,a.attempt_id,t.project_id,s.scope_json,c.workspace_json
         FROM tasks t
         JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
         JOIN task_custody_with_workspace c ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
         JOIN task_assignment_history s ON s.op_id=(SELECT i.op_id FROM task_assignment_history i
            WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id AND i.kind='start'
            ORDER BY i.created_at DESC,i.rev DESC,i.op_id DESC LIMIT 1)
         WHERE t.id=?1 AND t.kind='change' AND t.status='running'
           AND a.role='executor' AND a.status='running' AND a.authorized_rev=t.rev
           AND s.state='applied' AND EXISTS(SELECT 1 FROM agents g WHERE g.attempt_id=a.attempt_id AND g.token IS NOT NULL)
           AND json_extract(s.scope_json,'$.op_id')=s.op_id AND json_extract(s.scope_json,'$.rev')=s.rev
           AND c.stop_proof_json IS NULL AND c.workspace_id='task:'||a.attempt_id
           AND c.workspace_ready=1 AND c.workspace_state='ready'
           AND NOT EXISTS(SELECT 1 FROM task_assignment_history i
               WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
                 AND i.kind='stop' AND i.state IN ('planned','sending','unknown'))",
        [task], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?)),
    ).optional());
    let Some((revision, generation, attempt, project_id, scope_json, workspace_json)) = row else {
        return Ok(None);
    };
    if crate::tasks::integration_control_pending(conn, task)? {
        return Ok(None);
    }
    let runtime: CommandScope = tasks::decode(&scope_json)?;
    runtime.validate()?;
    let workspace: TaskWorkspaceReadback = tasks::decode(&workspace_json)?;
    let input = &workspace.preparation;
    let branch = runtime.workspace_branch(AttemptRole::Executor);
    if runtime.task != task
        || runtime.r#gen != generation
        || runtime.attempt_id != attempt
        || runtime.rev > revision
        || input.project != project_id
        || input.requested_branch != branch
        || !ulid::Ulid::from_string(task).is_ok_and(|id| id.to_string() == task)
    {
        return Ok(None);
    }
    let Some(registration) = crate::projects::project_registration_tx(conn, &project_id)? else {
        return Ok(None);
    };
    if core::workspace_path_key(&input.repo_path)
        != core::workspace_path_key(&registration.checkout)
        || core::workspace_path_key(&input.repo_common_dir)
            != core::workspace_path_key(&registration.repo_common_dir)
        || registration
            .git
            .as_ref()
            .and_then(|git| git.publication.as_ref())
            .is_none_or(|publication| {
                !publication.remotes.contains_key("origin")
                    || publication.task_publication == core::api::TaskPublicationMode::Main
            })
    {
        return Ok(None);
    }
    let comparison_base = workspace
        .handoff
        .as_ref()
        .map_or(input.base_oid.as_str(), |handoff| &handoff.comparison_base);
    if crate::tasks::task_launch_binding_on(conn, task)?.is_some_and(|launch| {
        launch.branch.is_some()
            || !launch.matches_project(&registration)
            || !launch.matches_workspace(input, comparison_base)
    }) {
        return Ok(None);
    }
    if workspace
        .worktree_identity
        .as_deref()
        .is_some_and(|identity| identity.trim().is_empty())
    {
        return Ok(None);
    }
    Ok(Some(TaskCheckpointWatch {
        runtime,
        revision,
        project_id,
        registration_revision: registration.revision,
        repo_path: input.repo_path.clone(),
        common_dir: input.repo_common_dir.clone(),
        worktree_path: input.worktree_path.clone(),
        worktree_identity: workspace.worktree_identity,
        comparison_base: comparison_base.to_owned(),
        head_ref: format!("refs/heads/{branch}"),
    }))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskCheckpointWatch {
    pub runtime: CommandScope,
    pub revision: i64,
    pub project_id: String,
    pub registration_revision: i64,
    pub repo_path: String,
    pub common_dir: String,
    pub worktree_path: String,
    // Older Workspace receipts and non-Windows hosts may not have one.
    // The caller must verify the live Git binding before observing the ref.
    pub worktree_identity: Option<String>,
    pub comparison_base: String,
    pub head_ref: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskWorkspaceCustody {
    pub scope: CommandScope,
    pub project_id: String,
    pub attempt: TaskAttempt,
    pub preparation: Option<WorkspacePreparationInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<TaskWorkspaceHandoff>,
    pub ready: bool,
    pub state: String,
    pub workspace_process: Option<ProcessIdentity>,
    pub task_definition: Option<TaskDefinition>,
    pub stop_proof: Option<TaskStopProof>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wip: Option<TaskWip>,
}

impl TaskWorkspaceCustody {
    pub fn comparison_base(&self) -> Option<&str> {
        self.handoff
            .as_ref()
            .map(|handoff| handoff.comparison_base.as_str())
            .or_else(|| {
                self.preparation
                    .as_ref()
                    .map(|input| input.base_oid.as_str())
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskWorkspaceCustodyRow {
    pub scope: CommandScope,
    pub project_id: String,
    pub attempt_status: AttemptStatus,
    pub custody: TaskWorkspaceCustody,
    pub process_identity: Option<ProcessIdentity>,
}

impl Store {
    pub fn task_workspace_cache_identity(
        &self,
        task: &str,
        generation: i64,
        attempt: &str,
        path: &str,
    ) -> Result<Option<String>> {
        let encoded: Option<String> = db!(
                self.connection.query_row(
                    "SELECT workspace_json FROM task_custody_with_workspace
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                       AND workspace_json IS NOT NULL AND workspace_state NOT IN ('removed','not_reserved')",
                    params![task, generation, attempt],
                    |row| row.get(0),
                ).optional()
            );
        let Some(encoded) = encoded else {
            return Ok(None);
        };
        let workspace: TaskWorkspaceReadback = tasks::decode(&encoded)?;
        Ok(workspace
            .worktree_identity
            .filter(|_| workspace.preparation.worktree_path == path))
    }
}
