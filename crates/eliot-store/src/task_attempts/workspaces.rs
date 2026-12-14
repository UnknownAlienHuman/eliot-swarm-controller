//! Workspace custody attached to a Task Attempt's committed start.

use super::*;

impl Store {
    /// Page retained Task workspaces in stable Task/generation/Attempt order.
    /// The cursor is a custody identity so callers can resume across Tasks.
    pub fn task_cache_workspace_page(
        &self,
        after: Option<(&str, i64, &str)>,
        project: Option<&str>,
        limit: usize,
    ) -> Result<Vec<TaskWorkspaceCustodyRow>> {
        self.ensure_committed_reads()?;
        task_workspace_custody_page_on(&self.connection, after, project, limit)
    }

    pub(crate) fn task_workspace_cache_identity(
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
        let workspace: TaskWorkspaceReadback = runtime::decode_runtime_json(&encoded)?;
        Ok(workspace
            .worktree_identity
            .filter(|_| workspace.preparation.worktree_path == path))
    }

    /// Revalidate current Store custody before a cache reclamation may act.
    /// Git cleanliness, branch state and archived/gate state are deliberately
    /// irrelevant: only exact stopped-process and workspace ownership matter.
    pub fn task_cache_workspace_quiescent(&self, row: &TaskWorkspaceCustodyRow) -> Result<bool> {
        self.ensure_committed_reads()?;
        let scope = &row.scope;
        if scope.validate().is_err()
            || row.custody.scope != *scope
            || row.custody.project_id != row.project_id
            || !scope_matches_attempt(scope, &row.custody.attempt)
            || !matches!(
                row.attempt_status,
                AttemptStatus::Stopped | AttemptStatus::Parked
            )
        {
            return Ok(false);
        }

        // Ready custody is committed after the workspace mutator has drained.
        // Its retained process identity is part of creation readback.
        let (custody, _, cleanup_quiescent) = task_cleanup_workspace_on(&self.connection, scope)?;
        if !cleanup_quiescent
            || custody != row.custody
            || !(matches!(
                (&custody.stop_proof, &row.process_identity),
                (Some(TaskStopProof::ProcessExited { identity, .. }), Some(recorded)) if identity == recorded
            ) || matches!(
                (&custody.stop_proof, &row.process_identity),
                (Some(TaskStopProof::ConfirmedAbsent { .. }), None)
            ))
        {
            return Ok(false);
        }

        let (project_id, ended): (String, bool) = db!(self.connection.query_row(
            "SELECT project_id, status IN ('done','cancelled') OR EXISTS (
                   SELECT 1 FROM task_attempts a WHERE a.task_id=tasks.id AND a.gen>?2)
                 FROM tasks WHERE id=?1",
            params![scope.task, scope.r#gen],
            |record| Ok((record.get(0)?, record.get(1)?)),
        ));
        if project_id != row.project_id || (!ended && row.attempt_status != AttemptStatus::Stopped)
        {
            return Ok(false);
        }

        let unresolved: bool = db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_runtime_intents
                 WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
                   AND kind IN ('start','resume','stop','readback','revision_changed')
                   AND state IN ('planned','sending','unknown'))
                 OR EXISTS(SELECT 1 FROM integration_steps WHERE task_id=?1 AND gen=?2
                   AND kind='cleanup' AND state IN ('sending','unknown'))",
            params![scope.task, scope.r#gen, scope.attempt_id],
            |record| record.get(0),
        ));
        if unresolved {
            return Ok(false);
        }

        let Some(preparation) = custody.preparation.as_ref() else {
            return Ok(false);
        };
        let path = &preparation.worktree_path;
        if workspace::assignment_overlaps_workspace(&self.connection, path)?
            || workspace::workspace_has_writers(
                &self.connection,
                None,
                path,
                workspace::workspace_paths_overlap,
            )?
        {
            return Ok(false);
        }
        Ok(!workspace::overlaps_task_workspace(
            &self.connection,
            path,
            Some(&scope.attempt_id),
        )?)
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
                workspace_binding_on(tx, scope)?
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
                        input.base_oid != rework.workspace_seed()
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
                let retained: TaskWorkspaceReadback = runtime::decode_runtime_json(&raw)?;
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
            super::super::coordination::sync_owner_wait_tx(
                tx, &format!("task-workspace:{}", scope.task), None, now,
            )?;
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
                   SELECT 1 FROM task_runtime_intents i WHERE i.task_id=e.task_id
                     AND i.gen=?2 AND i.attempt_id=?3 AND i.rev=e.rev
                     AND i.kind IN ('start','revision_changed')
                 )",
                params![scope.task, scope.r#gen, scope.attempt_id, revision],
                |row| row.get(0),
            )
            .optional());
        definition.as_deref().map(decode_runtime_json).transpose()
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
                         WHERE id=(SELECT workspace_id FROM task_attempt_custody WHERE attempt_id=?1)",
                        [&scope.attempt_id], |row| row.get(0),
                    ));
                    if retained.as_deref() != Some(identity) {
                        return Err(Error::new(ErrorCode::IdentityChanged,
                            "Task Workspace identity cannot be replaced after confirmation"));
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
            let intent = load_task_runtime_intent_on(tx, stop)?.ok_or_else(stale_workspace)?;
            if intent.intent_kind != TaskIntentKind::Stop
                || !matches!(
                    intent.dispatch_state,
                    TaskDispatchState::Planned
                        | TaskDispatchState::Sending
                        | TaskDispatchState::Unknown
                )
                || !matches!(
                    intent.attempt.status,
                    AttemptStatus::Stopping | AttemptStatus::Lost
                )
                || intent
                    .workspace
                    .as_ref()
                    .and_then(|workspace| workspace.workspace_process.as_ref())
                    != workspace_process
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
    let (archive, unresolved): (Option<String>, bool) = db!(conn.query_row(
            "SELECT c.workspace_archive_oid, EXISTS (
                 SELECT 1 FROM task_runtime_intents i WHERE i.task_id=c.task_id
                   AND i.gen=c.gen AND i.attempt_id=c.attempt_id
                   AND i.state IN ('sending','unknown') AND i.kind IN ('start','resume','stop','readback','revision_changed'))
             FROM task_custody_with_workspace c WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3",
            params![scope.task, scope.r#gen, scope.attempt_id], |row| Ok((row.get(0)?,row.get(1)?)),
        ));
    let terminal_status = matches!(
        custody.attempt.status,
        AttemptStatus::Stopped | AttemptStatus::Parked
    ) || (custody.attempt.status == AttemptStatus::Lost
        && custody.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent
        && matches!(
            custody.stop_proof.as_ref(),
            Some(TaskStopProof::ConfirmedAbsent { .. })
        ));
    let quiescent = custody.ready
        && custody.state == "ready"
        && custody.stop_proof.is_some()
        && terminal_status
        && !unresolved
        && !super::super::check_runs::local_scan_custody_open_on(conn, scope)?;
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
        "SELECT (SELECT i.scope_json FROM task_runtime_intents i
                 WHERE i.task_id=c.task_id AND i.gen=c.gen AND i.attempt_id=c.attempt_id AND i.kind='start'
                 ORDER BY i.created_at,i.op_id LIMIT 1)
         FROM task_custody_with_workspace c JOIN tasks t ON t.id=c.task_id
         WHERE c.workspace_json IS NOT NULL AND (c.task_id,c.gen,c.attempt_id)>(?1,?2,?3)
           AND (?4 IS NULL OR t.project_id=?4)
           AND EXISTS (SELECT 1 FROM task_runtime_intents i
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
            let intent = load_task_runtime_intent_on(conn, &scope)?.ok_or_else(stale_workspace)?;
            let custody = intent.workspace.ok_or_else(stale_workspace)?;
            Ok(TaskWorkspaceCustodyRow {
                project_id: custody.project_id.clone(),
                scope,
                custody,
                attempt_status: intent.attempt.status,
                process_identity: intent.process_identity.clone(),
            })
        })
        .collect()
}

fn workspace_predecessor(
    conn: &Connection,
    start: &TaskRuntimeIntent,
) -> Result<Option<TaskWorkspaceCustody>> {
    if start.attempt.role != AttemptRole::Executor || start.scope.r#gen <= 1 {
        return Ok(None);
    }
    let scope = &start.scope;
    let bound_branch = workspace_binding_on(conn, scope)?
        .and_then(|binding| binding.branch)
        .is_some();
    let source: Option<(i64, Option<String>, bool)> = db!(conn
        .query_row(
            "SELECT a.gen,
                    (SELECT i.scope_json FROM task_runtime_intents i
                     WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
                       AND i.kind='start' ORDER BY i.created_at,i.rev,i.op_id LIMIT 1),
                    EXISTS(SELECT 1 FROM task_runtime_intents i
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
            let base_is_pinned = super::tasks::task_launch_binding_on(conn, &scope.task)?
                .and_then(|binding| binding.base_oid)
                .is_some();
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                if base_is_pinned {
                    "Restart-clean Workspace release awaits journaled Workspace release"
                } else {
                    "Restart-clean Workspace release requires a pinned Task base"
                },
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
    if super::super::check_runs::local_scan_custody_open_on(conn, &prior)? {
        return Err(unproven());
    }
    let source = load_task_runtime_intent_on(conn, &prior)?.ok_or_else(unproven)?;
    let workspace = source.workspace.ok_or_else(unproven)?;
    let stopped = match (&workspace.stop_proof, &source.process_identity) {
        (Some(TaskStopProof::ProcessExited { identity, .. }), Some(recorded)) => {
            identity == recorded
        }
        (Some(TaskStopProof::ConfirmedAbsent { .. }), None) => true,
        // A refused launch with no process or native work can reach Lost
        // directly, without a separate stop intent and stop receipt.
        (None, None) => {
            source.attempt.status == AttemptStatus::Lost
                && source.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent
        }
        _ => false,
    };
    if has_open_effect
        || !stopped
        || !workspace.ready
        || workspace.state != "ready"
        || workspace.scope != prior
        || prior.task != scope.task
        || prior.r#gen != generation
        || workspace.project_id != start.project_id
        || workspace.attempt.role != AttemptRole::Executor
        || !matches!(
            workspace.attempt.status,
            AttemptStatus::Stopped | AttemptStatus::Parked | AttemptStatus::Lost
        )
    {
        return Err(unproven());
    }
    // Only a verified, stopped predecessor may be left behind. A later
    // replacement must keep work already ported by the new generation.
    if task_integration_rework_on(conn, scope)?
        .is_some_and(|rework| rework.starts_on_main() && generation <= rework.source.r#gen)
    {
        return Ok(None);
    }
    Ok(Some(workspace))
}

fn planned_workspace_intent(
    conn: &Connection,
    scope: &CommandScope,
    now: i64,
) -> Result<TaskRuntimeIntent> {
    scope.validate()?;
    let intent = load_task_runtime_intent_on(conn, scope)?.ok_or_else(stale_workspace)?;
    if let Some(preparation) = intent
        .workspace
        .as_ref()
        .and_then(|workspace| workspace.preparation.as_ref())
    {
        crate::cleanup::require_workspace_unreserved(
            conn,
            &preparation.worktree_path,
            Some(&preparation.repo_common_dir),
        )?;
    }
    let state = conn
        .query_row(
                "SELECT status,held_reason FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?4",
            params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
                |row| Ok((read_task_enum::<TaskStatus>(row, 0)?, row.get::<_, Option<String>>(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    if intent.intent_kind != TaskIntentKind::Start
        || intent.dispatch_state != TaskDispatchState::Planned
        || intent.attempt.status != AttemptStatus::Starting
        || intent.attempt.authorized_rev != scope.rev
        || state.is_none_or(|(status, reason)| {
            !intent.attempt.role.matches_task(status, reason.as_deref())
                || (status != TaskStatus::Running && intent.attempt.deadline_ms <= now)
        })
    {
        return Err(stale_workspace());
    }
    if intent.attempt.role == AttemptRole::Manager {
        require_task_manager_authority(conn, &scope.task, &scope.attempt_id)?;
    }
    Ok(intent)
}

fn require_unstarted_workspace(intent: TaskRuntimeIntent) -> Result<()> {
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
    load_task_runtime_intent_on(conn, scope)?
        .and_then(|intent| intent.workspace)
        .ok_or_else(|| {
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
