//! Analyst subject reads and independent reviewer and analyst admission.

use super::*;

impl Store {
    pub fn task_analysis_subject(&self, task: &str) -> Result<Option<AnalysisSubject>> {
        self.ensure_committed_reads()?;
        let raw: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT s.subject FROM task_analysis_subjects s JOIN tasks t ON t.id=s.task_id
             WHERE t.id=?1 AND t.rev=s.rev AND t.gen=s.gen AND t.status='held' AND t.held_reason='analysis'
               AND s.closed_at IS NULL AND s.analyst_attempt_id IS NULL",
                [task],
                |row| row.get(0),
            )
            .optional());
        if raw.is_some() && analyst_waiting_on(&self.connection, task)? {
            return Ok(None);
        }
        raw.as_deref().map(decode_analysis_subject).transpose()
    }

    pub fn task_analysis_packet(&self, scope: &CommandScope) -> Result<(AnalysisSubject, Value)> {
        self.ensure_committed_reads()?;
        let (subject, evidence): (String, String) = db!(self.connection.query_row(
            "SELECT subject,evidence FROM task_analysis_subjects
             WHERE task_id=?1 AND rev=?2 AND gen=?3 AND analyst_attempt_id=?4 AND closed_at IS NULL",
            params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
            |row| Ok((row.get(0)?,row.get(1)?)),
        ));
        Ok((
            decode_analysis_subject(&subject)?,
            serde_json::from_str(&evidence).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored Task analysis packet is invalid",
                )
            })?,
        ))
    }

    /// Read the currently active analysis subject and its parked executor.
    pub fn task_analysis_admission(
        &self,
        subject: &AnalysisSubject,
    ) -> Result<Option<TaskAnalysisAdmission>> {
        self.ensure_committed_reads()?;
        let state = load_task_execution_state_on(&self.connection, &subject.task_id)?;
        analysis_admission_on(&self.connection, &state, subject)
    }
}

fn analyst_waiting_on(conn: &Connection, task: &str) -> Result<bool> {
    Ok(tasks::analyst_report_repair_on(conn, task)?.is_some()
        || tasks::task_infra_retry_on(conn, task)?
            .is_some_and(|retry| retry.kind == tasks::InfraRetryKind::Analysis && retry.pending()))
}

pub(super) fn analysis_admission_on(
    conn: &Connection,
    state: &core::TaskExecutionState,
    subject: &AnalysisSubject,
) -> Result<Option<TaskAnalysisAdmission>> {
    if state.status != TaskStatus::Held
        || state.held_reason.as_deref() != Some("analysis")
        || state.rev != subject.rev
        || state.r#gen != subject.r#gen
        || analyst_waiting_on(conn, &state.task_id)?
    {
        return Ok(None);
    }
    let Some(prior) = state.current_attempt.as_ref().filter(|attempt| {
        matches!(
            attempt.role,
            AttemptRole::Executor | AttemptRole::Manager | AttemptRole::Reviewer
        ) && matches!(
            attempt.status,
            AttemptStatus::Parked | AttemptStatus::Stopped
        )
    }) else {
        return Ok(None);
    };
    if prior.status == AttemptStatus::Stopped && !stop_proved_on(conn, prior)? {
        return Ok(None);
    }
    let author: Option<(String, i64, AttemptRole)> =
        db!(conn.query_row(
        "SELECT a.attempt_id,a.gen,a.role FROM task_analysis_subjects s JOIN task_attempts a
             ON a.attempt_id=s.executor_attempt_id AND a.task_id=s.task_id
         WHERE s.task_id=?1 AND s.packet_digest=?2 AND s.rev=?3 AND s.gen=?4
           AND s.analyst_attempt_id IS NULL AND s.closed_at IS NULL
           AND (a.role IN ('executor','manager') OR (a.role='reviewer' AND a.attempt_id=?5))",
        params![subject.task_id,subject.packet_digest,subject.rev,subject.r#gen,prior.id],
        |row| Ok((row.get(0)?,row.get(1)?,read_task_enum_value(&row.get::<_, String>(2)?)?)),
    ).optional());
    let Some((attempt_id, author_gen, source_role)) = author else {
        return Ok(None);
    };
    if prior.role != AttemptRole::Reviewer && prior.id != attempt_id {
        return Ok(None);
    }
    let author = CommandScope {
        op_id: attempt_id.clone(),
        task: subject.task_id.clone(),
        rev: subject.rev,
        r#gen: author_gen,
        attempt_id,
    };
    let executor = if source_role == AttemptRole::Reviewer {
        prior.route_binding.clone()
    } else {
        review_author_route(conn, &author)?
    };
    let executor_family = analysis_author_family_on(conn, &executor)?;
    let workspace = match check_runs::task_scope_workspace_on(conn, &author) {
        Ok(workspace) => workspace,
        Err(error)
            if source_role == AttemptRole::Manager && error.code == ErrorCode::Unavailable =>
        {
            // This is a parked diagnosis, not authorization for another Manager.
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let frozen_range = if prior.role == AttemptRole::Reviewer {
        match tasks::task_result_on(conn, &subject.task_id)? {
            Some(TaskResult::Change {
                base, tree, commit, ..
            }) if base == workspace.base_oid => Some((tree, commit)),
            Some(TaskResult::NoChange { base_oid, tree, .. }) if base_oid == workspace.base_oid => {
                Some((tree, base_oid))
            }
            Some(TaskResult::Report { .. }) => None,
            _ => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Reviewed result does not match the analysis Workspace",
                ));
            }
        }
    } else {
        None
    };
    Ok(Some(TaskAnalysisAdmission {
        route: TaskRoleAdmission {
            subject: subject.clone(),
            project_id: task_summary(conn, &subject.task_id)?.project_id,
            executor,
            executor_family,
        },
        source_scope: author,
        source_role,
        scan_scope: CommandScope {
            op_id: prior.id.clone(),
            task: subject.task_id.clone(),
            rev: subject.rev,
            r#gen: prior.r#gen,
            attempt_id: prior.id.clone(),
        },
        workspace,
        frozen_range,
    }))
}

pub(super) fn stop_proved_on(conn: &Connection, attempt: &TaskAttempt) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_attempt_custody
           WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND stop_proof_json IS NOT NULL)
         OR EXISTS(SELECT 1 FROM task_remote_runtimes
           WHERE swarm_task_id=?1 AND gen=?2 AND attempt_id=?3
             AND task_id IS NOT NULL AND session_id IS NOT NULL AND terminal_id IS NOT NULL
             AND state_class IN ('terminal_ok','terminal_fail','terminal_cancel'))",
        params![attempt.task, attempt.r#gen, attempt.id],
        |row| row.get(0),
    )))
}

pub(super) fn admit_independent_attempt_tx(
    tx: &Transaction<'_>,
    state: &core::TaskExecutionState,
    author: &AcceptedRouteBinding,
    choices: &[TaskAnalysisRoute],
    scope: &CommandScope,
    review: Option<&ReviewInput>,
    now: i64,
) -> Result<Change<Option<RouteIndependence>>> {
    scope.validate()?;
    let project_id: String = tx
        .query_row(
            "SELECT project_id FROM tasks WHERE id=?1",
            [&scope.task],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let routes = definitions::routes(tx)?;
    let workflow = task_verdict_workflow(tx, &scope.task)?;
    let author_family = analysis_author_family_on(tx, author)?;
    let (role, failures) = if let Some(review) = review {
        (
            AttemptRole::Reviewer,
            detector::review_failures_on(tx, &review.subject)?,
        )
    } else {
        (AttemptRole::Analyst, Vec::new())
    };
    // Only the current drained reviewer can anchor a new analysis. A
    // different intervening outcome must not leave an otherwise usable
    // route waiting for a profile change.
    let stopped = state.current_attempt.as_ref().and_then(|previous| {
        failures
            .iter()
            .find(|failure| failure.stop.attempt_id == previous.id)
    });
    let mut selected = None;
    let mut retry = None;
    let mut repeats = Vec::new();
    let mut candidate_count = 0usize;
    let mut held_count = 0usize;
    let mut held_scope = None;
    for choice in choices {
        // Reviewer admission always needs another family (backlog 1k);
        // an analyst keeps the configured policy.
        if choice.independence != RouteIndependence::OtherFamily && review.is_some() {
            continue;
        }
        if workflow.review.independence == "require"
            && choice.independence == RouteIndependence::SameModel
        {
            continue;
        }
        let Some(route) = routes.definition.as_ref().and_then(|definition| {
            definition
                .route
                .iter()
                .find(|route| route.id == choice.binding.route_id)
        }) else {
            continue;
        };
        if choice.independence
            != RouteIndependence::compare(
                &author.model,
                author_family.as_deref(),
                &route.model,
                &route.family,
            )
        {
            continue;
        }
        candidate_count = candidate_count.saturating_add(1);
        let blocker =
            role_route_admission_blocker_on(tx, &project_id, &choice.binding, Some(scope))?;
        if let Some(blocker) = blocker {
            if blocker.reason == eliot_core::ClaimBlockerReason::Hold {
                held_count = held_count.saturating_add(1);
                if held_scope.is_none() {
                    held_scope = blocker.blocking_ids.first().cloned();
                }
            }
            continue;
        }
        // An unrelated routes edit does not change the failed assignment.
        let mut history = failures.iter().enumerate().filter(|(_, failure)| {
            let prior = &failure.binding;
            let current = &choice.binding;
            prior.route_id == current.route_id
                && prior.same_session_owner(current)
                && prior.model == current.model
                && prior.process_profile_id == current.process_profile_id
                && prior.process_profile_rev == current.process_profile_rev
        });
        let Some((position, latest)) = history.next() else {
            selected = Some(choice);
            break;
        };
        // Recurrence is evidence for the analyst, never a route ban.
        if stopped.is_some()
            && let Some((_, earlier)) = history.find(|(_, prior)| {
                prior.outcome == latest.outcome && prior.stop.attempt_id != latest.stop.attempt_id
            })
        {
            repeats.push(json!({
                "route": choice.binding.route_id, "request": latest.outcome,
                "attempts": [earlier.stop.attempt_id, latest.stop.attempt_id],
            }));
        } else if retry.is_none_or(|(index, _)| position > index) {
            // Prefer a new path, then the least recently tried transient miss.
            retry = Some((position, choice));
        }
    }
    let Some(choice) = selected.or_else(|| retry.map(|(_, choice)| choice)) else {
        if candidate_count > 0
            && candidate_count == held_count + repeats.len()
            && let Some(scope) = held_scope
        {
            provider_holds::activate_task_route_hold_wait_tx(tx, &scope, now)?;
        }
        if let Some(review) = review {
            if !repeats.is_empty()
                && let Some(failure) = stopped
            {
                let events = review::diagnose_missing_verdict_tx(
                    tx,
                    state,
                    &failure.stop,
                    review,
                    repeats,
                    now,
                )?;
                return Ok(Change {
                    value: None,
                    events,
                });
            }
            tasks::sync_task_wait_tx(tx, &scope.task, Some("review_independent_route"), now)?;
        }
        return Ok(Change::without_events(None));
    };
    let deadline_ms = i64::MAX;
    let attempt = TaskAttempt {
        id: scope.attempt_id.clone(),
        task: scope.task.clone(),
        role,
        n: db!(tx.query_row(
            "SELECT COALESCE(MAX(n),0)+1 FROM task_attempts WHERE task_id=?1 AND role=?2",
            params![scope.task, enum_text(role)?],
            |row| row.get(0),
        )),
        r#gen: scope.r#gen,
        authorized_rev: scope.rev,
        route_binding: choice.binding.clone(),
        deadline_ms,
        status: AttemptStatus::Starting,
        native_work: NativeWorkEvidence::NotObserved,
        independence: Some(choice.independence),
    };
    let events = admit_auxiliary_attempt_tx(tx, state, attempt, &scope.op_id, now)?;
    Ok(Change {
        value: Some(choice.independence),
        events,
    })
}

pub(super) fn analysis_author_family_on(
    conn: &Connection,
    binding: &AcceptedRouteBinding,
) -> Result<Option<String>> {
    Ok(definitions::route_at_binding(conn, binding)?.map(|route| route.family))
}

/// The admission and acceptance rule (backlog 1k): the reviewer must be from
/// another family than the author, compared on the real route bindings.
pub(super) fn reviewer_is_other_family_on(
    conn: &Connection,
    author_binding: &AcceptedRouteBinding,
    reviewer_binding: &AcceptedRouteBinding,
) -> Result<bool> {
    let author_family = analysis_author_family_on(conn, author_binding)?;
    let reviewer_family = analysis_author_family_on(conn, reviewer_binding)?;
    Ok(reviewer_family.as_deref().is_some_and(|family| {
        RouteIndependence::compare(
            &author_binding.model,
            author_family.as_deref(),
            &reviewer_binding.model,
            family,
        ) == RouteIndependence::OtherFamily
    }))
}

pub(super) fn review_slot_available(
    conn: &Connection,
    state: &core::TaskExecutionState,
) -> Result<bool> {
    let Some(current) = state
        .current_attempt
        .as_ref()
        .filter(|_| state.status == TaskStatus::Review)
    else {
        return Ok(false);
    };
    match current.status {
        AttemptStatus::Parked => Ok(true),
        AttemptStatus::Lost => Ok(current.native_work == NativeWorkEvidence::ConfirmedAbsent),
        AttemptStatus::Stopped => stop_proved_on(conn, current),
        _ => Ok(false),
    }
}

pub(super) fn review_author_route(
    conn: &Connection,
    author: &CommandScope,
) -> Result<AcceptedRouteBinding> {
    let binding: String = conn.query_row(
        "SELECT route_binding_json FROM task_attempts WHERE task_id=?1 AND gen=?2 AND attempt_id=?3
           AND (role IN ('executor','manager') OR (role='analyst' AND EXISTS (
               SELECT 1 FROM tasks WHERE id=?1 AND mode='aggregate' AND split_by_attempt_id=?3)))",
        params![author.task, author.r#gen, author.attempt_id],
        |row| row.get(0),
    ).map_err(sql_error!())?;
    serde_json::from_str(&binding).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored review author route is invalid",
        )
    })
}
