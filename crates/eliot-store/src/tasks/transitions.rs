use super::*;

// Expired (common-dir, Task) pairs and the earliest still-live reservation.
type ReviewReservations = (Vec<(String, String)>, Option<i64>);

// Apply the same revision fences to new evidence and to retained history
// during upgrade. The manager reads only the latest matching fact.
pub(crate) fn record_manager_evidence_tx(
    tx: &Transaction<'_>,
    kind: &str,
    seq: i64,
    data: &Value,
) -> Result<()> {
    let subject = &data["subject"];
    let scope = &data["scope"];
    let task = data["task_id"].as_str().or_else(|| scope["task"].as_str());
    match kind {
        "task.done" | "task.step_merged" | "task.cancelled" | "task.integration_cancel_applied" => {
            let rev = scope["rev"].as_i64().or_else(|| subject["rev"].as_i64());
            db!(tx.execute(
                "UPDATE tasks SET terminal_seq=?2,terminal_kind=?3,terminal_rev=rev,terminal_gen=gen
                 WHERE id=?1 AND parent IS NOT NULL AND CASE ?3
                   WHEN 'task.done' THEN rev=?4
                   WHEN 'task.step_merged' THEN EXISTS (
                     SELECT 1 FROM integration_steps s WHERE s.id=?5 AND s.task_id=tasks.id
                       AND s.rev=tasks.rev AND s.gen=tasks.gen)
                   ELSE 1 END",
                params![task, seq, kind, rev, data["step_id"].as_str()],
            ));
        }
        "task.verdict_recorded" => {
            let request = &data["verdict"]["request"];
            if request["kind"] == "review" && request["verdict"] == "reject" {
                db!(tx.execute(
                    "UPDATE tasks SET rejected_review=?3,rejected_review_rev=rev
                     WHERE id=?1 AND rev=?2 AND mode='aggregate'",
                    params![
                        scope["task"].as_str(),
                        scope["rev"].as_i64(),
                        encode_json(request)?
                    ],
                ));
            }
        }
        "task.gate_rejected" if data["held_reason"] == "children" => {
            db!(tx.execute(
                "UPDATE tasks SET rejected_acceptance=json_object('gate_id',?2,'reason',?3),
                                  rejected_acceptance_rev=rev,rejected_acceptance_gen=gen
                 WHERE id=?1 AND EXISTS (
                   SELECT 1 FROM task_admissions v WHERE v.id=?2 AND v.method='task.verdict'
                     AND v.task_id=tasks.id
                     AND json_extract(v.receipt,'$.verdict.request.subject.rev')=tasks.rev
                     AND json_extract(v.receipt,'$.verdict.request.subject.gen')=tasks.gen)",
                params![task, data["gate_id"].as_str(), data["reason"].as_str()],
            ));
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn write_task_infra_retry_tx(
    tx: &Transaction<'_>,
    task: &str,
    retry: Option<&InfraRetry>,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET counters=CASE WHEN ?2 IS NULL THEN json_remove(counters,'$.infra_retry')
                   ELSE json_set(counters,'$.infra_retry',json(?2)) END WHERE id=?1",
        params![task, retry.map(encode_json).transpose()?]
    ));
    Ok(())
}

/// Store the current wait independently of delivery. Cleanup, CheckRuns and
/// custody can outlive the current Attempt and must not replace its wait.
pub(crate) fn sync_task_notice_tx(
    tx: &Transaction<'_>,
    thread: &str,
    wait: Option<&core::api::OwnerWait>,
    now: i64,
) -> Result<()> {
    write_task_wait_tx(tx, thread, wait, now, None)
}

pub(crate) fn task_wait_owner_on(
    conn: &Connection,
    kind: &str,
    key: &str,
) -> Result<Option<String>> {
    let sql = match kind {
        "task-cleanup" | "task-custody" => "SELECT task_id FROM task_attempts WHERE attempt_id=?1",
        "task-check" => "SELECT task_id FROM check_runs WHERE id=?1",
        "task-steer" => "SELECT task_id FROM task_detector_steers WHERE op_id=?1",
        _ => return Ok(Some(key.to_owned())),
    };
    conn.query_row(sql, [key], |row| row.get(0))
        .optional()
        .map_err(sql_error!())
}

fn write_task_wait_tx(
    tx: &Transaction<'_>,
    thread: &str,
    wait: Option<&core::api::OwnerWait>,
    now: i64,
    imported_at: Option<i64>,
) -> Result<()> {
    let (kind, key) = thread
        .split_once(':')
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Missing Task wait key"))?;
    let task = task_wait_owner_on(tx, kind, key)?;
    let path = match kind {
        "task" => "$.wait".to_owned(),
        "task-manager" => "$.manager_wait".to_owned(),
        "task-cloud" => "$.cloud_wait".to_owned(),
        _ => format!("$.waits.\"{thread}\""),
    };
    let mut wait = wait.cloned();
    if let Some(wait) = &mut wait
        && wait.next_at_ms.is_some()
    {
        wait.owner_action = None;
    }
    // A ready Task already carries its complete blocker in the claim receipt.
    if kind != "task-claim" {
        let body = wait.as_ref().map(encode_json).transpose()?;
        db!(tx.execute(
            "UPDATE tasks SET counters=CASE WHEN ?3 IS NULL THEN json_remove(counters,?2)
             ELSE json_set(counters,?2,json_object('value',json(?3),'since',
               CASE WHEN json_extract(counters,?2||'.value.reason')=json_extract(?3,'$.reason')
                    THEN json_extract(counters,?2||'.since') ELSE ?4 END)) END
             WHERE id=?1 AND json_extract(counters,?2||'.value') IS NOT ?3
               AND (?5 OR json_extract(counters,?2) IS NULL)",
            params![
                task,
                path,
                body,
                imported_at.unwrap_or(now),
                imported_at.is_none()
            ],
        ));
    }
    crate::coordination::sync_owner_wait_tx(
        tx,
        thread,
        wait.as_ref().filter(|wait| wait.owner_action.is_some()),
        now,
    )
}

/// Import open pre-split notices at Store upgrade. Retain the original delivery
/// (including its acknowledgement) when the Owner still has a decision.
pub(crate) fn migrate_task_waits_tx(tx: &Transaction<'_>, now: i64) -> Result<()> {
    let mut stmt = db!(tx.prepare(
        "SELECT thread,text,admitted_at FROM messages WHERE recipient=0 AND sender='swarm'
         AND owner_wait_closed_at IS NULL AND (thread GLOB 'task:*' OR thread GLOB 'task-*')"
    ));
    let rows = db!(stmt.query_map([], |row| Ok((
        row.get::<_, String>(0)?,
        row.get::<_, String>(1)?,
        row.get::<_, i64>(2)?
    ))));
    let notices = db!(rows.collect::<rusqlite::Result<Vec<_>>>());
    for (thread, raw, since) in notices {
        match thread.split_once(':').map(|(kind, _)| kind) {
            Some("task-review-route" | "task-analysis-route" | "task-workspace") => {
                crate::coordination::sync_owner_wait_tx(tx, &thread, None, now)?;
                continue;
            }
            Some(
                "task" | "task-cleanup" | "task-manager" | "task-claim" | "task-cloud"
                | "task-dependency" | "task-dispatch" | "task-custody" | "task-check"
                | "task-steer",
            ) => {}
            _ => continue,
        }
        let mut wait: core::api::OwnerWait = decode(&raw)?;
        if matches!(
            wait.reason.as_str(),
            "task_cleanup_gate" | "task_cleanup_dirty_workspace"
        ) {
            wait.next_at_ms = None;
        } else if wait.owner_action.as_deref() == Some("No action is needed now.")
            || matches!(
                wait.reason.as_str(),
                "integration_target_access"
                    | "integration_sender_access"
                    | "integration_forge_unreadable"
                    | "integration_ci_unreadable"
                    | "detector_steer_disk_reserve"
                    | TASK_REPLACEMENT_DISK_WAIT
                    | "retained_claim_gate_rejected"
            )
        {
            wait.owner_action = None;
        }
        write_task_wait_tx(tx, &thread, Some(&wait), now, Some(since))?;
    }
    Ok(())
}

pub(crate) fn reset_task_aux_restarts_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET counters=json_set(counters,'$.aux_restarts',0) WHERE id=?1",
        [task]
    ));
    Ok(())
}

pub(crate) fn record_task_analyst_failure_tx(
    tx: &Transaction<'_>,
    task: &str,
    analyst: &str,
    author: &str,
) -> Result<u32> {
    Ok(db!(tx.query_row(
        "UPDATE tasks SET current_attempt_id=?3,counters=json_set(counters,'$.aux_restarts',
            COALESCE(json_extract(counters,'$.aux_restarts'),0)+1)
         WHERE id=?1 AND status='held' AND held_reason='analysis' AND current_attempt_id=?2
         RETURNING json_extract(counters,'$.aux_restarts')",
        params![task, analyst, author],
        |row| row.get(0),
    )))
}

pub(crate) fn restore_analysis_author_tx(
    tx: &Transaction<'_>,
    task: &str,
    analyst: &str,
    author: &str,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET current_attempt_id=?3
         WHERE id=?1 AND current_attempt_id=?2 AND status='held' AND held_reason='analysis'",
        params![task, analyst, author],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Analysis assignment changed before the decision",
        ));
    }
    Ok(())
}

pub(crate) fn create_task_definition_tx(
    tx: &Transaction<'_>,
    request: &TaskCreateRequest,
    scope_admission: Result<()>,
    now: i64,
) -> Result<TaskMutationResponse> {
    request.validate()?;
    require_task_definition_project_on(tx, &request.definition)?;
    scope_admission?;
    let (workflow_rev, workflow) = accepted_task_workflow(tx)?;
    check_dependencies(tx, &request.id, &request.definition.depends)?;
    let mut definition = request.definition.clone();
    let review = *definition.review.get_or_insert(workflow.review.enabled);
    let (status, held_reason) = match definition.mode {
        TaskMode::Direct => (TaskStatus::Ready, None),
        TaskMode::Aggregate => (TaskStatus::Held, Some("children")),
    };
    db!(tx.execute(
    "INSERT INTO tasks(id,rev,status,request,scope,kind,mode,review,depends,held_reason,project_id,
       budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,usd_left,
       counters,created_at,updated_at)
     VALUES (?1,1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?1,?11,0,0,NULL,?12,?13,?13)",
    params![request.id, enum_text(status)?, definition.source_request,
        encode_json(&definition.scope)?, enum_text(definition.kind)?,
        enum_text(definition.mode)?, review, encode_json(&definition.depends)?,
        held_reason, definition.project_id, workflow_rev, initial_task_counters()?, now],
));
    insert_revision(tx, &request.id, 1, None, &definition)?;
    sync_task_wait_tx(tx, &request.id, held_reason, now)?;
    Ok(TaskMutationResponse {
        id: request.id.clone(),
        task_id: request.id.clone(),
        rev: 1,
        status,
        held_reason: held_reason.map(str::to_owned),
        plan_ready: false,
        edit_disposition: None,
    })
}

impl Store {
    /// Clear display/control pointers left by completed Tasks with settled reviewers.
    /// Verdict receipts and exact Attempt and custody records retain their identities.
    pub fn retire_completed_review_assignments(&mut self) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute(
                "UPDATE tasks AS t SET current_attempt_id=NULL
                 WHERE t.status='done' AND t.current_attempt_id IS NOT NULL
                   AND EXISTS (SELECT 1 FROM task_attempts a
                     JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
                     WHERE a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
                       AND a.role='reviewer' AND a.status='stopped' AND c.stop_proof_json IS NOT NULL)
                   AND NOT EXISTS (SELECT 1 FROM task_runtime_intents i
                     WHERE i.attempt_id=t.current_attempt_id AND i.state IN ('planned','sending','unknown'))",
                [],
            ));
            Ok(())
        })
    }

    pub fn integration_review_reservations(&self, _now: i64) -> Result<ReviewReservations> {
        self.ensure_committed_reads()?;
        Ok((Vec::new(), None))
    }

    pub fn release_expired_integration_review_reservation(
        &mut self,
        _task: &str,
        _now: i64,
    ) -> Result<Option<Event>> {
        Ok(None)
    }

    pub(crate) fn cancelled_plan_child(&self, task_id: &str) -> Result<Option<(String, String)>> {
        cancelled_plan_child_on(&self.connection, task_id)
    }

    /// Recheck membership and the committed child outcome before changing the parent.
    pub fn replan_after_child_cancellation(
        &mut self,
        task_id: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        if self.cancelled_plan_child(task_id)?.is_none() {
            return Ok(Vec::new());
        }
        self.task_write(|tx| {
            let Some((reason, child)) = cancelled_plan_child_on(tx, task_id)? else {
                return Ok(Vec::new());
            };
            if settled_plan_child_subtree_on(tx, task_id, &child)?.is_none() {
                return Ok(Vec::new());
            }
            db!(tx.execute(
                "UPDATE tasks SET plan_ready=0,updated_at=?2 WHERE id=?1",
                params![task_id, now],
            ));
            let mut wait = task_owner_wait(&reason);
            wait.reason = format!("Child Task {child} was cancelled.");
            if reason == "blocked:owner_stop" {
                wait.next_step = "Recheck the plan after the owner resumes the Task.".into();
                wait.owner_action = Some("Resume the Task when replanning may continue.".into());
            }
            crate::tasks::sync_task_notice_tx(tx, &format!("task:{task_id}"), Some(&wait), now)?;
            Ok(vec![insert_task_event(
                tx,
                now,
                "task.child_cancelled",
                task_id,
                json!({"task_id":task_id,"child_task_id":child}),
            )?])
        })
    }
}

fn cancelled_plan_child_on(conn: &Connection, task: &str) -> Result<Option<(String, String)>> {
    let sql = format!(
        "SELECT parent.held_reason,({CANCELLED_PLAN_CHILD} ORDER BY child.id LIMIT 1)
         FROM tasks parent WHERE parent.id=?1 AND {WAITING_CHILDREN}
         AND EXISTS ({CANCELLED_PLAN_CHILD})"
    );
    conn.query_row(&sql, [task], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()
        .map_err(sql_error!())
}

pub(crate) fn settle_task_plan_admission_tx(
    tx: &Transaction<'_>,
    parent: &TaskSummary,
    plan_id: &str,
    record: &impl serde::Serialize,
    receipt: &TaskPlanResponse,
    now: i64,
) -> Result<Event> {
    let task_id = &parent.task_id;
    write_task_plan_receipt_tx(tx, task_id, plan_id, record)?;
    let cleared = db!(tx.execute(
        "UPDATE tasks SET plan_pending_id=NULL,updated_at=?3
                 WHERE id=?1 AND plan_pending_id=?2",
        params![task_id, plan_id, now],
    ));
    if cleared != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Pending plan changed during settlement",
        ));
    }
    if parent.status == TaskStatus::Held
        && parent.held_reason.as_deref() == Some("children")
        && let Some(reason) = receipt.reason.as_ref()
    {
        let mut wait = task_owner_wait("children");
        wait.reason = format!("Task plan {} was not applied. {reason}", plan_id);
        crate::tasks::sync_task_notice_tx(tx, &format!("task:{task_id}"), Some(&wait), now)?;
    }
    insert_task_event(
        tx,
        now,
        "task.plan_settled",
        task_id,
        json!({"task_id":task_id,"receipt":receipt}),
    )
}

pub(crate) fn commit_task_plan_tx(
    tx: &Transaction<'_>,
    parent: &TaskSummary,
    request: &TaskPlanRequest,
    analyst_split: bool,
    now: i64,
    validate_children: impl FnOnce(&Connection, &TaskPlanRequest) -> Result<()>,
    cancel_child: impl Fn(&Transaction<'_>, &str) -> Result<Vec<Event>>,
) -> Result<(i64, Vec<String>, Vec<Event>)> {
    request.validate()?;
    let (definition, previous): (String, String) = db!(tx.query_row(
        "SELECT e.definition,t.children FROM tasks t
         JOIN export_pending e ON e.task_id=t.id AND e.rev=t.rev
         WHERE t.id=?1 AND t.rev=?2",
        params![parent.task_id, parent.rev],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    let mut definition: TaskDefinition = decode(&definition)?;
    if analyst_split {
        definition.mode = TaskMode::Aggregate;
        definition.kind = core::api::TaskKind::Report;
    }
    let previous: Vec<TaskPlanMember> = decode(&previous)?;
    let revision = parent.rev.checked_add(1).ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task revision exceeds Store bounds",
        )
    })?;
    let mut events = Vec::new();
    for member in previous {
        let retain = request.full_next_child_set.0.iter().any(|child| {
            matches!(child, TaskPlanChild::Retained { task_id, .. } if task_id == &member.task_id)
        });
        if !retain {
            events.extend(remove_task_plan_child_tx(
                tx,
                &parent.task_id,
                &member.task_id,
                &cancel_child,
            )?);
        }
    }
    validate_children(tx, request)?;

    let mut members = Vec::with_capacity(request.full_next_child_set.0.len());
    for (slot, child) in request.full_next_child_set.0.iter().enumerate() {
        match child {
            TaskPlanChild::Retained {
                task_id,
                expected_rev,
                criteria,
                ..
            } => {
                members.push(TaskPlanMember {
                    task_id: task_id.clone(),
                    rev: *expected_rev,
                    criteria: criteria.clone(),
                });
            }
            TaskPlanChild::New {
                definition,
                criteria,
                ..
            } => {
                let child_id = ulid::Ulid::generate().to_string();
                events.push(insert_task_plan_child_tx(
                    tx,
                    parent,
                    &child_id,
                    definition,
                    &request.id,
                    slot,
                    now,
                )?);
                members.push(TaskPlanMember {
                    task_id: child_id,
                    rev: 1,
                    criteria: criteria.clone(),
                });
            }
        }
    }
    let rows = db!(tx.execute(
        "UPDATE tasks SET rev=?2,children=?3,plan_ready=1,split_by_attempt_id=?4,
           counters=json_set(counters,'$.aux_restarts',0),
           current_attempt_id=NULL,result=NULL,gate_wait=NULL,updated_at=?5,mode=?8,kind=?9
         WHERE id=?1 AND rev=?6 AND plan_pending_id=?7",
        params![
            parent.task_id,
            revision,
            encode_json(&members)?,
            request.attempt_id,
            now,
            parent.rev,
            request.id,
            enum_text(definition.mode)?,
            enum_text(definition.kind)?,
        ],
    ));
    if rows != 1 {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task plan is no longer current",
        ));
    }
    retire_dependency_gate_tx(tx, &parent.task_id, TaskStatus::Held, now)?;
    insert_revision(tx, &parent.task_id, revision, Some(parent.rev), &definition)?;
    sync_task_wait_tx(tx, &parent.task_id, Some("children"), now)?;
    Ok((
        revision,
        members.into_iter().map(|member| member.task_id).collect(),
        events,
    ))
}

pub(crate) fn initial_task_counters() -> Result<String> {
    encode_json(&json!({
        "false_done":0, "review_rejects":0, "launch_failures":0, "aux_restarts":0,
        "stop_blocks":0, "replacements":0, "no_progress_turns":0, "no_progress":0,
        "restarts_10min":0, "cant":0,
    }))
}

fn insert_task_plan_child_tx(
    tx: &Transaction<'_>,
    parent: &TaskSummary,
    child_id: &str,
    definition: &TaskDefinition,
    operation: &str,
    slot: usize,
    now: i64,
) -> Result<Event> {
    if definition.kind == TaskKind::Change {
        require_task_definition_project_on(tx, definition)?;
    }
    check_dependencies(tx, child_id, &definition.depends)?;
    let mut definition = definition.clone();
    let (workflow_rev, workflow) = accepted_task_workflow(tx)?;
    let review = *definition.review.get_or_insert(workflow.review.enabled);
    let kind = enum_text(definition.kind)?;
    let mode = enum_text(definition.mode)?;
    let (status, held_reason) = match definition.mode {
        TaskMode::Direct => (TaskStatus::Ready, None),
        TaskMode::Aggregate => (TaskStatus::Held, Some("children")),
    };
    db!(tx.execute(
        "INSERT INTO tasks(id,rev,status,request,scope,kind,mode,review,depends,held_reason,
           project_id,parent,budget_root_id,creation_workflow_rev,attempts_left,
           wall_left_ms,usd_left,counters,created_at,updated_at)
         VALUES (?1,1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?1,?12,0,0,NULL,?13,?14,?14)",
        params![
            child_id,
            enum_text(status)?,
            definition.source_request,
            encode_json(&definition.scope)?,
            kind,
            mode,
            review,
            encode_json(&definition.depends)?,
            held_reason,
            definition.project_id,
            parent.task_id,
            workflow_rev,
            initial_task_counters()?,
            now
        ],
    ));
    insert_revision(tx, child_id, 1, None, &definition)?;
    sync_task_wait_tx(tx, child_id, held_reason, now)?;
    insert_child_created_event(tx, now, &parent.task_id, child_id, operation, slot, status)
}

pub(crate) fn set_provider_wait_tx(
    tx: &Transaction<'_>,
    task: &str,
    scope: Option<&str>,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET provider_wait_scope=?2 WHERE id=?1",
        params![task, scope],
    ));
    Ok(())
}

pub(crate) fn finish_dependency_edit_tx(
    tx: &Transaction<'_>,
    task: &str,
    receipt: &TaskMutationResponse,
) -> Result<()> {
    if receipt.task_id != task {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "The dependency edit is no longer pending",
        ));
    }
    finish_task_edit_receipt_tx(tx, &receipt.id, task, &receipt, true)?;
    db!(tx.execute(
        "UPDATE tasks SET pending_edit_id=NULL WHERE id=?1 AND pending_edit_id=?2",
        params![task, receipt.id],
    ));
    Ok(())
}

pub(crate) fn bind_dependency_gate_tx(
    tx: &Transaction<'_>,
    view: &TaskGateView,
    now: i64,
) -> Result<Event> {
    db!(tx.execute(
        "UPDATE tasks SET pending_edit_id=?2 WHERE id=?1 AND pending_edit_id IS NULL",
        params![view.task_id, view.id],
    ));
    let mut wait = task_owner_wait("gate:dependency");
    wait.owner_action = Some(format!(
        "Approve or reject dependency Gate {} with swarm task gate-decide.",
        view.id,
    ));
    crate::tasks::sync_task_notice_tx(
        tx,
        &format!("task-dependency:{}", view.task_id),
        Some(&wait),
        now,
    )?;
    insert_task_event(
        tx,
        now,
        "task.dependency_proposed",
        &view.task_id,
        json!(view),
    )
}

pub(crate) fn edit_task_definition_tx(
    tx: &Transaction<'_>,
    request: &TaskEditRequest,
    task: TaskSummary,
    now: i64,
    apply_execution: impl FnOnce(
        &TaskDefinition,
        Option<String>,
    ) -> Result<core::TaskExecutionTransition>,
) -> Result<(TaskMutationResponse, core::TaskExecutionTransition)> {
    validate_task_edit_on(tx, request, &task)?;
    let mut definition = request.definition.clone();
    let review = *definition.review.get_or_insert(task.review);
    let unmet_dependency = if matches!(task.status, TaskStatus::Claimed | TaskStatus::Running) {
        let old_depends = task_dependencies_on(tx, &task.task_id)?;
        let mut unmet = None;
        for dependency in &definition.depends {
            if old_depends.iter().any(|old| old == dependency) {
                continue;
            }
            let status: Option<String> = tx
                .query_row(
                    "SELECT status FROM tasks WHERE id=?1",
                    [dependency],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if status.as_deref() != Some("done") {
                unmet = Some(dependency.clone());
                break;
            }
        }
        unmet
    } else {
        None
    };
    let execution = apply_execution(&definition, unmet_dependency)?;
    let rev = execution.state.rev;
    let reset_plan = task.mode == TaskMode::Aggregate && task.status == TaskStatus::Held;
    db!(tx.execute(
        "UPDATE tasks SET rev=?2,request=?3,scope=?4,kind=?5,review=?6,depends=?7,
          gate_wait=NULL,result=NULL,queue_ticket=0,updated_at=?8,project_id=?9,
          prev_status=CASE WHEN ?10 THEN NULL ELSE prev_status END,
          held_reason_before=CASE WHEN ?10 THEN NULL
              WHEN ?11 AND held_reason='blocked:owner_stop' THEN 'children'
              ELSE held_reason_before END,
          plan_ready=CASE WHEN ?11 THEN 0 ELSE plan_ready END
         WHERE id=?1",
        params![
            task.task_id,
            rev,
            definition.source_request,
            encode_json(&definition.scope)?,
            enum_text(definition.kind)?,
            review,
            encode_json(&definition.depends)?,
            now,
            definition.project_id,
            task.status == TaskStatus::Held && execution.state.status != TaskStatus::Held,
            reset_plan,
        ],
    ));
    insert_revision(tx, &task.task_id, rev, Some(task.rev), &definition)?;
    crate::tasks::sync_task_notice_tx(tx, &format!("task-claim:{}", task.task_id), None, now)?;
    let response = TaskMutationResponse {
        id: request.id.clone(),
        task_id: task.task_id,
        rev,
        status: execution.state.status,
        held_reason: execution.state.held_reason.clone(),
        plan_ready: task.plan_ready && !reset_plan,
        edit_disposition: None,
    };
    Ok((response, execution))
}

pub(crate) fn update_task_pending_tx(
    tx: &Transaction<'_>,
    task: &str,
    pending: &[Value],
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET pending=?2,updated_at=?3 WHERE id=?1",
        params![task, encode_json(&pending)?, now]
    ));
    Ok(())
}

pub(crate) fn append_task_pending_tx(
    tx: &Transaction<'_>,
    task: &str,
    value: &Value,
    now: i64,
) -> Result<()> {
    let raw: String = db!(
        tx.query_row("SELECT pending FROM tasks WHERE id=?1", [task], |row| row
            .get(0))
    );
    let mut pending: Vec<Value> = decode(&raw)?;
    pending.push(value.clone());
    let edit_id = value["id"]
        .as_str()
        .filter(|_| value["kind"].as_str() == Some("edit"));
    db!(tx.execute(
        "UPDATE tasks SET pending=?2,updated_at=?3,pending_edit_id=COALESCE(?4,pending_edit_id) WHERE id=?1",
        params![task, encode_json(&pending)?, now, edit_id],
    ));
    Ok(())
}

pub(crate) fn write_previous_hold_tx(
    tx: &Transaction<'_>,
    task: &str,
    stage: Option<TaskStatus>,
    reason: Option<&str>,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET prev_status=?2,held_reason_before=?3 WHERE id=?1",
        params![task, stage.map(enum_text).transpose()?, reason]
    ));
    Ok(())
}

pub(crate) fn apply_task_execution_state_tx(
    tx: &Transaction<'_>,
    state: &eliot_core::TaskExecutionState,
    now: i64,
) -> Result<()> {
    let launch_failures = i64::from(state.launch_failures);
    // A reviewer stopping without approval relinquishes the rebase reservation.
    let review_stopping = state.status == TaskStatus::Review
        && state.current_attempt.as_ref().is_some_and(|a| {
            a.role == eliot_core::AttemptRole::Reviewer
                && a.status == eliot_core::AttemptStatus::Stopping
        });
    let current_attempt = state
        .current_attempt
        .as_ref()
        .filter(|attempt| {
            !(state.status == TaskStatus::Done
                && attempt.role == eliot_core::AttemptRole::Reviewer
                && attempt.status == eliot_core::AttemptStatus::Stopped)
        })
        .map(|attempt| attempt.id.as_str());
    let changed = db!(tx.execute(
        "UPDATE tasks SET status=?2,gen=?3,
             queue_ticket=CASE WHEN ?10 OR ?2 IN ('held','done','cancelled','running','ready') THEN 0 ELSE queue_ticket END,
             counters=json_set(CASE WHEN gen<>?3 THEN json_set(counters,
                 '$.no_progress_turns',0,'$.no_progress',0,'$.review_rejects',0)
                 ELSE counters END,'$.launch_failures',?4,'$.false_done',?9),held_reason=?5,
             prev_status=CASE WHEN ?5='infra' AND status<>'held'
                        THEN CASE status WHEN 'claimed' THEN 'ready' ELSE status END ELSE prev_status END,
             current_attempt_id=?6,updated_at=?7 WHERE id=?1 AND rev=?8",
        params![
            state.task_id,
            enum_text(state.status)?,
            state.r#gen,
            launch_failures,
            state.held_reason,
            current_attempt,
            now,
            state.rev,
            i64::from(state.false_done),
            review_stopping,
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task execution state changed during transition",
        ));
    }
    if matches!(state.status, TaskStatus::Done | TaskStatus::Cancelled) {
        retire_dependency_gate_tx(tx, &state.task_id, state.status, now)?;
    }
    if state.status != TaskStatus::Ready {
        crate::tasks::sync_task_notice_tx(tx, &format!("task-claim:{}", state.task_id), None, now)?;
    }
    if state.status == TaskStatus::Running {
        let trial: bool = db!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks t JOIN provider_holds h ON h.scope=t.provider_wait_scope
               WHERE t.id=?1)",
            [&state.task_id], |row| row.get(0)
        ));
        if trial {
            return Ok(());
        }
    }
    let wait = match state.status {
        TaskStatus::Held
            if state.held_reason.as_deref() == Some("gate:replace_executor")
                && !db!(tx.query_row(
                    "SELECT json_extract(gate_wait,'$.state') IS 'open'
                   AND json_extract(gate_wait,'$.subject.kind') IS 'replace_executor'
                 FROM tasks WHERE id=?1",
                    [&state.task_id],
                    |row| row.get::<_, bool>(0)
                )) =>
        {
            Some("replacement_route")
        }
        TaskStatus::Held
            if matches!(
                state.held_reason.as_deref(),
                Some("gate" | "gate:accept_review" | "gate:analysis_verdict")
            ) && state
                .current_attempt
                .as_ref()
                .is_some_and(|attempt| attempt.status == core::AttemptStatus::Stopping) =>
        {
            let mut wait = task_owner_wait(state.held_reason.as_deref().unwrap_or("gate"));
            wait.owner_action = None;
            return sync_task_notice_tx(tx, &format!("task:{}", state.task_id), Some(&wait), now);
        }
        TaskStatus::Held if state.held_reason.as_deref() == Some("provider") => {
            task_cyber_policy_wait_on(tx, &state.task_id)?
                .filter(|refusal| refusal.r#final)
                .map(|_| CYBER_POLICY_WAIT)
        }
        TaskStatus::Held => state.held_reason.as_deref(),
        TaskStatus::Queued => Some("queued"),
        TaskStatus::Review => Some(match state.current_attempt.as_ref() {
            Some(attempt)
                if attempt.status == eliot_core::AttemptStatus::Stopping
                    || (attempt.status == eliot_core::AttemptStatus::Lost
                        && attempt.native_work
                            != eliot_core::NativeWorkEvidence::ConfirmedAbsent) =>
            {
                "review_custody"
            }
            Some(attempt)
                if attempt.role == eliot_core::AttemptRole::Reviewer
                    && matches!(
                        attempt.status,
                        eliot_core::AttemptStatus::Starting | eliot_core::AttemptStatus::Running
                    ) =>
            {
                "review_verdict"
            }
            _ => "review_admission",
        }),
        TaskStatus::Integrating => Some("integration_preparing"),
        _ => None,
    };
    sync_task_wait_tx(tx, &state.task_id, wait, now)
}

pub(crate) fn replace_task_check_result_tx(
    tx: &Transaction<'_>,
    task: &str,
    result: &TaskResult,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET result=?2 WHERE id=?1",
        params![task, encode_json(result)?]
    ));
    Ok(())
}

/// A compatible Verdict survives retries of this exact result. A later
/// submission or workflow revision must establish its own review basis.
pub(crate) fn recheck_review_on(
    conn: &Connection,
    scope: &eliot_core::CommandScope,
    workflow: i64,
) -> Result<Option<(String, String)>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(counters,'$.recheck_review.receipt') FROM tasks
             WHERE id=?1 AND rev=?2 AND gen=?3 AND workflow_rev=?4
               AND json_extract(counters,'$.recheck_review.workflow_rev')=?4
               AND json_extract(counters,'$.recheck_review.op_id')=?5
               AND json_extract(counters,'$.recheck_review.attempt_id')=?6",
            params![
                scope.task,
                scope.rev,
                scope.r#gen,
                workflow,
                scope.op_id,
                scope.attempt_id
            ],
            |row| row.get(0),
        )
        .optional())
    .flatten();
    raw.as_deref().map(decode).transpose()
}

pub(crate) fn store_recheck_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
    workflow: i64,
    result: &TaskResult,
    review: Option<&(String, String)>,
) -> Result<()> {
    let basis = review.map(|receipt| {
        json!({
            "op_id": scope.op_id, "attempt_id": scope.attempt_id,
            "workflow_rev": workflow, "receipt": receipt,
        })
    });
    db!(tx.execute(
        "UPDATE tasks SET result=?2,workflow_rev=?3,
           counters=CASE WHEN ?4 IS NULL THEN json_remove(counters,'$.recheck_review')
                    ELSE json_set(counters,'$.recheck_review',json(?4)) END
         WHERE id=?1",
        params![
            scope.task,
            encode_json(result)?,
            workflow,
            basis.map(|value| value.to_string())
        ],
    ));
    Ok(())
}

pub(crate) fn reset_task_infra_recovery_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET prev_status=NULL,held_reason_before=NULL,
                   counters=json_set(counters,'$.aux_restarts',0) WHERE id=?1",
        [task]
    ));
    Ok(())
}

/// Persist only the immutable report result. The caller owns the state
/// transition and reviewer assignment in the surrounding transaction.
pub(crate) fn store_task_aggregate_report_tx(
    tx: &Transaction<'_>,
    candidate: &TaskAggregateReview,
    result: &TaskResult,
) -> Result<()> {
    let TaskResult::Report {
        scope: TaskReportScope::Aggregate { task, rev, r#gen },
        ..
    } = result
    else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Aggregate review result has non-aggregate provenance",
        ));
    };
    if task != &candidate.task_id || *rev != candidate.rev || *r#gen != candidate.r#gen {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Aggregate review result scope changed",
        ));
    }
    let changed = db!(tx.execute(
        "UPDATE tasks SET result=?2
         WHERE id=?1 AND rev=?3 AND gen=?4 AND mode='aggregate' AND kind='report'
           AND status='held' AND held_reason='children' AND plan_ready=1
           AND result IS NULL",
        params![
            candidate.task_id,
            encode_json(result)?,
            candidate.rev,
            candidate.r#gen
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Aggregate review candidate is no longer current",
        ));
    }
    Ok(())
}

pub(crate) fn bind_task_secret_scan_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
    key: &eliot_core::api::SecretScanKey,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET result=json_set(result,'$.secret_scan',json(?5))
         WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?4 AND status='checking'",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            encode_json(key)?
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Task result changed before scan settlement",
        ));
    }
    Ok(())
}

/// Preserve the original admission receipt. Moving the settlement fence
/// invalidates an observation already in flight, including after rollback.
pub(crate) fn supersede_pending_done_tx(
    tx: &Transaction<'_>,
    task: &str,
    replacement: &str,
    now: i64,
) -> Result<Option<Event>> {
    let pending: Option<(i64, String)> = db!(tx
        .query_row(
            &format!(
                "SELECT e.seq,json_extract(e.data,'$.scope') {PENDING_TASK_DONE}
                  AND t.id=?1 ORDER BY e.seq DESC LIMIT 1"
            ),
            [task],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional());
    let Some((seq, raw)) = pending else {
        return Ok(None);
    };
    let scope: eliot_core::CommandScope = decode(&raw)?;
    if scope.task != task {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task submission identity is inconsistent",
        ));
    }
    settle_task_submission_tx(tx, &scope, seq, None)?;
    insert_task_event(
        tx,
        now,
        "task.done_superseded",
        task,
        json!({
            "task_id": task, "scope": scope, "submission_seq": seq, "superseded_by": replacement,
        }),
    )
    .map(Some)
}

impl Store {
    /// An observation can race a new submission, a pause or a replacement.
    /// Only the original, still dispatchable submission owns this wait.
    pub fn defer_task_done(&mut self, task: &str, seq: i64, detail: &str, now: i64) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute(
                &format!(
                    "UPDATE tasks SET counters=json_set(counters,'$.done_wait',
                    json_object('seq',?2,'detail',?3,'due',?4))
                    WHERE id=?1 AND EXISTS(SELECT 1 {PENDING_TASK_DONE} {TASK_DONE_DISPATCHABLE}
                        AND t.id=?1 AND e.seq=?2)"
                ),
                params![task, seq, detail, now.saturating_add(Self::TASK_RECHECK_MS)],
            ));
            Ok(())
        })
    }
}

pub(crate) fn settle_task_submission_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
    seq: i64,
    result: Option<&eliot_core::api::TaskResult>,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET done_seq=?4,result=?5,counters=json_remove(CASE WHEN ?5 IS NOT NULL THEN
             json_set(counters,'$.no_progress_turns',0,'$.no_progress',0,'$.aux_restarts',0,'$.cant',0) ELSE counters END,'$.done_wait')
         WHERE id=?1 AND rev=?2 AND gen=?3 AND done_seq<?4",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            seq,
            result.map(encode_json).transpose()?
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task submission fence changed",
        ));
    }
    Ok(())
}

pub(crate) fn mark_task_hard_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET hard=1 WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?4",
        params![scope.task, scope.rev, scope.r#gen, scope.attempt_id]
    ));
    Ok(())
}

pub(crate) fn record_task_queue_ticket_tx(
    tx: &Transaction<'_>,
    task: &str,
    seq: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET queue_ticket=?2 WHERE id=?1 AND status='queued' AND queue_ticket=0",
        params![task, seq]
    ));
    Ok(())
}

pub(crate) fn set_task_merge_gate_tx(
    tx: &Transaction<'_>,
    task: &str,
    gate: Option<&str>,
) -> Result<()> {
    set_task_gate_wait_tx(tx, task, "merge", gate, gate.map(|_| "integrating"))
}

pub(crate) fn set_task_gate_wait_tx(
    tx: &Transaction<'_>,
    task: &str,
    kind: &str,
    gate: Option<&str>,
    wait_from: Option<&str>,
) -> Result<()> {
    let updated = db!(tx.execute(
        "UPDATE tasks SET gate_wait=?2,prev_status=CASE WHEN json_extract(?2,'$.state')='open' THEN ?4 ELSE NULL END
         WHERE id=?1 AND (gate_wait IS NULL OR json_extract(gate_wait,'$.subject.kind')=?3)",
        params![task, gate, kind, wait_from],
    ));
    if updated == 0 && gate.is_some() {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Task is waiting on another Gate",
        ));
    }
    Ok(())
}

pub(crate) fn set_executor_replacement_authority_tx(
    tx: &Transaction<'_>,
    task: &str,
    authority: Option<&str>,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET counters=CASE WHEN ?2 IS NULL THEN json_remove(counters,'$.executor_replacement')
         ELSE json_set(counters,'$.executor_replacement',json(?2)) END WHERE id=?1",
        params![task,authority],
    ));
    Ok(())
}

type PublicationInputs = (Option<i64>, Option<i64>, Option<i64>, Option<i64>);

pub(crate) fn record_publication_inputs_tx(
    tx: &Transaction<'_>,
    task: &str,
) -> Result<PublicationInputs> {
    Ok(db!(tx.query_row(
        "UPDATE tasks SET
            verdict_workflow_rev=(SELECT MAX(revision) FROM accepted_definitions WHERE kind='workflow'),
            verdict_publication_rev=(SELECT COALESCE(publication_since,revision)
                FROM project_registrations WHERE id=tasks.project_id)
         WHERE id=?1 RETURNING verdict_workflow_rev,
            (SELECT revision FROM project_registrations WHERE id=tasks.project_id),
            json_extract(result,'$.workflow_rev'),verdict_publication_rev",
        [task], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
    )))
}

pub(crate) fn set_publication_result_tx(
    tx: &Transaction<'_>,
    task: &str,
    ticket: i64,
    merged_oid: Option<&str>,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET queue_ticket=?2,merged_oid=?3 WHERE id=?1",
        params![task, ticket, merged_oid],
    ));
    // A new merged main OID is the deciding input for merge-proof parks:
    // re-arm that repository's pins in the same transaction.
    if merged_oid.is_some() {
        let common: Option<String> = db!(tx
            .query_row(
                "SELECT r.repo_common_dir FROM tasks t
                 JOIN project_registrations r ON r.id=t.project_id WHERE t.id=?1",
                [task],
                |r| r.get(0)
            )
            .optional());
        Store::rearm_parked_git_resources_tx(
            tx,
            common.as_deref(),
            GitParkReason::MergeProof,
            now,
        )?;
    }
    Ok(())
}

/// Update the verified publication result without changing lifecycle state.
/// The integration journal owns the state transition; this helper owns the
/// Task result column so settlement cannot accidentally rewrite other fields.
pub(crate) fn set_integration_task_result_tx(
    tx: &Transaction<'_>,
    task: &str,
    result: Option<&TaskResult>,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET result=?2 WHERE id=?1",
        params![task, result.map(encode_json).transpose()?],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::NotFound,
            "Task disappeared during integration settlement",
        ));
    }
    Ok(())
}

pub(crate) fn settle_held_integration_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<Option<Event>> {
    if !held_publication_settled_tx(tx, task)? {
        return Ok(None);
    }
    settle_deferred_integration_controls_tx(tx, task, false, now)
}

/// Apply one retained integration control after its journal has settled.
/// The caller must have already marked a published Task done and recorded its
/// merged OID; this helper never rolls that fact back.
pub(crate) fn settle_deferred_integration_controls_tx(
    tx: &Transaction<'_>,
    task: &str,
    published: bool,
    now: i64,
) -> Result<Option<Event>> {
    let (pending_raw, mut pending_edit, paused): (String, Option<String>, bool) = db!(tx.query_row(
        "SELECT pending,pending_edit_id,held_reason IS 'blocked:owner_stop' FROM tasks WHERE id=?1",
        [task],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ));
    let pending: Vec<Value> = decode(&pending_raw)?;
    let cancel = pending
        .iter()
        .find(|item| item.get("kind").and_then(Value::as_str) == Some("cancel"));
    if pending_edit.is_some() && dependency_task_gate_on(tx, task)?.is_some() {
        if published || cancel.is_some() {
            let status = if published {
                TaskStatus::Done
            } else {
                TaskStatus::Cancelled
            };
            retire_dependency_gate_tx(tx, task, status, now)?;
        }
        pending_edit = None;
    }
    let stop = paused || pending.iter().any(is_owner_stop);
    let mut rejected_edit = None;
    if cancel.is_none()
        && let Some(edit_id) = pending_edit.as_deref()
    {
        let (request, mut receipt) = deferred_task_edit_on(tx, edit_id)?;
        if let Err(error) = check_dependencies(tx, task, &request.definition.depends) {
            if !matches!(error.code, ErrorCode::Invalid | ErrorCode::NotFound) {
                return Err(error);
            }
            let summary = task_summary(tx, task)?;
            receipt.status = summary.status;
            receipt.held_reason = summary.held_reason;
            receipt.edit_disposition = Some(core::api::TaskEditDisposition::Rejected);
            finish_task_edit_receipt_tx(tx, &receipt.id, &receipt.task_id, &receipt, false)?;
            db!(tx.execute("UPDATE tasks SET pending_edit_id=NULL WHERE id=?1", [task]));
            rejected_edit = Some(insert_task_event(
                tx,
                now,
                "task.dependency_edit_rejected",
                task,
                json!({"task_id":task,"edit_id":edit_id,"reason":error.message}),
            )?);
            pending_edit = None;
        }
    }
    if cancel.is_none() && pending_edit.is_none() && !stop {
        if rejected_edit.is_some() {
            db!(tx.execute("UPDATE tasks SET pending='[]' WHERE id=?1", [task]));
        }
        return Ok(rejected_edit);
    }
    let cancel_id = cancel
        .and_then(|item| item.get("id"))
        .and_then(Value::as_str);
    if published {
        if let Some(cancel_id) = cancel_id {
            if let Some(edit_id) = pending_edit.as_deref() {
                suppress_pending_edit_receipt_tx(tx, edit_id, TaskStatus::Done)?;
            }
            db!(tx.execute(
                "UPDATE tasks SET pending='[]',pending_edit_id=NULL,updated_at=?2 WHERE id=?1",
                params![task, now],
            ));
            return insert_task_event(
                tx,
                now,
                "task.integration_cancel_suppressed",
                task,
                json!({"task_id":task,"cancel_id":cancel_id,"edit_id":pending_edit}),
            )
            .map(Some);
        }
        let Some(edit_id) = pending_edit else {
            db!(tx.execute("UPDATE tasks SET pending='[]' WHERE id=?1", [task]));
            return insert_task_event(
                tx,
                now,
                "task.integration_stop_after_merge",
                task,
                json!({"task_id":task}),
            )
            .map(Some);
        };
        let (request, mut receipt) = deferred_task_edit_on(tx, &edit_id)?;
        let parent = task_summary(tx, task)?;
        let child_id = ulid::Ulid::generate().to_string();
        insert_task_plan_child_tx(
            tx,
            &parent,
            &child_id,
            &request.definition,
            &edit_id,
            0,
            now,
        )?;
        if stop {
            let stage = if request.definition.mode == TaskMode::Aggregate {
                "held"
            } else {
                "ready"
            };
            apply_deferred_owner_stop_tx(tx, &child_id, stage, now)?;
        }
        receipt.rev = parent.rev;
        receipt.status = TaskStatus::Done;
        receipt.held_reason = None;
        receipt.edit_disposition = Some(eliot_core::api::TaskEditDisposition::FollowUpTaskId(
            child_id.clone(),
        ));
        finish_task_edit_receipt_tx(tx, &receipt.id, &receipt.task_id, &receipt, false)?;
        db!(tx.execute(
            "UPDATE tasks SET pending='[]',pending_edit_id=NULL,updated_at=?2 WHERE id=?1",
            params![task, now],
        ));
        return insert_task_event(
            tx,
            now,
            "task.integration_follow_up_created",
            task,
            json!({"task_id":task,"edit_id":edit_id,"follow_up_task_id":child_id}),
        )
        .map(Some);
    }

    if let Some(cancel_id) = cancel_id {
        if let Some(edit_id) = pending_edit.as_deref() {
            suppress_pending_edit_receipt_tx(tx, edit_id, TaskStatus::Cancelled)?;
        }
        db!(tx.execute(
            "UPDATE tasks SET status='cancelled',held_reason=NULL,held_reason_before=NULL,prev_status=NULL,queue_ticket=0,pending='[]',pending_edit_id=NULL,updated_at=?2 WHERE id=?1",
            params![task, now],
        ));
        sync_task_wait_tx(tx, task, None, now)?;
        return insert_task_event(
            tx,
            now,
            "task.integration_cancel_applied",
            task,
            json!({"task_id":task,"cancel_id":cancel_id,"edit_id":pending_edit}),
        )
        .map(Some);
    }
    let Some(edit_id) = pending_edit else {
        apply_deferred_owner_stop_tx(tx, task, "queued", now)?;
        return insert_task_event(
            tx,
            now,
            "task.integration_stop_applied",
            task,
            json!({"task_id":task}),
        )
        .map(Some);
    };
    let (request, mut receipt) = deferred_task_edit_on(tx, &edit_id)?;
    request.definition.validate()?;
    let parent = task_summary(tx, task)?;
    let rev = parent
        .rev
        .checked_add(1)
        .ok_or_else(|| Error::new(ErrorCode::Unavailable, "Task revision limit reached"))?;
    db!(tx.execute(
        "UPDATE tasks SET rev=?2,status='ready',held_reason=NULL,prev_status=NULL,request=?3,scope=?4,kind=?5,review=?6,depends=?7,result=NULL,gate_wait=NULL,queue_ticket=0,current_attempt_id=NULL,pending='[]',pending_edit_id=NULL,updated_at=?8 WHERE id=?1 AND rev=?9",
        params![task, rev, request.definition.source_request, encode_json(&request.definition.scope)?, enum_text(request.definition.kind)?, request.definition.review.unwrap_or(parent.review), encode_json(&request.definition.depends)?, now, parent.rev],
    ));
    insert_revision(tx, task, rev, Some(parent.rev), &request.definition)?;
    if stop {
        apply_deferred_owner_stop_tx(tx, task, "ready", now)?;
    } else {
        sync_task_wait_tx(tx, task, None, now)?;
    }
    receipt.rev = rev;
    receipt.status = if stop {
        TaskStatus::Held
    } else {
        TaskStatus::Ready
    };
    receipt.held_reason = stop.then(|| "blocked:owner_stop".to_owned());
    receipt.edit_disposition = Some(eliot_core::api::TaskEditDisposition::AppliedRevision);
    finish_task_edit_receipt_tx(tx, &receipt.id, &receipt.task_id, &receipt, false)?;
    insert_task_event(
        tx,
        now,
        "task.integration_edit_applied",
        task,
        json!({"task_id":task,"edit_id":edit_id,"rev":rev}),
    )
    .map(Some)
}

fn apply_deferred_owner_stop_tx(
    tx: &Transaction<'_>,
    task: &str,
    previous: &str,
    now: i64,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET status='held',held_reason='blocked:owner_stop',prev_status=?2,
                 held_reason_before=CASE WHEN ?2='held' THEN held_reason ELSE NULL END,
                 queue_ticket=0,pending='[]',updated_at=?3 WHERE id=?1",
        params![task, previous, now],
    ));
    sync_task_wait_tx(tx, task, Some("blocked:owner_stop"), now)
}

fn deferred_task_edit_on(
    tx: &Transaction<'_>,
    edit_id: &str,
) -> Result<(TaskEditRequest, TaskMutationResponse)> {
    #[derive(serde::Deserialize)]
    struct RetainedEdit {
        request: TaskEditRequest,
        response: TaskMutationResponse,
    }
    let raw: String = db!(tx.query_row(
        "SELECT receipt FROM task_admissions WHERE id=?1 AND method='task.edit'",
        [edit_id],
        |row| row.get(0),
    ));
    let RetainedEdit { request, response } = decode(&raw)?;
    Ok((request, response))
}

fn suppress_pending_edit_receipt_tx(
    tx: &Transaction<'_>,
    edit_id: &str,
    status: TaskStatus,
) -> Result<()> {
    let mut response = task_edit_receipt_on(tx, edit_id)?
        .and_then(|r| r.response)
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Missing pending edit receipt"))?;
    response.edit_disposition = Some(core::api::TaskEditDisposition::SuppressedByCancel);
    response.status = status;
    response.held_reason = None;
    finish_task_edit_receipt_tx(tx, edit_id, &response.task_id, &response, false)
}

/// Last settled structured code rejection, scoped to this Task row. The
/// full finding stays in the retained Verdict, not a second history ledger.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct SettledReviewFinding {
    pub(crate) subject: core::api::TaskVerdictSubject,
    pub(crate) verdict_id: String,
    pub(crate) signature: Vec<u8>,
}

pub(crate) fn replace_settled_review_finding_tx(
    tx: &Transaction<'_>,
    task: &str,
    next: Option<&SettledReviewFinding>,
) -> Result<Option<SettledReviewFinding>> {
    let prior: Option<String> = db!(tx.query_row(
        "SELECT json_extract(counters,'$.settled_review_finding') FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0),
    ));
    let previous = prior.as_deref().map(decode).transpose()?;
    if let Some(next) = next {
        db!(tx.execute(
            "UPDATE tasks SET counters=json_set(counters,'$.settled_review_finding',json(?2)) WHERE id=?1",
            params![task, encode_json(next)?],
        ));
    } else if previous.is_some() {
        db!(tx.execute(
            "UPDATE tasks SET counters=json_remove(counters,'$.settled_review_finding') WHERE id=?1",
            [task],
        ));
    }
    Ok(previous)
}

pub(crate) fn record_review_decision_tx(
    tx: &Transaction<'_>,
    task: &str,
    approved: bool,
    owner_gate: bool,
    _now: i64,
) -> Result<()> {
    let retain_ticket = approved && !owner_gate;
    db!(tx.execute(
        "UPDATE tasks SET
           counters=json_set(
               CASE WHEN ?2 THEN json_remove(counters,'$.settled_review_finding') ELSE counters END,
               '$.review_rejects',
               CASE WHEN ?2 THEN 0 ELSE COALESCE(json_extract(counters,'$.review_rejects'),0)+1 END),
           queue_ticket=CASE WHEN ?3 THEN queue_ticket ELSE 0 END
         WHERE id=?1 AND status='review'",
        params![task, approved, retain_ticket],
    ));
    Ok(())
}

pub(crate) fn write_task_plan_pending_tx(
    tx: &Transaction<'_>,
    request: &TaskPlanRequest,
    analyst_split: bool,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET plan_pending_id=?2,plan_ready=0
         WHERE id=?1 AND rev=?3 AND gen=?4 AND current_attempt_id=?5 AND status='held'
           AND plan_pending_id IS NULL
           AND ((mode='aggregate' AND held_reason='children' AND NOT ?6)
                OR (mode='direct' AND held_reason='analysis' AND json_array_length(children)=0 AND ?6))",
        params![request.task_id, request.id, request.rev, request.r#gen, request.attempt_id, analyst_split],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::Conflict,
            "A Task plan is already pending",
        ));
    }
    Ok(())
}

pub(crate) fn set_task_detector_counters_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
    counters: eliot_core::TaskDetectorCounters,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET counters=json_set(counters,'$.no_progress_turns',?5,'$.no_progress',?6,'$.stop_blocks',?7,'$.cant',?8)
         WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?4",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            scope.attempt_id,
            counters.no_progress_turns,
            counters.no_progress,
            counters.stop_blocks,
            counters.cant
        ],
    ));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::StaleRevision,
            "Task detector scope changed",
        ));
    }
    Ok(())
}

pub(crate) fn record_report_gate_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
    digest: &str,
) -> Result<()> {
    let gate = json!({
        "id": ulid::Ulid::generate().to_string(),
        "kind": "accept_review",
        "to": "done",
        "rev": scope.rev,
        "gen": scope.r#gen,
        "subject": {"kind":"report","task_id":scope.task,"rev":scope.rev,"gen":scope.r#gen,"payload_digest":digest},
    });
    db!(tx.execute(
        "UPDATE tasks SET gate_wait=json_set(?4,'$.policy_rev',policy_rev,
            '$.workflow_rev',COALESCE(workflow_rev,creation_workflow_rev)),prev_status='running'
         WHERE id=?1 AND rev=?2 AND gen=?3",
        params![scope.task, scope.rev, scope.r#gen, encode_json(&gate)?],
    ));
    Ok(())
}

pub(crate) fn record_aggregate_review_rejection_tx(
    tx: &Transaction<'_>,
    scope: &core::CommandScope,
) -> Result<i64> {
    tx.query_row(
        "UPDATE tasks SET counters=json_set(counters,'$.review_rejects',
            COALESCE(json_extract(counters,'$.review_rejects'),0)+1),plan_ready=0
         WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?4
           AND mode='aggregate' AND status='review' AND plan_ready
         RETURNING CAST(json_extract(counters,'$.review_rejects') AS INTEGER)",
        params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
        |row| row.get(0),
    )
    .optional()
    .map_err(sql_error!())?
    .ok_or_else(|| {
        Error::new(
            ErrorCode::StaleSubject,
            "Aggregate review is no longer current",
        )
    })
}

pub(crate) fn record_review_gate_tx(
    tx: &Transaction<'_>,
    scope: &eliot_core::CommandScope,
    request: &eliot_core::api::TaskVerdictRequest,
    code_candidate: bool,
) -> Result<()> {
    let gate = json!({
        "id":request.id,
        "kind":"accept_review",
        "to":if code_candidate { "queued" } else { "done" },
        "rev":scope.rev,
        "gen":scope.r#gen,
        "subject":request.subject,
        "author_attempt_id":scope.attempt_id,
    });
    db!(tx.execute(
        "UPDATE tasks SET gate_wait=json_set(?4,'$.policy_rev',policy_rev,
            '$.workflow_rev',COALESCE(workflow_rev,creation_workflow_rev)),prev_status='review'
         WHERE id=?1 AND rev=?2 AND gen=?3 AND current_attempt_id=?5 AND status='review'",
        params![
            scope.task,
            scope.rev,
            scope.r#gen,
            encode_json(&gate)?,
            scope.attempt_id
        ],
    ));
    Ok(())
}

pub(crate) fn clear_review_task_gate_tx(
    tx: &Transaction<'_>,
    decision: &TaskGateDecisionRequest,
) -> Result<()> {
    db!(tx.execute(
        "UPDATE tasks SET gate_wait=NULL,prev_status=NULL WHERE id=?1
           AND json_extract(gate_wait,'$.kind')='accept_review' AND json_extract(gate_wait,'$.id')=?2",
        params![decision.task_id, decision.gate_id],
    ));
    Ok(())
}

pub(crate) fn clear_task_plan_readiness_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    db!(tx.execute("UPDATE tasks SET plan_ready=0 WHERE id=?1", [task]));
    Ok(())
}

pub(crate) fn record_task_manager_failure_tx(
    tx: &Transaction<'_>,
    task: &str,
    attempt: &str,
) -> Result<Option<i64>> {
    tx.query_row(
        "UPDATE tasks SET counters=json_set(counters,'$.aux_restarts',COALESCE(json_extract(counters,'$.aux_restarts'),0)+1)
         WHERE id=?1 AND current_attempt_id=?2 AND plan_pending_id IS NULL
           AND EXISTS(SELECT 1 FROM task_attempts a WHERE a.attempt_id=?2
                      AND a.status<>'stopped' AND (a.status<>'lost' OR a.native_work<>'confirmed_absent'))
         RETURNING json_extract(counters,'$.aux_restarts')",
        params![task, attempt], |row| row.get(0),
    ).optional().map_err(sql_error!())
}

pub(crate) fn pin_task_workflow_tx(
    tx: &Transaction<'_>,
    task_id: &str,
    workflow_rev: i64,
) -> Result<()> {
    let changed = db!(tx.execute(
        "UPDATE tasks SET workflow_rev=?2 WHERE id=?1 AND workflow_rev IS NOT ?2",
        params![task_id, workflow_rev],
    ));
    if changed > 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task workflow pin is ambiguous",
        ));
    }
    Ok(())
}
