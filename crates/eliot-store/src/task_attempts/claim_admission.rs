//! Task manager and claim admission using retained Attempt authority.

use super::*;

pub(super) fn manager_candidate_on(
    conn: &Connection,
    task_id: &str,
    explicit: bool,
) -> Result<Option<TaskClaimCandidate>> {
    conn.query_row(
        &format!(
            "SELECT t.id,t.project_id,t.rev FROM tasks t WHERE t.id=?1 AND {TASK_MANAGER_ELIGIBLE}
            AND (?2 OR (t.plan_ready=0 AND {TASK_MANAGER_AUTO_DUE}))"
        ),
        params![task_id, explicit],
        |row| {
            Ok(TaskClaimCandidate {
                task_id: row.get(0)?,
                project_id: row.get(1)?,
                rev: row.get(2)?,
            })
        },
    )
    .optional()
    .map_err(sql_error!())
}

#[derive(Deserialize, Serialize)]
pub(super) struct TaskManagerAdmission {
    pub(super) response: TaskManagerStartResponse,
    pub(super) authority: TaskManagerAuthority,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum TaskManagerAuthority {
    Owner,
    Workflow {
        revision: i64,
    },
    ProjectLease {
        project: String,
        manager: core::api::ProjectManagerIdentity,
        epoch: i64,
        revision: i64,
    },
    /// Delegated by a remote manager Grant; an Owner claim Gate still holds.
    RemoteGrant {
        identity_sha256: String,
        revision: u64,
    },
}

impl TaskManagerAuthority {
    pub(super) fn remote(fence: &crate::tasks::RemoteFence) -> Self {
        Self::RemoteGrant {
            identity_sha256: fence.identity_sha256(),
            revision: fence.grant_revision(),
        }
    }
}

pub(super) fn manager_claim_needs_owner(
    workflow: &WorkflowDefinition,
    authority: &TaskManagerAuthority,
) -> bool {
    workflow.gate.claim == "owner" && !matches!(authority, TaskManagerAuthority::Owner)
}

pub(super) fn manager_workflow_on(conn: &Connection) -> Result<(i64, WorkflowDefinition)> {
    tasks::accepted_task_workflow(conn)
}

pub(super) fn task_manager_authority_on(
    conn: &Connection,
    principal: &str,
    project: &str,
    workflow_rev: i64,
) -> Result<TaskManagerAuthority> {
    match principal {
        "owner" => Ok(TaskManagerAuthority::Owner),
        TASK_MANAGER_CONTROLLER => Ok(TaskManagerAuthority::Workflow {
            revision: workflow_rev,
        }),
        _ => {
            let assignment = crate::project_assignment::read_assignment(conn, project)?;
            let Some(manager) = assignment
                .manager
                .filter(|_| assignment.state == core::api::ProjectAssignmentState::Active)
            else {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Current Project manager authority is required",
                ));
            };
            if !matches!(&manager, core::api::ProjectManagerIdentity::Local { agent, generation }
                if principal == format!("agent:{agent}:{generation}"))
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Current Project manager authority is required",
                ));
            }
            Ok(TaskManagerAuthority::ProjectLease {
                project: project.to_owned(),
                manager,
                epoch: assignment.epoch,
                revision: assignment.revision,
            })
        }
    }
}

pub(super) fn require_task_manager_authority(
    conn: &Connection,
    task_id: &str,
    attempt_id: &str,
) -> Result<()> {
    let raw: String = db!(conn.query_row(
        "SELECT receipt FROM task_admissions WHERE id=?1 AND task_id=?2 AND method='task.manager.start'",
        params![attempt_id,task_id], |row| row.get(0),
    ));
    let record: TaskManagerAdmission = serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored manager authority is invalid",
        )
    })?;
    let live = match record.authority {
        TaskManagerAuthority::Owner => true,
        TaskManagerAuthority::Workflow { revision } => {
            let (current, definition) = manager_workflow_on(conn)?;
            current == revision
                && definition.plan.manager == "auto"
                && definition.gate.claim == "auto"
        }
        TaskManagerAuthority::ProjectLease {
            project,
            manager,
            epoch,
            revision,
        } => {
            let current = crate::project_assignment::read_assignment(conn, &project)?;
            current.state == core::api::ProjectAssignmentState::Active
                && current.epoch == epoch
                && current.revision == revision
                && current.manager.as_ref() == Some(&manager)
                && manager_workflow_on(conn)?.1.gate.claim == "auto"
        }
        TaskManagerAuthority::RemoteGrant { .. } => {
            manager_workflow_on(conn)?.1.gate.claim == "auto"
        }
    };
    if !live {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Task manager assignment authority was revoked",
        ));
    }
    Ok(())
}

pub(super) fn finish_waiting_claim(
    tx: &Transaction<'_>,
    input: &TaskClaimInput,
    events: Vec<Event>,
) -> Result<Change<TaskClaimOutcome>> {
    let task = crate::tasks::task_summary(tx, &input.task_id)?;
    Ok(Change {
        value: TaskClaimOutcome {
            task: TaskMutationResponse {
                id: input.op_id.clone(),
                task_id: task.task_id,
                rev: task.rev,
                status: task.status,
                held_reason: task.held_reason,
                plan_ready: task.plan_ready,
                edit_disposition: None,
            },
            attempt: None,
            claim_blocker: None,
            claim_blockers: Vec::new(),
            blocker_transition: None,
            new_blocker_notice: None,
            facts: Vec::new(),
            gate_authority: None,
        },
        events,
    })
}

pub(super) fn manager_blocker(reason: ClaimBlockerReason, id: &str, detail: &str) -> ClaimBlocker {
    ClaimBlocker {
        reason,
        blocking_ids: vec![id.to_owned()],
        retry_at_ms: None,
        detail: Some(detail.to_owned()),
    }
}

pub(super) fn role_route_admission_blocker_on(
    conn: &Connection,
    project_id: &str,
    binding: &AcceptedRouteBinding,
    qualification: &RouteQualificationBinding,
    scope: Option<&CommandScope>,
) -> Result<Option<ClaimBlocker>> {
    let routes = definitions::routes(conn)?;
    let route = routes.definition.as_ref().and_then(|definition| {
        definition
            .route
            .iter()
            .find(|route| route.id == binding.route_id)
    });
    let project = crate::projects::project_registration_tx(conn, project_id)?;
    let eligible = route.filter(|route| {
        binding.routes_rev == routes.routes_rev
            && route.harness == binding.harness
            && route.model == binding.model
            && route.account == binding.account_id
            && qualification.target.matches_route(route)
            && qualification.target.process_profile_id == binding.process_profile_id
            && qualification.target.process_profile_rev.as_deref()
                == Some(binding.process_profile_rev.as_str())
            && qualification.version.as_deref() == Some(binding.verified_version.as_str())
            && project.as_ref().is_some_and(|project| {
                project.profiles.is_empty()
                    || project
                        .profiles
                        .iter()
                        .any(|profile| profile == route.qualification_profile())
            })
    });
    if eligible.is_none() {
        return Ok(Some(manager_blocker(
            ClaimBlockerReason::RouteQualification,
            &binding.route_id,
            "The selected role route changed before admission",
        )));
    }
    if definitions::check_task_route_qualification(conn, qualification)?
        != RouteQualificationStatus::Qualified
    {
        return Ok(Some(manager_blocker(
            ClaimBlockerReason::RouteQualification,
            &binding.route_id,
            "The selected role route is not qualified",
        )));
    }
    task_account_blocker_on(conn, binding, scope)
}

pub(super) fn admit_auxiliary_attempt_tx(
    tx: &Transaction<'_>,
    state: &TaskExecutionState,
    attempt: TaskAttempt,
    start_op_id: &str,
    qualification: &RouteQualificationBinding,
    now: i64,
) -> Result<Vec<Event>> {
    let transition = reduce_task_execution(
        state,
        &TaskExecutionEvent::AssignRole {
            attempt,
            start_op_id: start_op_id.to_owned(),
        },
    )?;
    persist_task_execution_transition_tx(tx, &transition, Some(qualification), now)
}

pub(super) fn sync_manager_admission_wait(
    tx: &Transaction<'_>,
    task: &str,
    needs_owner: bool,
    blocker: Option<&ClaimBlocker>,
    now: i64,
) -> Result<()> {
    let wait = if needs_owner {
        Some(crate::tasks::task_owner_wait_on(
            tx,
            task,
            "gate:manager_claim",
        )?)
    } else {
        blocker.map(|blocker| core::api::OwnerWait {
            reason: blocker
                .detail
                .clone()
                .unwrap_or_else(|| "Manager admission is waiting".into()),
            next_step: blocker_next_step(blocker),
            next_at_ms: blocker.retry_at_ms,
            owner_action: blocker_owner_action(blocker.reason),
        })
    };
    crate::coordination::sync_owner_wait_tx(tx, &format!("task-manager:{task}"), wait.as_ref(), now)
}

#[derive(Deserialize, Serialize)]
pub(super) struct TaskPlanAdmission {
    pub request: TaskPlanRequest,
    pub receipt: TaskPlanResponse,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) analysis: Option<AnalysisSplitPlan>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct AnalysisSplitPlan {
    pub(super) verdict_id: String,
    pub(super) subject: core::AnalysisSubject,
    pub(super) source_attempt_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) approval: Option<AnalysisSplitApproval>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum AnalysisSplitApproval {
    Auto,
    Owner(String),
}

pub(super) fn decode_task_plan_reply(raw: &str, id: &str) -> Result<TaskPlanResponse> {
    let reply: TaskPlanResponse = serde_json::from_str(raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task plan reply is invalid",
        )
    })?;
    if reply.plan_pending_id != id {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task plan reply refers to another proposal",
        ));
    }
    Ok(reply)
}

pub(super) fn accepted_task_plan_reply(id: &str) -> TaskPlanResponse {
    TaskPlanResponse {
        status: TaskPlanStatus::AcceptedPending,
        plan_pending_id: id.to_owned(),
        rev: None,
        child_ids: Vec::new(),
        reason: None,
    }
}

pub(super) fn admit_task_plan_tx(
    tx: &Transaction<'_>,
    request: &TaskPlanRequest,
    principal: &str,
    analysis: Option<AnalysisSplitPlan>,
    now: i64,
) -> Result<TaskPlanResponse> {
    if crate::command_binding(tx, &request.id)?.is_some() || crate::write_exists(tx, &request.id)? {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Task plan id is already bound",
        ));
    }
    crate::ensure_no_digest_id(tx, &request.id, "Task plan id is already bound to a digest")?;
    validate_id_age(&request.id, now)?;
    validate_task_plan_children(tx, request)?;
    crate::tasks::write_task_plan_pending_tx(tx, request, analysis.is_some())?;
    let receipt = accepted_task_plan_reply(&request.id);
    let payload = serde_json::to_value(request)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task plan could not be encoded"))?;
    crate::tasks::insert_task_admission_tx(
        tx,
        &request.id,
        principal,
        "task.plan",
        &canonical::digest(&payload)?,
        &request.task_id,
        &TaskPlanAdmission {
            request: request.clone(),
            receipt: receipt.clone(),
            analysis,
        },
        now,
    )?;
    Ok(receipt)
}

pub(super) fn task_plan_replay_scope_on(
    conn: &Connection,
    credential_digest: &str,
    request: &TaskPlanRequest,
) -> Result<Option<CommandScope>> {
    validate_task_credential_digest(credential_digest)?;
    let payload = serde_json::to_value(request)
        .map_err(|_| Error::new(ErrorCode::Internal, "Task plan could not be encoded"))?;
    let digest = canonical::digest(&payload)?;
    let op: Option<String> = conn.query_row(
        "SELECT i.op_id FROM task_admissions p JOIN task_runtime_intents i ON i.task_id=p.task_id
         WHERE p.id=?1 AND p.method='task.plan' AND p.digest=?2
           AND p.principal='attempt:' || i.attempt_id AND i.credential_digest=?3
           AND i.task_id=?4 AND i.rev=?5 AND i.gen=?6 AND i.attempt_id=?7",
        params![request.id, digest, credential_digest, request.task_id, request.rev, request.r#gen, request.attempt_id],
        |row| row.get(0),
    ).optional().map_err(sql_error!())?;
    Ok(op.map(|op_id| CommandScope {
        op_id,
        task: request.task_id.clone(),
        rev: request.rev,
        r#gen: request.r#gen,
        attempt_id: request.attempt_id.clone(),
    }))
}

pub(super) fn validate_task_plan_children(
    conn: &Connection,
    request: &TaskPlanRequest,
) -> Result<()> {
    let (raw, depth): (String, i64) = db!(conn.query_row(
        "WITH RECURSIVE ancestors(id, depth) AS (
            SELECT ?1,0 UNION ALL
            SELECT t.parent,a.depth+1 FROM ancestors a JOIN tasks t ON t.id=a.id
            WHERE t.parent IS NOT NULL AND a.depth<3
         )
         SELECT p.definition,(SELECT MAX(depth) FROM ancestors) FROM export_pending p
         WHERE p.task_id=?1 AND p.rev=?2",
        params![request.task_id, request.rev],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    if depth >= 3 {
        return Err(Error::invalid_field(
            "full_next_child_set",
            "Task tree depth at most three",
        ));
    }
    let parent: TaskDefinition = serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task definition is invalid",
        )
    })?;
    for child in &request.full_next_child_set.0 {
        let (definition, criteria) = match child {
            TaskPlanChild::Retained {
                task_id,
                expected_rev,
                criteria,
                ..
            } => {
                let retained: Option<String> = conn
                    .query_row(
                        "SELECT p.definition FROM tasks t JOIN export_pending p
                       ON p.task_id=t.id AND p.rev=t.rev
                     WHERE t.id=?1 AND t.parent=?2 AND t.rev=?3 AND t.status<>'cancelled'",
                        params![task_id, request.task_id, expected_rev],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(sql_error!())?;
                let raw = retained.ok_or_else(|| Error::new(ErrorCode::StaleRevision,
                    "Retained child must belong to this goal at the stated revision and remain uncancelled"))?;
                let definition: TaskDefinition = serde_json::from_str(&raw).map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Stored child definition is invalid",
                    )
                })?;
                (definition, criteria)
            }
            TaskPlanChild::New {
                definition,
                criteria,
                ..
            } => (definition.clone(), criteria),
        };
        if definition.project_id != parent.project_id {
            return Err(Error::invalid_field(
                "definition.project_id",
                "parent Task Project",
            ));
        }
        for criterion in criteria {
            if !parent
                .criteria
                .iter()
                .any(|entry| entry.split_once(':').is_some_and(|(id, _)| id == criterion))
            {
                return Err(Error::invalid_field(
                    "criteria",
                    "criterion IDs from the parent Task",
                ));
            }
        }
        for child_scope in &definition.scope {
            let child_scope = core::api::normalize_claim_glob(child_scope)?;
            let mut covered = false;
            for parent_scope in &parent.scope {
                let parent_scope = core::api::normalize_claim_glob(parent_scope)?;
                covered |= parent_scope == child_scope
                    || parent_scope == "**"
                    || (!child_scope.contains(['*', '?'])
                        && core::api::claim_glob_matches_normalized(&parent_scope, &child_scope))
                    || parent_scope.strip_suffix("/**").is_some_and(|prefix| {
                        !prefix.contains(['*', '?'])
                            && child_scope
                                .strip_prefix(prefix)
                                .is_some_and(|rest| rest.starts_with('/'))
                    });
            }
            if !covered {
                return Err(Error::new(
                    ErrorCode::ScopeConflict,
                    "Child write scope exceeds its parent Task",
                ));
            }
        }
        for dep in &definition.depends {
            let available: bool = db!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND project_id=?2 AND status<>'cancelled')",
                params![dep,parent.project_id], |row| row.get(0),
            ));
            if dep == &request.task_id || !available {
                return Err(Error::invalid_field(
                    "definition.depends",
                    "existing uncancelled dependencies in the parent Project",
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn read_task_enum<T: serde::de::DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    column: usize,
) -> rusqlite::Result<T> {
    let value: String = row.get(column)?;
    let _ = column;
    read_task_enum_value(&value)
}

pub(super) fn read_task_enum_value<T: serde::de::DeserializeOwned>(
    value: &str,
) -> rusqlite::Result<T> {
    serde_json::from_value(Value::String(value.to_owned())).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}

/// Pressure clears when another Task leaves the lane or a merge raises the
/// threshold, and neither commit wakes waiting Ready Tasks.
pub(super) const QUEUE_PRESSURE_RECHECK_MS: i64 = 30_000;
const QUEUE_PRESSURE_NAMED_TASKS: i64 = 16;

pub(super) struct IntegrationQueuePressure {
    pub(super) count: i64,
    pub(super) candidates: Vec<String>,
    pub(super) merged_last_hour: i64,
}

/// Integration throughput is per repository, so only change candidates that
/// will enter this repository's publication queue count against its merges.
/// Leaving the lane never needs a claim, so this cannot block its own relief.
pub(super) fn integration_queue_pressure_on(
    tx: &Transaction<'_>,
    project_id: &str,
    now: i64,
) -> Result<Option<IntegrationQueuePressure>> {
    let Some(repository) = db!(tx
        .query_row(
            "SELECT repo_common_dir FROM project_registrations WHERE id=?1",
            [project_id],
            |row| row.get::<_, String>(0),
        )
        .optional())
    else {
        return Ok(None);
    };
    let mut statement = db!(tx.prepare_cached(
        "SELECT t.id,COUNT(*) OVER () FROM tasks t JOIN project_registrations p ON p.id=t.project_id
         WHERE p.repo_common_dir=?1 AND t.status IN ('checking','review','queued')
           AND json_extract(t.result,'$.kind')='change'
         ORDER BY t.queue_ticket=0,t.queue_ticket,t.id LIMIT ?2"
    ));
    let mut rows = db!(statement.query(params![repository, QUEUE_PRESSURE_NAMED_TASKS]));
    let Some(first) = db!(rows.next()) else {
        return Ok(None);
    };
    let count = db!(first.get::<_, i64>(1));
    if count < 2 {
        return Ok(None);
    }
    let mut candidates = vec![db!(first.get::<_, String>(0))];
    let merged_last_hour: i64 = db!(tx.query_row(
        "SELECT COUNT(*) FROM events e
         JOIN integration_steps s ON s.id=json_extract(e.data,'$.step_id')
         WHERE e.kind IN ('task.step_merged','step_merged') AND e.ts>=?2 AND s.common_dir=?1",
        params![repository, now.saturating_sub(3_600_000)],
        |row| row.get(0),
    ));
    if count < merged_last_hour {
        return Ok(None);
    }
    while let Some(row) = db!(rows.next()) {
        candidates.push(db!(row.get(0)));
    }
    Ok(Some(IntegrationQueuePressure {
        count,
        candidates,
        merged_last_hour,
    }))
}

pub(super) fn push_blocker(
    blockers: &mut Vec<ClaimBlocker>,
    reason: ClaimBlockerReason,
    mut blocking_ids: Vec<String>,
    detail: &str,
    retry_at_ms: Option<i64>,
) {
    blocking_ids.sort();
    blocking_ids.dedup();
    blockers.push(ClaimBlocker {
        reason,
        blocking_ids,
        retry_at_ms,
        detail: Some(detail.to_owned()),
    });
}

pub(super) fn latest_claim_blocker(
    conn: &Connection,
    state: &TaskExecutionState,
) -> Result<Option<TaskClaimBlockerTransition>> {
    let receipt: Option<String> = conn
        .query_row(
            "SELECT receipt FROM task_admissions WHERE task_id=?1 AND method='task.claim'
         ORDER BY created_at DESC,id DESC LIMIT 1",
            [&state.task_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(receipt) = receipt else {
        return Ok(None);
    };
    let outcome: TaskClaimOutcome = decode_legacy_task_claim_outcome(&receipt).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored Task claim receipt is invalid",
        )
    })?;
    if state.rev != outcome.task.rev
        || state.status != outcome.task.status
        || state.held_reason != outcome.task.held_reason
    {
        return Ok(None);
    }
    Ok(outcome.blocker_transition)
}

pub(super) fn decode_legacy_task_claim_outcome(
    raw: &str,
) -> std::result::Result<TaskClaimOutcome, serde_json::Error> {
    serde_json::from_str(raw).and_then(decode_legacy_task_claim_value)
}

pub(super) fn decode_legacy_task_claim_value(
    mut value: Value,
) -> std::result::Result<TaskClaimOutcome, serde_json::Error> {
    let Some(receipt) = value.as_object_mut() else {
        return serde_json::from_value(value);
    };
    // Pre-migration-193 receipts retain the old Attempt charge. Other values
    // still fail the strict TaskAttempt decode.
    if let Some(attempt) = receipt.get_mut("attempt").and_then(Value::as_object_mut)
        && matches!(
            attempt.get("budget_charge").and_then(Value::as_str),
            Some("reserved" | "spent" | "released")
        )
    {
        attempt.remove("budget_charge");
    }
    if receipt
        .get("claim_blocker")
        .is_some_and(retired_budget::<ClaimBlocker>)
    {
        receipt.insert("claim_blocker".to_owned(), Value::Null);
    }
    for key in ["blocker_transition", "new_blocker_notice"] {
        if receipt
            .get(key)
            .is_some_and(retired_budget::<TaskClaimBlockerTransition>)
        {
            receipt.insert(key.to_owned(), Value::Null);
        }
    }
    if let Some(blockers) = receipt
        .get_mut("claim_blockers")
        .and_then(Value::as_array_mut)
    {
        blockers.retain(|blocker| !retired_budget::<ClaimBlocker>(blocker));
    }
    if let Some(facts) = receipt.get_mut("facts").and_then(Value::as_array_mut) {
        for fact in facts {
            if fact["kind"] == "claim_refused"
                && let Some(blockers) = fact.get_mut("blockers").and_then(Value::as_array_mut)
            {
                blockers.retain(|blocker| !retired_budget::<ClaimBlocker>(blocker));
            }
        }
    }
    serde_json::from_value(value)
}

pub(super) fn retired_budget<T: serde::de::DeserializeOwned>(value: &Value) -> bool {
    if value.get("reason").and_then(Value::as_str) != Some("budget") {
        return false;
    }
    // Validate the old blocker shape using a current reason, then drop only
    // the retired blocker. A malformed receipt still fails the typed read.
    let mut probe = value.clone();
    probe["reason"] = json!("definition");
    serde_json::from_value::<T>(probe).is_ok()
}

pub(super) fn same_blocker(
    previous: Option<&TaskClaimBlockerTransition>,
    next: &ClaimBlocker,
) -> bool {
    previous.is_some_and(|previous| {
        previous.reason == next.reason
            && previous.blocking_ids == next.blocking_ids
            && (next.reason != ClaimBlockerReason::RouteQualification
                || previous.detail == next.detail)
    })
}

pub(super) fn blocker_next_step(blocker: &ClaimBlocker) -> String {
    match blocker.retry_at_ms {
        Some(at) => format!("The scheduler will retry after the recorded wait at {at} ms."),
        None => match blocker.reason {
            ClaimBlockerReason::RouteQualification => "The scheduler will recheck route qualification on its next pass.".into(),
            ClaimBlockerReason::Dependencies => "The scheduler will retry when the listed dependencies finish.".into(),
            ClaimBlockerReason::PriorCustody => "The scheduler will retry after prior Attempt custody is proven closed.".into(),
            ClaimBlockerReason::Definition => "The scheduler will retry after the Task definition or Project registration is corrected.".into(),
            ClaimBlockerReason::Scope => "The scheduler will retry when the overlapping work releases its scope.".into(),
            ClaimBlockerReason::Capacity => "The scheduler will retry when capacity is available.".into(),
            ClaimBlockerReason::Hold => "The scheduler will retry when the provider hold clears.".into(),
            ClaimBlockerReason::QueuePressure => "The scheduler will retry after queue pressure drops.".into(),
        },
    }
}

pub(super) fn blocker_owner_action(reason: ClaimBlockerReason) -> Option<String> {
    match reason {
        ClaimBlockerReason::Definition => {
            Some("Review the Task definition and registered Project binding.".into())
        }
        ClaimBlockerReason::RouteQualification => {
            Some("Qualify or repair the selected executor route.".into())
        }
        _ => None,
    }
}

impl Store {
    /// Return current child outcomes and any rejection of this Task revision
    /// as input to the next manager Attempt.
    pub fn task_manager_plan_context(&self, scope: &CommandScope) -> Result<Value> {
        self.ensure_committed_reads()?;
        let (definition, children, rejected_review, rejected_acceptance): (
            String,
            String,
            Option<String>,
            Option<String>,
        ) = db!(self.connection.query_row(
            "SELECT d.definition, (SELECT json_group_array(json_object(
                     'task_id', c.id, 'rev', c.rev, 'status', c.status,
                     'planned_rev', json_extract(member.value,'$.rev'),
                     'criteria', json_extract(member.value,'$.criteria'),
                     'terminal_event', json((
                         SELECT json_object('seq', e.seq, 'kind', e.kind)
                         FROM events e
                         LEFT JOIN integration_steps step
                             ON e.kind='task.step_merged'
                             AND step.id=json_extract(e.data,'$.step_id') AND step.task_id=c.id
                         WHERE e.source='daemon'
                           AND e.kind IN ('task.done','task.step_merged','task.cancelled',
                                          'task.integration_cancel_applied')
                           AND COALESCE(json_extract(e.data,'$.task_id'),
                                        json_extract(e.data,'$.scope.task'))=c.id
                           AND ((c.status='cancelled'
                                 AND e.kind IN ('task.cancelled','task.integration_cancel_applied'))
                                OR (c.status='done' AND c.rev=json_extract(member.value,'$.rev')
                                    AND ((e.kind='task.done'
                                          AND COALESCE(json_extract(e.data,'$.scope.rev'),
                                                       json_extract(e.data,'$.subject.rev'))=c.rev)
                                         OR (e.kind='task.step_merged'
                                             AND step.rev=c.rev AND step.gen=c.gen))))
                         ORDER BY e.seq DESC LIMIT 1
                     ))))
                 FROM json_each(t.children) member
                 JOIN tasks c ON c.id=json_extract(member.value,'$.task_id') AND c.parent=t.id),
               (SELECT json_extract(e.data,'$.verdict.request') FROM events e
                 WHERE e.kind='task.verdict_recorded'
                   AND json_extract(e.data,'$.scope.task')=t.id
                   AND json_extract(e.data,'$.scope.rev')=t.rev
                   AND json_extract(e.data,'$.verdict.request.kind')='review'
                   AND json_extract(e.data,'$.verdict.request.verdict')='reject'
                 ORDER BY e.seq DESC LIMIT 1),
               (SELECT json_object('gate_id',v.id,'reason',json_extract(e.data,'$.reason'))
                 FROM events e JOIN task_admissions v ON v.id=json_extract(e.data,'$.gate_id')
                 WHERE e.kind='task.gate_rejected' AND v.method='task.verdict' AND v.task_id=t.id
                   AND json_extract(e.data,'$.task_id')=t.id
                   AND json_extract(e.data,'$.held_reason')='children'
                   AND json_extract(v.receipt,'$.verdict.request.subject.rev')=t.rev
                   AND json_extract(v.receipt,'$.verdict.request.subject.gen')=t.gen
                 ORDER BY e.seq DESC LIMIT 1)
             FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
             JOIN export_pending d ON d.task_id=t.id AND d.rev=t.rev
             WHERE t.id=?1 AND t.rev=?2 AND t.gen=?3 AND t.held_reason='children'
               AND a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev
               AND a.attempt_id=?4 AND a.role='manager' AND a.status='starting'",
            params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        ));
        let decode = |raw: &str| {
            serde_json::from_str::<Value>(raw).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored manager plan evidence is invalid",
                )
            })
        };
        Ok(json!({
            "definition": decode(&definition)?,
            "children": decode(&children)?,
            "rejected_review": rejected_review.as_deref().map(decode).transpose()?,
            "rejected_acceptance": rejected_acceptance.as_deref().map(decode).transpose()?,
        }))
    }

    /// Freeze the report and reserve an eligible reviewer through role admission.
    pub fn admit_task_aggregate_reviewer(
        &mut self,
        candidate: &crate::tasks::TaskAggregateReview,
        choices: &[TaskAnalysisRoute],
        attempt_id: &str,
        start_op_id: &str,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let Some((current, result)) =
                crate::tasks::task_aggregate_review_on(tx, &candidate.task_id)?
            else {
                return Ok(Vec::new());
            };
            if current.rev != candidate.rev
                || current.r#gen != candidate.r#gen
                || current.author_attempt_id != candidate.author_attempt_id
                || current.author_route != candidate.author_route
            {
                return Ok(Vec::new());
            }
            let mut state = load_task_execution_state_on(tx, &current.task_id)?;
            let (workflow_rev, workflow) = crate::tasks::accepted_task_workflow(tx)?;
            let mut events = Vec::new();
            if state.status == TaskStatus::Held {
                let review = reduce_task_execution(&state, &TaskExecutionEvent::AggregateChildrenDone)?;
                crate::tasks::store_task_aggregate_report_tx(tx, &current, &result)?;
                crate::tasks::pin_task_workflow_tx(tx, &current.task_id, workflow_rev)?;
                events.extend(persist_task_execution_transition_tx(tx, &review, None, now)?);
                events.push(insert_task_event(
                    tx, now, "task.aggregate_report_ready", json!({"task_id":current.task_id,"rev":current.rev,"gen":current.r#gen}),
                )?);
                state = review.state;
            }
            let scope = CommandScope {
                op_id: start_op_id.to_owned(),
                task: current.task_id.clone(),
                rev: current.rev,
                r#gen: current.r#gen,
                attempt_id: attempt_id.to_owned(),
            };
            scope.validate()?;
            if scope.attempt_id == current.author_attempt_id {
                return Err(Error::new(ErrorCode::NotAllowed, "The plan author cannot review its report"));
            }
            let routes = definitions::routes(tx)?;
            let mut selected = None;
            for choice in choices {
                if workflow.review.independence == "require"
                    && choice.independence == core::RouteIndependence::SameModel
                {
                    continue;
                }
                let Some(route) = routes.definition.as_ref().and_then(|definition| {
                    definition.route.iter().find(|route| route.id == choice.binding.route_id)
                }) else {
                    continue;
                };
                let independence = core::RouteIndependence::compare(
                    &current.author_route.model, current.author_family.as_deref(),
                    &route.model, &route.family,
                );
                if choice.independence == independence
                    && role_route_admission_blocker_on(
                        tx, &current.project_id, &choice.binding, &choice.qualification,
                        Some(&scope),
                    )?.is_none()
                {
                    selected = Some(choice);
                    break;
                }
            }
            let Some(choice) = selected else {
                crate::coordination::sync_owner_wait_tx(
                    tx,
                    &format!("task:{}", current.task_id),
                    Some(&core::api::OwnerWait {
                        reason: "The aggregate report is waiting for an eligible reviewer.".into(),
                        next_step: "Retry admission when route qualification or capacity changes.".into(),
                        next_at_ms: None,
                        owner_action: None,
                    }),
                    now,
                )?;
                return Ok(events);
            };
            let ordinal: i64 = db!(tx.query_row(
                "SELECT COALESCE(MAX(n),0)+1 FROM task_attempts WHERE task_id=?1 AND role='reviewer'",
                [&scope.task],
                |row| row.get(0),
            ));
            let attempt = TaskAttempt {
                id: scope.attempt_id.clone(),
                task: scope.task.clone(),
                role: AttemptRole::Reviewer,
                n: ordinal,
                r#gen: scope.r#gen,
                authorized_rev: scope.rev,

                route_binding: choice.binding.clone(),
                deadline_ms: now.saturating_add(
                    i64::try_from(workflow.limits.review_ttl_min)
                        .unwrap_or(i64::MAX).saturating_mul(60_000),
                ),
                status: AttemptStatus::Starting,
                native_work: NativeWorkEvidence::NotObserved,
                independence: Some(choice.independence),
            };
            events.extend(admit_auxiliary_attempt_tx(
                tx, &state, attempt, start_op_id, &choice.qualification, now,
            )?);
            let core::api::TaskResult::Report { payload_digest, .. } = &result else {
                return Err(Error::new(ErrorCode::SourceIntegrity, "Aggregate review requires a frozen report"));
            };
            let result_ref = core::api::TaskVerdictSubject::Report {
                task_id: scope.task.clone(), rev: scope.rev, r#gen: scope.r#gen,
                payload_digest: payload_digest.clone(),
            };
            let snapshot_id = crate::tasks::retain_task_aggregate_report_tx(tx, &result, now)?;
            analysis::record_review_assignment_tx(tx, &scope, &result_ref, now)?;
            if choice.independence == core::RouteIndependence::SameModel {
                crate::coordination::sync_owner_wait_tx(
                    tx,
                    &format!("task-review-route:{}", scope.task),
                    Some(&core::api::OwnerWait {
                        reason: "The same model is reviewing the report in a fresh session.".into(),
                        next_step: "Wait for the aggregate review verdict.".into(),
                        next_at_ms: None,
                        owner_action: None,
                    }),
                    now,
                )?;
            }
            events.push(insert_task_event(
                tx, now, "task.aggregate_review_admitted", json!({"task_id":scope.task,"scope":scope,"independence":choice.independence,"result_ref":result_ref,"snapshot_id":snapshot_id}),
            )?);
            Ok(events)
        })
    }

    pub fn apply_drained_task_plan(&mut self, task_id: &str, now: i64) -> Result<Vec<Event>> {
        use eliot_core::api::TaskPlanStatus;

        self.ensure_task_control_durable()?;
        if pending_task_plan_on(&self.connection, task_id)?.is_none() {
            return Ok(Vec::new());
        }
        self.task_write(|tx| {
            let Some((parent, mut admission)) = pending_task_plan_on(tx, task_id)? else {
                return Ok(Vec::new());
            };
            let request = &admission.request;
            let mut events = Vec::new();
            if parent.rev != request.rev
                || parent.r#gen != request.r#gen
                || matches!(parent.status, TaskStatus::Done | TaskStatus::Cancelled)
            {
                admission.receipt.status = TaskPlanStatus::Superseded;
                admission.receipt.reason = Some("The Task revision or lifecycle changed.".into());
            } else {
                if parent.status != TaskStatus::Held
                    || parent.held_reason.as_deref() != Some("children")
                {
                    return Ok(Vec::new());
                }
                let authority = if let Some(split) = &admission.analysis {
                    if !analysis::split_plan_drained_on(tx, request, split)? {
                        return Ok(Vec::new());
                    }
                    Ok(())
                } else {
                    if !task_plan_author_drained_on(tx, request, &request.id, "manager")? {
                        return Ok(Vec::new());
                    }
                    require_task_manager_authority(tx, task_id, &request.attempt_id)
                };
                match authority {
                    Err(error) if error.code == ErrorCode::NotAllowed => {
                        admission.receipt.status = TaskPlanStatus::Superseded;
                        admission.receipt.reason = Some(*error.message);
                    }
                    Err(error) => return Err(error),
                    Ok(()) => {
                        db!(tx.execute_batch("SAVEPOINT task_plan_apply"));
                        match crate::tasks::commit_task_plan_tx(
                            tx,
                            &parent,
                            request,
                            admission.analysis.is_some(),
                            now,
                            validate_task_plan_children,
                            |tx, child| cancel_quiescent_plan_child_tx(tx, child, &request.id, now),
                        ) {
                            Ok((revision, child_ids, applied_events)) => {
                                db!(tx.execute_batch("RELEASE task_plan_apply"));
                                admission.receipt.status = TaskPlanStatus::AppliedRevision;
                                admission.receipt.rev = Some(revision);
                                admission.receipt.child_ids = child_ids;
                                events = applied_events;
                            }
                            Err(error)
                                if matches!(
                                    error.code,
                                    ErrorCode::Conflict
                                        | ErrorCode::Invalid
                                        | ErrorCode::ScopeConflict
                                        | ErrorCode::StaleRevision
                                        | ErrorCode::TransitionNotAllowed
                                ) =>
                            {
                                db!(tx.execute_batch(
                                    "ROLLBACK TO task_plan_apply; RELEASE task_plan_apply"
                                ));
                                admission.receipt.status = TaskPlanStatus::Rejected;
                                admission.receipt.reason = Some(*error.message);
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
            }
            events.push(crate::tasks::settle_task_plan_admission_tx(
                tx,
                &parent,
                &request.id,
                &admission,
                &admission.receipt,
                now,
            )?);
            if admission.receipt.status == TaskPlanStatus::AppliedRevision {
                retain_applied_plan_child_trigger_births_tx(
                    tx,
                    request,
                    &admission.receipt,
                    &mut events,
                    now,
                )?;
            }
            if let Some(split) = &admission.analysis {
                analysis::finish_split_plan_tx(tx, request, split, &admission.receipt, now)?;
            }
            Ok(events)
        })
    }
}

fn retain_applied_plan_child_trigger_births_tx(
    tx: &Transaction<'_>,
    request: &TaskPlanRequest,
    reply: &TaskPlanResponse,
    events: &mut [Event],
    now: i64,
) -> Result<()> {
    use crate::trigger_checkpoints::{
        PLAN_CHILD_TRIGGER_METHOD, PLAN_CHILD_TRIGGER_PRINCIPAL, PlanChildTriggerBirth,
        TaskTriggerBirth, plan_child_trigger_birth_id, task_trigger_birth,
    };
    if !request
        .full_next_child_set
        .0
        .iter()
        .any(|slot| matches!(slot, core::api::TaskPlanChild::New { .. }))
    {
        return Ok(());
    }
    let origin = match task_trigger_birth(tx, &request.task_id)? {
        TaskTriggerBirth::Untracked => return Ok(()),
        TaskTriggerBirth::Unknown => None,
        TaskTriggerBirth::Proven(origin) => Some(*origin),
    };
    request.validate_response(reply)?;
    for (slot, (entry, child)) in request
        .full_next_child_set
        .0
        .iter()
        .zip(&reply.child_ids)
        .enumerate()
    {
        if !matches!(entry, core::api::TaskPlanChild::New { .. }) {
            continue;
        }
        let event = events
            .iter_mut()
            .find(|event| {
                event.kind == "task.created"
                    && event.data["task_id"].as_str() == Some(child)
                    && event.data["parent_id"].as_str() == Some(request.task_id.as_str())
            })
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    String::from("Applied plan child birth event is missing"),
                )
            })?;
        let proof = PlanChildTriggerBirth {
            child: child.clone(),
            parent: request.task_id.clone(),
            plan: request.id.clone(),
            slot,
            origin: origin.clone(),
        };
        crate::tasks::insert_task_admission_tx(
            tx,
            &plan_child_trigger_birth_id(child),
            PLAN_CHILD_TRIGGER_PRINCIPAL,
            PLAN_CHILD_TRIGGER_METHOD,
            &canonical::digest_serializable(&proof)?,
            child,
            &proof,
            now,
        )?;
        if let Some(cause) = &origin {
            crate::annotate_new_event_cause_tx(tx, event, cause.clone())?;
        }
    }
    Ok(())
}

pub(super) fn pending_task_plan_on(
    conn: &Connection,
    task_id: &str,
) -> Result<Option<(core::api::TaskSummary, TaskPlanAdmission)>> {
    let pending: Option<(String, Option<String>, Option<Vec<u8>>)> = db!(conn
        .query_row(
            "SELECT t.plan_pending_id,a.receipt,a.digest FROM tasks t
             LEFT JOIN task_admissions a ON a.id=t.plan_pending_id AND a.task_id=t.id
               AND a.method='task.plan'
             WHERE t.id=?1 AND t.plan_pending_id IS NOT NULL",
            [task_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional());
    let Some((id, raw, digest)) = pending else {
        return Ok(None);
    };
    let raw = raw.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Pending Task plan has no admission",
        )
    })?;
    let admission: TaskPlanAdmission = serde_json::from_str(&raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Stored Task plan admission is invalid",
        )
    })?;
    let parent = crate::tasks::task_summary(conn, task_id)?;
    if admission.request.id != id
        || admission.request.task_id != task_id
        || digest.as_deref() != Some(canonical::digest_serializable(&admission.request)?.as_slice())
        || admission.receipt.plan_pending_id != id
        || admission.receipt.status != core::api::TaskPlanStatus::AcceptedPending
        || (admission.analysis.is_none() && parent.mode != TaskMode::Aggregate)
        || (admission.analysis.is_some() && parent.mode != TaskMode::Direct)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Pending Task plan fence changed",
        ));
    }
    Ok(Some((parent, admission)))
}

pub(super) fn task_plan_author_drained_on(
    conn: &Connection,
    request: &core::api::TaskPlanRequest,
    stop_id: &str,
    role: &str,
) -> Result<bool> {
    Ok(db!(conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM task_runtime_intents stop
            JOIN task_attempts a ON a.task_id=stop.task_id AND a.gen=stop.gen
               AND a.attempt_id=stop.attempt_id
            JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen
               AND c.attempt_id=a.attempt_id
            WHERE stop.op_id=?1 AND stop.task_id=?2 AND stop.rev=?3
              AND stop.gen=?4 AND stop.attempt_id=?5 AND stop.kind='stop'
              AND stop.state='confirmed_absent' AND a.role=?6
              AND a.authorized_rev=stop.rev AND a.status='stopped'
              AND a.native_work IN ('observed','confirmed_absent')
              AND (a.native_work='confirmed_absent' OR EXISTS (
                SELECT 1 FROM task_runtime_intents settled
                WHERE settled.task_id=stop.task_id AND settled.attempt_id=stop.attempt_id
                  AND settled.gen=stop.gen AND settled.kind IN ('start','resume')
                  AND settled.budget_terminal_seq IS NOT NULL
              ))
              AND c.stop_proof_json IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM task_runtime_intents turn
                WHERE turn.task_id=stop.task_id AND turn.attempt_id=stop.attempt_id
                  AND turn.gen=stop.gen AND turn.kind IN ('start','resume')
                  AND turn.state IN ('sending','unknown')
              )
        )",
        params![
            stop_id,
            request.task_id,
            request.rev,
            request.r#gen,
            request.attempt_id,
            role,
        ],
        |row| row.get(0),
    )))
}

pub(super) fn cancel_quiescent_plan_child_tx(
    tx: &Transaction<'_>,
    child: &str,
    plan_id: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let state = load_task_execution_state_on(tx, child)?;
    if state.status == TaskStatus::Cancelled {
        supersede_cancelled_task_dispatches_tx(tx, child, now)?;
        return Ok(Vec::new());
    }
    if state.status == TaskStatus::Done {
        return Ok(Vec::new());
    }
    let transition = reduce_task_execution(
        &state,
        &TaskExecutionEvent::Cancel {
            expected_rev: state.rev,
            stop_op_id: plan_id.to_owned(),
        },
    )?;
    persist_task_execution_transition_tx(tx, &transition, None, now)
}
