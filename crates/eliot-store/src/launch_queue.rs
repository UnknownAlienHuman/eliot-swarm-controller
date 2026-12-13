//! Durable interactive launch intent and wait readback.
use super::DIRECT_LAUNCH_METHOD as DIRECT;
use super::*;
use eliot_core::ErrorCode;

pub const LAUNCH_SOURCE_SNAPSHOT_ARG: &str = "_queued_source_snapshot";
use eliot_core::api::{
    LaunchIntentState, LaunchIntentView, LaunchQueueListRequest, LaunchQueueRequest,
    LaunchQueueView, LaunchWaitReason, ManagerBudgetRequest, ManagerBudgetView,
    ProjectManagerIdentity,
};

use std::collections::HashMap;

const METHOD: &str = "launch.enqueue";
const BUDGET_METHOD: &str = "project.budget.set";
pub struct PendingLaunch {
    pub direct: bool,
    pub view: LaunchIntentView,
    pub principal: String,
    pub route: Option<String>,
    pub owner_automation: bool,
    parent_generation: Option<i64>,
    assignment_epoch: Option<i64>,
    remote: Option<core::RemoteCallContext>,
    owner_process: Option<OwnerProcess>,
}

fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_str(value).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "invalid stored arbitration data",
        )
    })
}

fn retained<T: serde::de::DeserializeOwned>(
    conn: &Connection,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
) -> Result<Option<T>> {
    if let Some((owner, kind, old_digest, result)) = write_binding(conn, id)? {
        if owner != principal || kind != method || old_digest != digest {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "mutation id is bound to another write",
            ));
        }
        return Ok(Some(decode(&result)?));
    }
    if command_binding(conn, id)?.is_some() || digest_id_bound(conn, id)? {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "mutation id is bound to another write",
        ));
    }
    Ok(None)
}

fn insert_receipt(
    tx: &Transaction<'_>,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
    result: &impl serde::Serialize,
    now: i64,
) -> Result<()> {
    validate_id_age(id, now)?;
    let result_json = encode_json(result)?;
    insert_write_tx(tx, id, principal, method, digest, &result_json, now)
}

impl Store {
    pub fn has_pending_launches(&self) -> Result<bool> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row("SELECT EXISTS(SELECT 1 FROM launch_intents)", [], |row| {
                row.get(0)
            })
            .map_err(sql_error!())
    }

    pub fn direct_launch_intent(
        &self,
        principal: &str,
        id: &str,
    ) -> Result<Option<LaunchIntentView>> {
        self.ensure_committed_reads()?;
        match write_binding(&self.connection, id)? {
            Some((owner, method, _, result)) if method == DIRECT && owner == principal => {
                decode(&result).map(Some)
            }
            _ => Ok(None),
        }
    }

    pub fn replay_direct_launch(
        &self,
        principal: &str,
        original: &SubmitCommand,
    ) -> Result<Option<LaunchIntentView>> {
        self.ensure_committed_reads()?;
        let Some((owner, method, digest, result)) = write_binding(&self.connection, &original.id)?
        else {
            return Ok(None);
        };
        if method != DIRECT {
            return Ok(None);
        }
        if principal != owner || admission::command_payload_digest(original)? != digest {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "direct launch id is bound to another request",
            ));
        }
        decode(&result).map(Some)
    }

    /// Freeze the first arbitration materialization into the already-persisted
    /// request JSON. The write is serialized with other arbitration attempts;
    /// a loser receives the winner's exact snapshot.
    pub fn retain_launch_source_snapshot(
        &mut self,
        id: &str,
        candidate: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let stored: Option<String> = tx
                .query_row(
                    "SELECT request FROM launch_intents WHERE id=?1",
                    [id],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            let Some(stored) = stored else {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "launch intent is no longer queued",
                ));
            };
            let mut request: SubmitCommand = decode(&stored)?;
            if let Some(snapshot) = request.args.get(LAUNCH_SOURCE_SNAPSHOT_ARG) {
                let snapshot = snapshot.clone();
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(snapshot);
            }
            request.args[LAUNCH_SOURCE_SNAPSHOT_ARG] = candidate.clone();
            tx.execute(
                "UPDATE launch_intents SET request=?1 WHERE id=?2",
                params![encode_json(&request)?, id],
            )
            .map_err(sql_error!())?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(candidate.clone())
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn replay_launch_intent(
        &self,
        principal: &str,
        request: &LaunchQueueRequest,
    ) -> Result<Option<LaunchIntentView>> {
        self.ensure_committed_reads()?;
        let digest = admission::command_payload_digest(&request.command())?;
        retained(&self.connection, &request.id, principal, METHOD, &digest)
    }

    pub fn enqueue_launch(
        &mut self,
        principal: &str,
        original: &SubmitCommand,
        request: SubmitCommand,
        project: &str,
        context: SubmissionContext<'_>,
        now: i64,
    ) -> Result<LaunchIntentView> {
        self.ensure_writer_healthy()?;
        context.validate(principal)?;
        let result = (|| {
            let digest = admission::command_payload_digest(original)?;
            let method = if request.args["admission_mode"] == "arbitrated_direct" {
                DIRECT
            } else {
                METHOD
            };
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if let Some(view) = retained(&tx, &original.id, principal, method, &digest)? {
                return Ok(view);
            }
            if method == DIRECT {
                validate_launch_binding(original)?;
                validate_external_call_id(&tx, &original.id, now)?;
                remote_managers::check_command(
                    &tx,
                    self.remote_manager_policy.as_deref(),
                    principal,
                    "launch",
                    None,
                    None,
                    context.remote,
                )?;
            }
            core::api::LaunchCommandArgs::require_current_folder_intake(&request.args)?;
            // Recheck the retained caller generation and parent authority at the writer.
            hierarchy::resolve_launch_parent(&tx, principal, &request.args)?;
            let parent_generation = parent_generation(&tx, &request)?;
            let assignment_epoch = if project.is_empty() {
                None
            } else {
                check_arbitrated_project(&tx, project)?;
                Some(project_assignment::queued_launch_epoch(
                    &tx,
                    principal,
                    project,
                    &request.args,
                )?)
            };
            let view = LaunchIntentView {
                id: original.id.clone(),
                project: project.to_owned(),
                state: LaunchIntentState::Queued,
                command_id: None,
                task_id: None,
                reason: None,
            };
            // Direct command IDs already passed the external-call age
            // check. Only explicit enqueue uses the shorter write window.
            if method == DIRECT {
                insert_write_tx(
                    &tx,
                    &original.id,
                    principal,
                    method,
                    &digest,
                    &encode_json(&view)?,
                    now,
                )?;
            } else {
                insert_receipt(&tx, &original.id, principal, method, &digest, &view, now)?;
            }
            tx.execute(
                "INSERT INTO launch_intents(id,project,request,parent_generation,assignment_epoch,remote_context,owner_process,owner_automation)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                params![
                    original.id,
                    project,
                    encode_json(&request)?,
                    parent_generation,
                    assignment_epoch,
                    context.remote.map(encode_json).transpose()?,
                    context.owner_process.map(encode_json).transpose()?,
                    context.owner_automation,
                ],
            )
            .map_err(sql_error!())?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(view)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn launch_intent(&self, principal: &str, id: &str) -> Result<LaunchIntentView> {
        self.ensure_committed_reads()?;
        let Some((owner, method, _, result)) = write_binding(&self.connection, id)? else {
            return Err(Error::new(
                ErrorCode::NotFound,
                "launch intent was not found",
            ));
        };
        if matches!(
            method.as_str(),
            crate::tasks::LAUNCH_TASK_CREATE_METHOD | crate::tasks::BOUND_LAUNCH_TASK_CREATE_METHOD
        ) && owner == "owner"
            && principal == owner
        {
            self.ensure_task_control_receipt_durable(id)?;
            let project = self
                .connection
                .query_row("SELECT project_id FROM tasks WHERE id=?1", [id], |row| {
                    row.get(0)
                })
                .map_err(sql_error!())?;
            return Ok(LaunchIntentView {
                id: id.to_owned(),
                project,
                state: LaunchIntentState::Admitted,
                command_id: None,
                task_id: Some(id.to_owned()),
                reason: None,
            });
        }
        // Converted direct reservations retain the view for launch.intent.get.
        // Other command receipts are empty deletion tombstones.
        if method != METHOD && method != DIRECT && !(method == COMMAND_METHOD && result != "{}") {
            return Err(Error::new(
                ErrorCode::NotFound,
                "launch intent was not found",
            ));
        }
        let view: LaunchIntentView = decode(&result)?;
        if principal != "owner"
            && principal != owner
            && crate::overview::queue_detail_access(&self.connection, principal)?.as_deref()
                != Some(view.project.as_str())
        {
            return Err(Error::new(
                ErrorCode::NotFound,
                "launch intent was not found",
            ));
        }
        Ok(view)
    }

    /// Snapshot only the head and tail positions. The arbiter reads a payload
    /// when visiting that project, never the entire backlog under the writer.
    pub fn launch_projects(&self) -> Result<Vec<(String, i64, i64)>> {
        self.ensure_committed_reads()?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT q.project, MIN(w.created_at), MAX(q.rowid)
             FROM launch_intents q JOIN writes w USING (id) GROUP BY q.project",
            )
            .map_err(sql_error!())?;
        statement
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<_>>()
            .map_err(sql_error!())
    }

    pub fn pending_launch(
        &self,
        project: &str,
        through: i64,
    ) -> Result<Option<(PendingLaunch, SubmitCommand)>> {
        self.ensure_committed_reads()?;
        let mut statement = self.connection.prepare_cached(
            "SELECT w.result,w.principal,q.request,w.method,q.route,q.parent_generation,q.assignment_epoch,q.remote_context,q.owner_process,q.owner_automation
             FROM launch_intents q JOIN writes w USING (id)
             WHERE q.rowid=(SELECT MIN(rowid) FROM launch_intents WHERE project=?1 AND rowid<=?2)",
        ).map_err(sql_error!())?;
        let rows = statement
            .query_map(params![project, through], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, Option<String>>(8)?,
                    r.get(9)?,
                ))
            })
            .map_err(sql_error!())?;
        rows.map(|row| {
            let (
                view,
                principal,
                request,
                method,
                route,
                parent_generation,
                assignment_epoch,
                remote,
                owner_process,
                owner_automation,
            ) = row.map_err(sql_error!())?;
            Ok((
                PendingLaunch {
                    direct: method == DIRECT,
                    view: decode(&view)?,
                    principal,
                    route,
                    owner_automation,
                    parent_generation,
                    assignment_epoch,
                    remote: remote.as_deref().map(decode).transpose()?,
                    owner_process: owner_process.as_deref().map(decode).transpose()?,
                },
                decode(&request)?,
            ))
        })
        .next()
        .transpose()
    }

    pub fn admit_launch_intent(
        &mut self,
        intent: &PendingLaunch,
        mut submission: CommandSubmission,
        preparation: Option<WorkspacePreparationInput>,
        blocked_scopes: &std::collections::HashSet<String>,
        now: i64,
    ) -> Result<Admission> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let request = &mut submission.request;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if parent_generation(&tx, request)? != intent.parent_generation {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "queued launch parent generation changed",
                ));
            }
            let project = &intent.view.project;
            if !project.is_empty() {
                check_arbitrated_project(&tx, project)?;
                let epoch = project_assignment::queued_launch_epoch(
                    &tx,
                    &intent.principal,
                    project,
                    &request.args,
                )?;
                if epoch != intent.assignment_epoch.unwrap_or_default() {
                    return Err(Error::new(
                        ErrorCode::StaleAssignment,
                        "queued launch project assignment changed after enqueue",
                    ));
                }
            }
            if intent.direct {
                request.id.clone_from(&intent.view.id);
                request.args["admission_mode"] = json!("arbitrated_direct");
                if !reserved_direct_launch(&tx, &intent.principal, request)? {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "direct launch reservation changed",
                    ));
                }
                submission.reserved_launch = true;
                let admission = Self::submit_one_command_tx(
                    &tx,
                    self.hierarchy_limits,
                    self.capacity_policy.as_deref(),
                    self.remote_manager_policy.as_deref(),
                    &intent.principal,
                    submission,
                    preparation,
                    intent.remote.as_ref(),
                    intent.owner_process.as_ref(),
                    Some(DirectLaunchArbitration {
                        project,
                        blocked_scopes,
                    }),
                    None,
                    now,
                )?;
                settle_intent(&tx, intent, &admission)?;
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(admission);
            }
            request.id = ulid::Ulid::generate().to_string();
            request.args["admission_mode"] = json!("arbitrated");
            if intent.owner_automation {
                request.args["_automatic_launch"] = Value::Bool(true);
            }
            let previous = intent
                .remote
                .as_ref()
                .map(|_| latest_command_rowid(&tx))
                .transpose()?;
            let mut admission = admission::submit_tx(
                &tx,
                &intent.principal,
                submission,
                preparation,
                now,
                self.hierarchy_limits,
                self.capacity_policy.as_deref(),
            )?;
            capacity::reject_if_uses_blocked_scope_tx(
                &tx,
                admission.command.target.as_deref(),
                self.capacity_policy.as_deref(),
                blocked_scopes,
            )?;
            if let Some((rowid, remote)) = previous.zip(intent.remote.as_ref()) {
                annotate_remote_submission(&tx, &mut admission, remote, rowid)?;
            }
            annotate_owner_events(&tx, &mut admission.events, intent.owner_process.as_ref())?;
            settle_intent(&tx, intent, &admission)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(admission)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn note_launch_wait(
        &mut self,
        intent: &PendingLaunch,
        reason: LaunchWaitReason,
        route: Option<&str>,
        rejected: bool,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let mut view = intent.view.clone();
            if rejected {
                view.state = LaunchIntentState::Rejected;
            }
            view.reason = Some(reason);
            write_intent_state(&tx, &view, route)?;
            commit_transaction(tx, &self.write_faulted)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn arbitration_cursor(&self) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT project FROM arbitration_cursor WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn launch_queue(
        &self,
        principal: &str,
        request: &LaunchQueueListRequest,
    ) -> Result<LaunchQueueView> {
        self.ensure_committed_reads()?;
        let access = crate::overview::queue_detail_access(&self.connection, principal)?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT 'i:' || q.id AS key,w.result
             FROM launch_intents q JOIN writes w USING (id)
             WHERE (?3 OR w.principal=?4 OR q.project=?5)
               AND (?1 IS NULL OR q.project=?1)
               AND (?2 IS NULL OR 'i:' || q.id > ?2)
             ORDER BY key LIMIT 129",
            )
            .map_err(sql_error!())?;
        let mut rows = statement
            .query(params![
                request.project,
                request.after,
                principal == "owner",
                principal,
                access
            ])
            .map_err(sql_error!())?;
        let mut output = LaunchQueueView {
            interactive: Vec::new(),
            assignments: Vec::new(),
            next_after: None,
        };
        let mut last = None;
        for count in 0..=128 {
            let Some(row) = rows.next().map_err(sql_error!())? else {
                break;
            };
            if count == 128 {
                output.next_after = last;
                break;
            }
            let key: String = row.get(0).map_err(sql_error!())?;
            let payload: String = row.get(1).map_err(sql_error!())?;
            output.interactive.push(decode(&payload)?);
            last = Some(key);
        }
        Ok(output)
    }
}

fn settle_intent(
    tx: &Transaction<'_>,
    intent: &PendingLaunch,
    admission: &Admission,
) -> Result<()> {
    if !admission.is_new {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "queued launch command id already exists",
        ));
    }
    let mut view = intent.view.clone();
    view.state = LaunchIntentState::Admitted;
    view.command_id = Some(admission.command.id.clone());
    view.reason = None;
    write_intent_state(tx, &view, None)?;
    advance_cursor(tx, &view.project)
}

/// Only the arbiter can convert a live reservation into its original
/// command. A rejected intent or an unrelated write still fences the ID.
fn reserved_direct_launch(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
) -> Result<bool> {
    if request.verb != "launch" || request.args["admission_mode"] != "arbitrated_direct" {
        return Ok(false);
    }
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM launch_intents q JOIN writes w USING(id)
                       WHERE q.id=?1 AND w.principal=?2 AND w.method=?3)",
        params![request.id, principal, DIRECT],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(super) fn validate_launch_binding(request: &SubmitCommand) -> Result<()> {
    if request.target.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "launch does not take a target",
        ));
    }
    if request.request_id.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "launch does not take a native request id",
        ));
    }
    if request.expected_turn_id.is_some()
        || request
            .expected_generation
            .is_some_and(|expected| expected != 0)
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "a new launch starts from generation 0",
        ));
    }
    Ok(())
}

fn parent_generation(conn: &Connection, request: &SubmitCommand) -> Result<Option<i64>> {
    let Some(parent) = request.args.get("parent").and_then(Value::as_str) else {
        return Ok(None);
    };
    let agent = load_agent_by_num(conn, parse_agent_id(parent)?)?.ok_or_else(|| {
        Error::new(
            ErrorCode::StaleGeneration,
            "queued launch parent disappeared",
        )
    })?;
    Ok(Some(agent.generation))
}

fn write_intent_state(
    tx: &Transaction<'_>,
    view: &LaunchIntentView,
    route: Option<&str>,
) -> Result<()> {
    let changed = match view.state {
        LaunchIntentState::Queued => tx.execute(
            "UPDATE launch_intents SET route=COALESCE(route,?2) WHERE id=?1",
            params![view.id, route],
        ),
        _ => tx.execute("DELETE FROM launch_intents WHERE id=?1", [&view.id]),
    }
    .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::BadState,
            "launch intent is no longer queued",
        ));
    }
    record_launch_intent_write_result(tx, view)
}

pub(super) fn check_arbitrated_project(conn: &Connection, project: &str) -> Result<()> {
    let transferring: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM project_transfers WHERE project=?1)",
            [project],
            |r| r.get(0),
        )
        .map_err(sql_error!())?;
    if transferring {
        return Err(Error::new(
            ErrorCode::TransferInProgress,
            "project manager transfer is pending",
        ));
    }
    Ok(())
}

pub(super) fn advance_cursor(tx: &Transaction<'_>, project: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO arbitration_cursor(singleton,project) VALUES (1,?1)
        ON CONFLICT(singleton) DO UPDATE SET project=excluded.project",
        [project],
    )
    .map_err(sql_error!())?;
    Ok(())
}

pub(super) fn queue_usage(conn: &Connection, project: Option<&str>) -> Result<usize> {
    let total: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM launch_intents WHERE ?1 IS NULL OR project=?1",
            [project],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    Ok(total as usize)
}

/// The current manager epoch's budget override: delegated limit, priority
/// and pause. A row of an earlier manager or epoch never applies.
fn budget_override(conn: &Connection, project: &str) -> Result<Option<(Option<u64>, u8, bool)>> {
    conn.query_row(
        "SELECT b.max_live, b.priority, b.paused FROM manager_budgets b JOIN project_assignments p
         ON b.project=p.project AND b.manager=p.manager AND b.generation=p.manager_generation AND b.epoch=p.epoch
         WHERE b.project=?1",
        [project],
        |r| {
            Ok((
                r.get::<_, Option<i64>>(0)?.map(|value| value as u64),
                r.get(1)?,
                r.get(2)?,
            ))
        },
    )
    .optional()
    .map_err(sql_error!())
}

/// Whether the current manager epoch has paused new admissions.
pub(super) fn manager_paused(conn: &Connection, project: &str) -> Result<bool> {
    Ok(budget_override(conn, project)?.is_some_and(|(_, _, paused)| paused))
}

/// The assignment limit admissions use: zero while the current manager has
/// paused new work, so a slot a finished child frees cannot be taken.
pub(super) fn effective_manager_limit(
    conn: &Connection,
    project: &str,
    policy: &core::api::ProjectScopeLimits,
) -> Result<Option<u64>> {
    let budget = budget_override(conn, project)?;
    if policy.manager_assignment.is_some() && budget.is_some_and(|(_, _, paused)| paused) {
        return Ok(Some(0));
    }
    delegated_manager_limit(policy, budget.and_then(|(limit, _, _)| limit))
}

/// The delegated limit without the pause.
fn delegated_manager_limit(
    policy: &core::api::ProjectScopeLimits,
    budget: Option<u64>,
) -> Result<Option<u64>> {
    let Some(ceiling) = policy.manager_assignment else {
        return Ok(None);
    };
    let Some(floor) = policy.manager_min_live else {
        return Ok(Some(ceiling));
    };
    Ok(Some(
        budget.map_or(ceiling, |limit| limit.max(floor).min(ceiling)),
    ))
}

impl Store {
    pub fn arbitration_priorities(
        &self,
        limits: &core::api::ScopeLimits,
    ) -> Result<HashMap<String, u8>> {
        self.ensure_committed_reads()?;
        let mut priorities = HashMap::new();
        for (project, limit) in &limits.projects {
            if let Some(max) = limit.manager_priority_max
                && let Some((_, priority, _)) = budget_override(&self.connection, project)?
            {
                priorities.insert(project.clone(), priority.min(max));
            }
        }
        Ok(priorities)
    }

    pub fn set_manager_budget(
        &mut self,
        principal: &str,
        request: &ManagerBudgetRequest,
        limits: &core::api::ScopeLimits,
        now: i64,
    ) -> Result<ManagerBudgetView> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let digest = canonical::digest(&json!(request))?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if let Some(view) = retained(&tx, &request.id, principal, BUDGET_METHOD, &digest)? {
                return Ok(view);
            }
            let hierarchy::Caller::Agent { id, num, .. } = hierarchy::parse_caller(&tx, principal)?
            else {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "budget changes require the current manager",
                ));
            };
            let assignment = project_assignment::read_assignment(&tx, &request.project)?;
            let agent = load_agent_by_num(&tx, num)?.ok_or_else(|| {
                Error::new(ErrorCode::StaleGeneration, "manager no longer exists")
            })?;
            if assignment.state != core::api::ProjectAssignmentState::Active
                || assignment.manager
                    != Some(ProjectManagerIdentity::Local {
                        agent: id,
                        generation: agent.generation,
                    })
                || assignment.revision != request.expected_revision
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "manager assignment changed",
                ));
            }
            check_arbitrated_project(&tx, &request.project)?;
            let policy = limits.projects.get(&request.project).ok_or_else(|| {
                Error::new(ErrorCode::NotAllowed, "Owner has not delegated a budget")
            })?;
            let (old_max, old_priority, old_paused) =
                budget_override(&tx, &request.project)?.unwrap_or_default();
            if let Some(limit) = request.max_live {
                if !matches!((policy.manager_min_live,policy.manager_assignment),
                    (Some(floor),Some(ceiling)) if (floor..=ceiling).contains(&limit))
                    || limit > i64::MAX as u64
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "budget is outside the Owner's delegated range",
                    ));
                }
                let scope = core::CapacityScope::manager_assignment_scope(&request.project);
                let used = capacity::capacity_scope_usage(&tx, &scope)? as u64;
                if limit < used {
                    return Err(Error::new(
                        ErrorCode::CapacityUnavailable,
                        "only unused manager budget can be released",
                    ));
                }
                // A pause gives no capacity away, so an increase is measured
                // from the delegated limit, not from the paused zero.
                let previous = delegated_manager_limit(policy, old_max)?.unwrap_or(limit);
                let increase = limit.saturating_sub(previous);
                if increase > 0 {
                    for (scope, cap) in [
                        (core::CapacityScope::global_scope(), limits.global),
                        (
                            core::CapacityScope::project_scope(&request.project),
                            policy.project,
                        ),
                    ] {
                        if let Some(cap) = cap {
                            let occupied = capacity::capacity_scope_usage(&tx, &scope)? as u64;
                            if increase > cap.saturating_sub(occupied) {
                                return Err(Error::new(
                                    ErrorCode::CapacityUnavailable,
                                    format!("{scope} has insufficient free capacity"),
                                ));
                            }
                        }
                    }
                }
            }
            if request.priority.is_some_and(|priority| {
                policy.manager_priority_max.is_none_or(|max| priority > max)
            }) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "priority is outside the Owner's delegated range",
                ));
            }
            if request.paused == Some(true) && policy.manager_assignment.is_none() {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "a pause needs the Owner's manager_max_live ceiling for this project",
                ));
            }
            let priority = request.priority.unwrap_or(old_priority);
            let max_live = request.max_live.or(old_max);
            let paused = request.paused.unwrap_or(old_paused);
            tx.execute("INSERT INTO manager_budgets(project,manager,generation,epoch,max_live,priority,paused)
                VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(project) DO UPDATE SET manager=excluded.manager,
                generation=excluded.generation,epoch=excluded.epoch,max_live=excluded.max_live,priority=excluded.priority,
                paused=excluded.paused",
                params![request.project,num,agent.generation,assignment.epoch,max_live.map(|value| value as i64),priority,paused]).map_err(sql_error!())?;
            let view = ManagerBudgetView {
                project: request.project.clone(),
                max_live: effective_manager_limit(&tx, &request.project, policy)?,
                priority: priority.min(policy.manager_priority_max.unwrap_or(0)),
                paused,
            };
            insert_receipt(
                &tx,
                &request.id,
                principal,
                BUDGET_METHOD,
                &digest,
                &view,
                now,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(view)
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}
