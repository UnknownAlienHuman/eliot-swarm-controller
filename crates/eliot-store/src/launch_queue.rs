//! Durable interactive launch intent and wait readback.
use super::DIRECT_LAUNCH_METHOD as DIRECT;
use super::*;
use eliot_core::ErrorCode;

pub const LAUNCH_SOURCE_SNAPSHOT_ARG: &str = "_queued_source_snapshot";
use eliot_core::api::{
    LaunchIntentState, LaunchIntentView, LaunchQueueListRequest, LaunchQueueRequest,
    LaunchQueueView, LaunchWaitReason,
};

const METHOD: &str = "launch.enqueue";

// enqueue_launch is the only launch_intents writer that inserts rows. It
// records either METHOD or DIRECT. Both Task launch methods instead write
// JSON null in writes and a receipt in task_admissions. launch_intent builds
// their Admitted view on read, so neither can have an Account wait here.
macro_rules! queued_launch_filter {
    () => {
        "method IN ('launch.enqueue','command.submit.launch')
         AND json_extract(result,'$.state')='queued'"
    };
}

pub(crate) const QUEUED_LAUNCH_INDEX: &str = concat!(
    "CREATE INDEX IF NOT EXISTS queued_launch_scope
     ON writes(json_extract(result,'$.reason.scope'), id) WHERE ",
    queued_launch_filter!()
);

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
    serde_json::from_str(value)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid stored launch intent"))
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

    /// Pin the first materialized source snapshot for all later retries.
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

    /// An explicit enqueue keeps its own receipt ID even when a slot is free.
    /// Commit the command and its receipt together without creating a wait.
    pub fn admit_enqueued_launch(
        &mut self,
        principal: &str,
        original: &LaunchQueueRequest,
        mut submission: CommandSubmission,
        preparation: Option<WorkspacePreparationInput>,
        context: SubmissionContext<'_>,
        now: i64,
    ) -> Result<(LaunchIntentView, Option<Admission>)> {
        self.ensure_writer_healthy()?;
        context.validate(principal)?;
        let result = (|| {
            let digest = admission::command_payload_digest(&original.command())?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if let Some(view) = retained(&tx, &original.id, principal, METHOD, &digest)? {
                return Ok((view, None));
            }
            submission.request.id = Ulid::generate().to_string();
            if context.owner_automation {
                submission.request.args["_automatic_launch"] = Value::Bool(true);
            }
            let admission = Self::submit_one_command_tx(
                &tx,
                self.hierarchy_limits,
                self.remote_manager_policy.as_deref(),
                principal,
                submission,
                preparation,
                context.remote,
                context.owner_process,
                None,
                now,
            )?;
            let project = admitted_project(&tx, &admission)?;
            if !project.is_empty() {
                project_assignment::queued_launch_epoch(
                    &tx,
                    principal,
                    &project,
                    &admission.command.args,
                )?;
            }
            let view = LaunchIntentView {
                id: original.id.clone(),
                project,
                state: LaunchIntentState::Admitted,
                command_id: Some(admission.command.id.clone()),
                task_id: None,
                reason: None,
            };
            insert_receipt(&tx, &original.id, principal, METHOD, &digest, &view, now)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok((view, Some(admission)))
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The waiting request retains the original digest, caller and Account refusal separately."
    )]
    pub fn enqueue_launch(
        &mut self,
        principal: &str,
        original: &SubmitCommand,
        request: SubmitCommand,
        project: &str,
        context: SubmissionContext<'_>,
        direct: bool,
        reason: LaunchWaitReason,
        now: i64,
    ) -> Result<LaunchIntentView> {
        self.ensure_writer_healthy()?;
        context.validate(principal)?;
        let result = (|| {
            let digest = admission::command_payload_digest(original)?;
            let method = if direct { DIRECT } else { METHOD };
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
                project_transfer::require_no_intent(&tx, project)?;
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
                reason: Some(reason),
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

    /// Snapshot IDs only. Interactive Owners can use reserve, so they can
    /// progress even when automatic work on the same Account is waiting.
    /// Pre-upgrade intents with no Account yet are resolved independently.
    pub fn launch_accounts(
        &self,
    ) -> Result<std::collections::HashMap<(String, bool), Vec<String>>> {
        self.ensure_committed_reads()?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT q.id, json_extract(w.result, '$.reason.scope'),
                    w.principal='owner' AND NOT q.owner_automation
             FROM launch_intents q JOIN writes w USING (id) ORDER BY q.rowid",
            )
            .map_err(sql_error!())?;
        let mut groups = std::collections::HashMap::<_, Vec<String>>::new();
        let mut rows = statement.query([]).map_err(sql_error!())?;
        while let Some(row) = rows.next().map_err(sql_error!())? {
            let id: String = row.get(0).map_err(sql_error!())?;
            let scope: Option<String> = row.get(1).map_err(sql_error!())?;
            let interactive: bool = row.get(2).map_err(sql_error!())?;
            let key = scope
                .filter(|s| s.starts_with("account:"))
                .unwrap_or_else(|| id.clone());
            groups.entry((key, interactive)).or_default().push(id);
        }
        Ok(groups)
    }

    /// Start with the indexed wait receipts. A queue-first scan would inspect
    /// every unrelated intent even when this Account has no waiters.
    pub fn launch_account_ids(&self, scope: &str, interactive: bool) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let mut statement = self
            .connection
            .prepare_cached(concat!(
                "SELECT q.id FROM writes w INDEXED BY queued_launch_scope
                 CROSS JOIN launch_intents q ON q.id=w.id WHERE ",
                queued_launch_filter!(),
                " AND json_extract(w.result,'$.reason.scope')=?1
                  AND (w.principal='owner' AND NOT q.owner_automation)=?2
                 ORDER BY q.rowid",
            ))
            .map_err(sql_error!())?;
        statement
            .query_map(params![scope, interactive], |row| row.get(0))
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<_>>()
            .map_err(sql_error!())
    }

    pub fn pending_launch(&self, id: &str) -> Result<Option<(PendingLaunch, SubmitCommand)>> {
        self.ensure_committed_reads()?;
        let mut statement = self.connection.prepare_cached(
            "SELECT w.result,w.principal,q.request,w.method,q.route,q.parent_generation,q.assignment_epoch,q.remote_context,q.owner_process,q.owner_automation
             FROM launch_intents q JOIN writes w USING (id) WHERE q.id=?1",
        ).map_err(sql_error!())?;
        let rows = statement
            .query_map([id], |r| {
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
                if !reserved_direct_launch(&tx, &intent.principal, request)? {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "direct launch reservation changed",
                    ));
                }
                submission.reserved_launch = true;
            } else {
                request.id = Ulid::generate().to_string();
            }
            if intent.owner_automation {
                request.args["_automatic_launch"] = Value::Bool(true);
            }
            let admission = Self::submit_one_command_tx(
                &tx,
                self.hierarchy_limits,
                self.remote_manager_policy.as_deref(),
                &intent.principal,
                submission,
                preparation,
                intent.remote.as_ref(),
                intent.owner_process.as_ref(),
                None,
                now,
            )?;
            if admitted_project(&tx, &admission)? != *project {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "queued launch project changed",
                ));
            }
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

fn admitted_project(tx: &Transaction<'_>, admission: &Admission) -> Result<String> {
    if !admission.is_new {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "queued launch command id already exists",
        ));
    }
    let agent = admission
        .command
        .target
        .as_deref()
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "launch has no Agent"))?;
    load_agent_by_num(tx, parse_agent_id(agent)?)?
        .map(|a| a.project)
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "launch Agent disappeared"))
}

fn settle_intent(
    tx: &Transaction<'_>,
    intent: &PendingLaunch,
    admission: &Admission,
) -> Result<()> {
    let mut view = intent.view.clone();
    view.state = LaunchIntentState::Admitted;
    view.command_id = Some(admission.command.id.clone());
    view.reason = None;
    write_intent_state(tx, &view, None)
}

/// Only a live reservation can be converted into its original
/// command. A rejected intent or an unrelated write still fences the ID.
fn reserved_direct_launch(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
) -> Result<bool> {
    if request.verb != "launch" {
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
