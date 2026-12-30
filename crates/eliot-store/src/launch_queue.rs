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

// A queued request lives in the same durable write receipt as its public view.
macro_rules! queued_launch_filter {
    () => {
        "method IN ('launch.enqueue','command.submit.launch')
         AND json_extract(result,'$.state')='queued'"
    };
}

pub struct PendingLaunch {
    pub direct: bool,
    pub view: LaunchIntentView,
    pub principal: String,
    pub metadata: LaunchMetadata,
}

#[derive(serde::Deserialize)]
pub struct LaunchMetadata {
    pub owner_automation: bool,
    parent_generation: Option<i64>,
    assignment_epoch: Option<i64>,
    remote_context: Option<core::RemoteCallContext>,
    owner_process: Option<OwnerProcess>,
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
                decode_typed_json(&result).map(Some)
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
        decode_typed_json(&result).map(Some)
    }

    /// Pin the first materialized source snapshot for all later retries.
    pub fn retain_launch_source_snapshot(
        &mut self,
        id: &str,
        candidate: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        self.task_write(|tx| {
            let raw:String=db!(tx.query_row(
                "UPDATE writes SET result=json_insert(result,'$.queued.request.args._queued_source_snapshot',json(?2))
                 WHERE id=?1 AND json_type(result,'$.queued')='object'
                 RETURNING json_extract(result,'$.queued.request.args._queued_source_snapshot')",
                params![id,encode_json(candidate)?],|r|r.get(0)));
            decode_json(&raw)
        })
    }

    pub fn replay_launch_intent(
        &self,
        principal: &str,
        request: &LaunchQueueRequest,
    ) -> Result<Option<LaunchIntentView>> {
        self.ensure_committed_reads()?;
        let digest = admission::command_payload_digest(&request.command())?;
        replay_owner_write(&self.connection, principal, &request.id, METHOD, &digest)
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
        context.validate(principal)?;
        let policy = self.remote_manager_policy.clone();
        let limits = self.hierarchy_limits;
        self.task_write(|tx| {
            let digest = admission::command_payload_digest(&original.command())?;
            if let Some(view) = replay_owner_write(tx, principal, &original.id, METHOD, &digest)? {
                return Ok((view, None));
            }
            submission.request.id = Ulid::generate().to_string();
            if context.owner_automation {
                submission.request.args["_automatic_launch"] = Value::Bool(true);
            }
            let admission = Self::submit_one_command_tx(
                tx,
                limits,
                policy.as_deref(),
                principal,
                submission,
                preparation,
                context.remote,
                context.owner_process,
                None,
                now,
            )?;
            let project = admitted_project(tx, &admission)?;
            if !project.is_empty() {
                project_assignment::queued_launch_epoch(
                    tx,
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
            validate_id_age(&original.id, now)?;
            insert_write_tx(
                tx,
                &original.id,
                principal,
                METHOD,
                &digest,
                &encode_json(&view)?,
                now,
            )?;
            Ok((view, Some(admission)))
        })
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
        context.validate(principal)?;
        let policy = self.remote_manager_policy.clone();
        self.task_write(|tx| {
            let digest = admission::command_payload_digest(original)?;
            let method = if direct { DIRECT } else { METHOD };
            if let Some(view) = replay_owner_write(tx, principal, &original.id, method, &digest)? {
                return Ok(view);
            }
            if method == DIRECT {
                validate_launch_binding(original)?;
                validate_external_call_id(tx, &original.id, now)?;
                remote_managers::check_command(
                    tx,
                    policy.as_deref(),
                    principal,
                    "launch",
                    None,
                    None,
                    context.remote,
                )?;
            }
            core::api::LaunchCommandArgs::require_current_folder_intake(&request.args)?;
            // Recheck the retained caller generation and parent authority at the writer.
            hierarchy::resolve_launch_parent(tx, principal, &request.args)?;
            let parent_generation = parent_generation(tx, &request)?;
            let assignment_epoch = if project.is_empty() {
                None
            } else {
                project_transfer::require_no_intent(tx, project)?;
                Some(project_assignment::queued_launch_epoch(
                    tx,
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
            if !direct {
                validate_id_age(&original.id, now)?;
            }
            let mut result = serde_json::to_value(&view)
                .map_err(|e| Error::new(ErrorCode::Internal, e.to_string()))?;
            result["queued"] = json!({
                "request":request,"parent_generation":parent_generation,"assignment_epoch":assignment_epoch,
                "remote_context":context.remote,"owner_process":context.owner_process,"owner_automation":context.owner_automation,
            });
            insert_write_tx(
                tx,
                &original.id,
                principal,
                method,
                &digest,
                &encode_json(&result)?,
                now,
            )?;
            Ok(view)
        })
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
        let view: LaunchIntentView = decode_typed_json(&result)?;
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

    /// A single ordered pass over woken Tasks and waiting chat launches.
    pub fn ready_work(
        &self,
        tasks: &std::collections::HashSet<String>,
        shared: bool,
    ) -> Result<Vec<(String, bool)>> {
        let mut stmt = db!(self.connection.prepare_cached(concat!(
            "SELECT id,0 AS chat,created_at FROM tasks WHERE id IN (SELECT value FROM json_each(?1))
               OR (?2 AND (status IN ('ready','review') OR (status='held' AND held_reason IN
                   ('gate:claim','gate:replace_executor','provider','analysis','children','blocked:route_missing','blocked:route_qualification'))))
             UNION ALL SELECT id,1,created_at FROM writes WHERE ",queued_launch_filter!(),
            " ORDER BY created_at,id")));
        let rows = db!(
            stmt.query_map(params![encode_json(tasks)?, shared], |r| Ok((
                r.get(0)?,
                r.get(1)?
            )))
        );
        Ok(db!(rows.collect::<rusqlite::Result<_>>()))
    }

    pub fn pending_launch(&self, id: &str) -> Result<Option<(PendingLaunch, SubmitCommand)>> {
        self.ensure_committed_reads()?;
        let Some((principal, method, _, raw)) = write_binding(&self.connection, id)? else {
            return Ok(None);
        };
        if method != DIRECT && method != METHOD {
            return Ok(None);
        }
        #[derive(serde::Deserialize)]
        struct Stored {
            #[serde(flatten)]
            view: LaunchIntentView,
            queued: Option<Queued>,
        }
        #[derive(serde::Deserialize)]
        struct Queued {
            request: SubmitCommand,
            #[serde(flatten)]
            metadata: LaunchMetadata,
        }
        let Stored { view, queued } = decode_typed_json(&raw)?;
        Ok(queued.map(|queued| {
            (
                PendingLaunch {
                    direct: method == DIRECT,
                    view,
                    principal,
                    metadata: queued.metadata,
                },
                queued.request,
            )
        }))
    }

    pub fn admit_launch_intent(
        &mut self,
        intent: &PendingLaunch,
        mut submission: CommandSubmission,
        preparation: Option<WorkspacePreparationInput>,
        now: i64,
    ) -> Result<Admission> {
        let policy = self.remote_manager_policy.clone();
        let limits = self.hierarchy_limits;
        self.task_write(|tx| {
            let request = &mut submission.request;
            if parent_generation(tx, request)? != intent.metadata.parent_generation {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "queued launch parent generation changed",
                ));
            }
            let project = &intent.view.project;
            if !project.is_empty() {
                let epoch = project_assignment::queued_launch_epoch(
                    tx,
                    &intent.principal,
                    project,
                    &request.args,
                )?;
                if epoch != intent.metadata.assignment_epoch.unwrap_or_default() {
                    return Err(Error::new(
                        ErrorCode::StaleAssignment,
                        "queued launch project assignment changed after enqueue",
                    ));
                }
            }
            if intent.direct {
                request.id.clone_from(&intent.view.id);
                if !reserved_direct_launch(tx, &intent.principal, request)? {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "direct launch reservation changed",
                    ));
                }
                submission.reserved_launch = true;
            } else {
                request.id = Ulid::generate().to_string();
            }
            if intent.metadata.owner_automation {
                request.args["_automatic_launch"] = Value::Bool(true);
            }
            let admission = Self::submit_one_command_tx(
                tx,
                limits,
                policy.as_deref(),
                &intent.principal,
                submission,
                preparation,
                intent.metadata.remote_context.as_ref(),
                intent.metadata.owner_process.as_ref(),
                None,
                now,
            )?;
            if admitted_project(tx, &admission)? != *project {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "queued launch project changed",
                ));
            }
            settle_intent(tx, intent, &admission)?;
            Ok(admission)
        })
    }

    pub fn note_launch_wait(
        &mut self,
        intent: &PendingLaunch,
        reason: LaunchWaitReason,
        rejected: bool,
    ) -> Result<()> {
        self.task_write(|tx| {
            if rejected {
                let mut view = intent.view.clone();
                view.state = LaunchIntentState::Rejected;
                view.reason = Some(reason);
                return record_launch_intent_write_result(tx, &view);
            }
            db!(tx.execute(
                "UPDATE writes SET result=json_set(result,'$.reason',json(?2)) WHERE id=?1",
                params![intent.view.id, encode_json(&reason)?]
            ));
            Ok(())
        })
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
            .prepare(concat!(
                "SELECT 'i:' || id AS key,result FROM writes WHERE ",
                queued_launch_filter!(),
                " AND (?3 OR principal=?4 OR json_extract(result,'$.project')=?5)
               AND (?1 IS NULL OR json_extract(result,'$.project')=?1)
               AND (?2 IS NULL OR 'i:' || id > ?2)
             ORDER BY key LIMIT 129"
            ))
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
        let mut interactive = Vec::new();
        let mut last = None;
        while let Some(row) = db!(rows.next()) {
            if interactive.len() == 128 {
                return Ok(LaunchQueueView {
                    interactive,
                    next_after: last,
                });
            }
            last = Some(db!(row.get(0)));
            interactive.push(decode_typed_json(&db!(row.get::<_, String>(1)))?);
        }
        Ok(LaunchQueueView {
            interactive,
            next_after: None,
        })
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
    record_launch_intent_write_result(tx, &view)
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
        "SELECT EXISTS(SELECT 1 FROM writes w WHERE json_type(w.result,'$.queued')='object' AND w.id=?1 AND w.principal=?2 AND w.method=?3)",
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

pub(super) fn queue_usage(conn: &Connection, project: Option<&str>) -> Result<usize> {
    let total: i64 = conn
        .query_row(
            concat!(
                "SELECT COUNT(*) FROM writes WHERE ",
                queued_launch_filter!(),
                " AND (?1 IS NULL OR json_extract(result,'$.project')=?1)"
            ),
            [project],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    Ok(total as usize)
}
