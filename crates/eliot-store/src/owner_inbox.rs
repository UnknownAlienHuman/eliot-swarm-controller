//! Owner decisions over committed Store facts. Health samples never create decisions.

use crate::tasks::enum_text;
use eliot_core::api::{
    OwnerAction, OwnerInboxItem, OwnerInboxKind, OwnerWait, TaskGateState, TaskGateSubject,
    TaskVerdictSubject,
};
use eliot_core::{ErrorCode, GitPathStatus};
use rusqlite::{CachedStatement, Connection, OptionalExtension, ToSql, params};
use serde::Deserialize;
use serde_json::{Value, json};

type Items = Vec<OwnerInboxItem>;

// Task Attempts report silence under their Agent generation and active turn.
pub(super) const TASK_STALLS: &str = "
    SELECT t.id AS task_id, s.wait FROM tasks t
    JOIN task_attempts a ON a.attempt_id=t.current_attempt_id AND a.task_id=t.id AND a.gen=t.gen
    JOIN agents g ON g.attempt_id=a.attempt_id
    JOIN supervisor_waits s ON s.subject='turn-stall:agent:a'||g.id||':'||g.generation||':'||g.active_turn
    WHERE a.status='running'
    UNION ALL
    SELECT c.task_id, s.wait FROM check_runs c
    JOIN tasks t ON t.id=c.task_id AND t.rev=c.rev AND t.gen=c.gen
    JOIN supervisor_waits s ON s.subject='task-check-stall:'||c.id
    WHERE c.status='running'";

// A wait belongs to its Task or Agent until the controller asks the Owner to act.
fn needs_owner(wait: &OwnerWait) -> bool {
    wait.owner_action.is_some()
}

pub(crate) fn project(db: &Connection, now: i64) -> eliot_core::Result<Items> {
    let mut items = Vec::new();
    project_requests(db, now, &mut items, &[])?;
    project_holds(db, now, &mut items, &[])?;
    project_harness_checks(db, now, &mut items, &[])?;
    project_harness_auth(db, now, &mut items, &[])?;
    project_resume_failures(db, now, &mut items, &[])?;
    project_task_owner_waits(db, now, &mut items, None)?;
    project_task_scoped_waits(db, now, &mut items, None)?;
    project_supervisor_waits(db, now, &mut items, None)?;
    project_trigger_waits(db, now, &mut items, None)?;
    project_handoffs(db, now, &mut items, &[])?;
    project_work_not_in_git(db, now, &mut items, &[])?;
    Ok(items)
}

/// Recheck only the subject being decided, in the admission transaction.
pub(crate) fn project_item(
    db: &Connection,
    kind: OwnerInboxKind,
    subject: &str,
    now: i64,
) -> eliot_core::Result<Option<OwnerInboxItem>> {
    use OwnerInboxKind::*;
    let mut items = Vec::new();
    match kind {
        TaskWait => {
            if let Some(task) = subject.strip_prefix("task-control:") {
                return project_task_controls(db, now, task);
            }
            if let Some(task) = subject.strip_prefix("task:") {
                project_task_owner_waits(db, now, &mut items, Some(task))?;
            } else if let Some((kind, key)) = subject.split_once(':')
                && let Some(task) = super::tasks::task_wait_owner_on(db, kind, key)?
            {
                project_task_scoped_waits(db, now, &mut items, Some((&task, Some(subject))))?;
            }
        }
        TriggerWait => project_trigger_waits(db, now, &mut items, Some(subject))?,
        Hold => project_holds(db, now, &mut items, &[&subject])?,
        HarnessCheck => project_harness_checks(db, now, &mut items, &[&subject])?,
        HarnessAuth => project_harness_auth(db, now, &mut items, &[&subject])?,
        Handoff => project_handoffs(db, now, &mut items, &[&subject])?,
        Agent => {
            if let Ok(agent) = eliot_core::parse_agent_id(subject) {
                project_resume_failures(db, now, &mut items, &[&agent])?;
            }
        }
        Stuck if !subject.starts_with("worktree-removal:") => {
            project_supervisor_waits(db, now, &mut items, Some(subject))?
        }
        Stuck | CleanupWorktrees | WorkNotInGit | HarnessRequest => {
            let key = subject.strip_prefix("worktree-removal:").unwrap_or(subject);
            let Some((agent, tail)) = key.split_once(":g") else {
                return Ok(None);
            };
            let (generation, native) = tail.split_once(':').unwrap_or((tail, ""));
            let (Ok(agent), Ok(generation)) =
                (eliot_core::parse_agent_id(agent), generation.parse::<i64>())
            else {
                return Ok(None);
            };
            if kind == HarnessRequest {
                project_requests(db, now, &mut items, &[&agent, &generation, &native])?;
            } else {
                project_work_not_in_git(db, now, &mut items, &[&agent, &generation])?;
            }
        }
        LaunchQueue => return Ok(None),
    }
    Ok(items
        .into_iter()
        .find(|i| i.kind == kind && i.subject == subject))
}

impl crate::Store {
    /// Historical evidence is available on demand, not on each Inbox read.
    pub fn retained_records(&self) -> eliot_core::Result<std::collections::BTreeMap<String, i64>> {
        self.ensure_committed_reads()?;
        let mut stmt = self
            .connection
            .prepare_cached(
                "SELECT 'worktree_closed_repository_absent', count(*) FROM workspaces w
               WHERE w.phase='removed' AND w.agent IS NOT NULL
                 AND json_extract(w.outcome,'$.result.state')='removed'
                 AND json_extract(w.outcome,'$.result.branch_retained')=0
                 AND json_extract(w.outcome,'$.result.directory_absent_before_remove')=1
                 AND json_extract(w.outcome,'$.result.branch_absent_before_remove') IS NULL",
            )
            .map_err(sql_error!())?;
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    pub fn task_decisions(
        &self,
        task_id: &str,
        now: i64,
    ) -> eliot_core::Result<Vec<eliot_core::api::TaskDecisionGroup>> {
        self.ensure_committed_reads()?;
        let mut items = Vec::new();
        project_task_owner_waits(&self.connection, now, &mut items, Some(task_id))?;
        if let Some(controls) = project_task_controls(&self.connection, now, task_id)? {
            // Direct controls stay usable even after snoozing an Inbox revision.
            for item in &mut items {
                item.choices
                    .retain(|choice| !controls.choices.contains(choice));
            }
            items.push(controls);
        }
        project_task_scoped_waits(&self.connection, now, &mut items, Some((task_id, None)))?;
        Ok(items
            .into_iter()
            .filter_map(|item| {
                let key = eliot_core::api::OwnerInboxItemRef {
                    kind: item.kind,
                    subject: item.subject,
                    revision: item.revision,
                };
                let choices: Vec<_> = item
                    .choices
                    .into_iter()
                    .filter(|action| {
                        action.method.starts_with("task.")
                            && !eliot_core::api::discovery::is_read_only(&action.method)
                    })
                    .collect();
                (!choices.is_empty()).then_some(eliot_core::api::TaskDecisionGroup {
                    item: key,
                    choices,
                    detail: item.detail,
                })
            })
            .collect())
    }

    pub fn task_current_wait(&self, task_id: &str) -> eliot_core::Result<Option<OwnerWait>> {
        self.ensure_committed_reads()?;
        let db = &self.connection;
        let mut current = super::task_attempts::owner_inbox_task_waits(db, None, Some(task_id), 1)?
            .pop()
            .map(|row| match task_wait(db, &row) {
                Ok(state) => state.wait,
                Err(error) => unreadable_wait(&error),
            });
        // A check, cleanup or checkpoint can still be pending after the main transition.
        let mut stmt = db!(db.prepare_cached(&format!(
            "SELECT wait FROM ({TASK_STALLS}) WHERE task_id=?1
             UNION ALL
             SELECT json_extract(w.value,'$.value') FROM tasks t, json_each(t.counters,'$.waits') w
             WHERE t.id=?1 AND w.key NOT GLOB 'task-steer:*'
             UNION ALL
             SELECT json_object('reason','checkpoint_sender_identity_unrecorded',
               'next_step','Publication waits until the outcome of checkpoint '||id||' is known.')
             FROM integration_steps WHERE task_id=?1 AND kind='checkpoint_branch'
               AND state IN ('planned','sending','unknown') AND sender_armed=1 AND sender_process IS NULL"
        )));
        let mut rows = db!(stmt.query([task_id]));
        while let Some(row) = db!(rows.next()) {
            let wait: OwnerWait = super::tasks::decode(&db!(row.get::<_, String>(0)))?;
            if let Some(main) = &mut current {
                main.next_step
                    .push_str(&format!("\n{}: {}", wait.reason, wait.next_step));
            } else {
                current = Some(wait);
            }
        }
        Ok(current)
    }
}

fn project_task_controls(
    db: &Connection,
    now: i64,
    task_id: &str,
) -> eliot_core::Result<Option<OwnerInboxItem>> {
    use super::tasks::{
        task_has_open_integration_tx, task_pending_edit_id_tx, task_pending_kind_tx,
    };
    use eliot_core::api::TaskStatus;
    let task = match super::tasks::task_summary(db, task_id) {
        Ok(task) => task,
        Err(error) if error.code == ErrorCode::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if matches!(task.status, TaskStatus::Done | TaskStatus::Cancelled) {
        return Ok(None);
    }
    let args = json!({"task_id": task_id, "expected_rev": task.rev});
    let mut choices = Vec::new();
    let resumable = task.held_reason.as_deref().is_some_and(|reason| {
        reason == "blocked:owner_stop" || eliot_core::TaskBlocker::is_hold(reason)
    });
    let pause_pending = task_pending_kind_tx(db, task_id, "owner_stop")?;
    let resumable = resumable
        || (task
            .held_reason
            .as_deref()
            .is_some_and(eliot_core::TaskExecutionState::publication_verdict)
            && !task_has_open_integration_tx(db, task_id)?);
    if resumable || pause_pending {
        if !resumable || !super::tasks::task_infra_custody_open_on(db, task_id)? {
            choices.push(action("resume_task", "task.resume", args.clone()));
        }
    } else {
        let mut pause = args.clone();
        pause["reason"] = json!("Owner paused the Task in Fluent.");
        choices.push(action("pause_task", "task.stop", pause));
    }
    if !task_pending_kind_tx(db, task_id, "cancel")? {
        let mut cancel = args.clone();
        cancel["reason"] = Value::Null;
        choices.push(action("cancel_task", "task.cancel", cancel));
    }
    let edit_now = matches!(
        task.status,
        TaskStatus::Ready | TaskStatus::Claimed | TaskStatus::Running | TaskStatus::Held
    );
    if (edit_now || task_has_open_integration_tx(db, task_id)?)
        && task_pending_edit_id_tx(db, task_id)?.is_none()
    {
        let mut edit = args;
        edit["goal"] = Value::Null;
        choices.push(action("edit_task_goal", "task.edit", edit));
    }
    Ok(Some(item(
        OwnerInboxKind::TaskWait,
        format!("task-control:{task_id}"),
        format!("{}:{:?}", task.rev, task.status),
        now,
        now,
        "task_controls",
        None,
        choices,
    )))
}

fn project_task_scoped_waits(
    db: &Connection,
    now: i64,
    items: &mut Items,
    scope: Option<(&str, Option<&str>)>,
) -> eliot_core::Result<()> {
    let (predicate, bindings): (_, &[&dyn ToSql]) = match &scope {
        Some((task, Some(subject))) => ("t.id=?1 AND w.key=?2", &[task, subject]),
        Some((task, None)) => ("t.id=?1", &[task]),
        None => ("", &[]),
    };
    let mut statement = projection_query(
        db,
        "SELECT w.key,json_extract(w.value,'$.value'),json_extract(w.value,'$.since'),t.id
         FROM tasks t, json_each(t.counters,'$.waits') w
         WHERE (w.key NOT GLOB 'task-dependency:*' OR t.pending_edit_id IS NOT NULL)",
        predicate,
        bindings,
    )?;
    let mut rows = statement.query(bindings).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let subject: String = row.get(0).map_err(sql_error!())?;
        let raw: String = row.get(1).map_err(sql_error!())?;
        let wait: OwnerWait = super::tasks::decode(&raw)?;
        if !needs_owner(&wait) {
            continue;
        }
        let changed_at: i64 = row.get(2).map_err(sql_error!())?;
        let task: String = row.get(3).map_err(sql_error!())?;
        let mut choices = vec![action("inspect", "task.get", json!({"task_id":task}))];
        let mut binding = raw;
        let mut detail = None;
        if wait.reason == "task_cleanup_dirty_workspace"
            && let Some(attempt) = subject.strip_prefix("task-cleanup:")
        {
            let path:Option<String>=db.query_row(
                "SELECT w.worktree_path FROM task_attempts a JOIN workspaces w ON w.id=a.workspace_id
                 WHERE a.task_id=?1 AND a.attempt_id=?2 AND w.phase='ready'",
                params![task,attempt],|r|r.get(0)).optional().map_err(sql_error!())?;
            if let Some(path) = path {
                let scope = crate::task_attempts::task_start_scope_on(db, attempt)?;
                detail = Some(format!("Uncommitted changes: {path}"));
                choices = worktree_choices(
                    action(
                        "discard",
                        "task.workspace.discard",
                        json!({"task_id":task,"scope":scope}),
                    ),
                    &path,
                );
            }
        }
        if wait.reason == "task_cleanup_gate"
            && let Some(workspace) = subject.strip_prefix("task-cleanup:")
            && let Some(gate) =
                super::task_integration::task_cleanup_gate_on(db, &task, Some(workspace))?
            && gate.state == TaskGateState::Open
            && let TaskGateSubject::Cleanup {
                archive_ref,
                archive_oid,
                ..
            } = &gate.subject
        {
            binding = json!([binding, gate.id]).to_string();
            detail = Some(match archive_ref {
                Some(reference) => {
                    format!("Workspace {workspace}\nArchive {reference} at {archive_oid}")
                }
                None => {
                    format!("Workspace {workspace}\nCommit {archive_oid} is already preserved.")
                }
            });
            choices[0] = action(
                "inspect",
                "task.gate.get",
                json!({"task_id":task,"workspace_id":workspace}),
            );
            let mut args = json!({"task_id":task,"expected_rev":gate.rev,"gate_id":gate.id});
            choices.push(action("approve_removal", "task.gate.decide", args.clone()));
            args["reject"] = json!("Keep the Task branch.");
            choices.push(action("keep_workspace", "task.gate.decide", args));
        }
        if wait.reason == "gate:dependency"
            && let Some(gate) = super::tasks::dependency_task_gate_on(db, &task)?
        {
            append_task_gate_choices(&mut choices, &gate);
        }
        let mut entry = item(
            OwnerInboxKind::TaskWait,
            subject,
            binding,
            now,
            changed_at,
            &wait.reason,
            None,
            choices,
        );
        entry.detail = detail;
        apply_owner_wait(&mut entry, wait);
        items.push(entry);
    }
    Ok(())
}

fn project_supervisor_waits(
    db: &Connection,
    now: i64,
    items: &mut Items,
    exact: Option<&str>,
) -> eliot_core::Result<()> {
    let mut statement = db
        .prepare_cached(
            "SELECT subject,updated_at,wait FROM supervisor_waits
         WHERE (?1 IS NULL OR subject=?1)
           AND (subject GLOB 'runtime-journal:*' OR subject GLOB 'runtime-adoption:*'
                OR subject GLOB 'handoff:agent:*' OR subject GLOB 'disk-reserve:*'
                OR subject GLOB 'store-writer:*' OR subject GLOB 'daemon-restart:*')
         UNION ALL
         SELECT 'git:retention:'||json_extract(body,'$.op_id'),min(coalesce(json_extract(body,'$.wait_since'),json_extract(body,'$.created_at'),0)),json_extract(body,'$.wait')
         FROM git_resources WHERE json_valid(body) AND cleanup_state<>'removed'
           AND json_type(body,'$.wait.owner_action')='text' AND json_type(body,'$.op_id')='text'
           AND (?1 IS NULL OR 'git:retention:'||json_extract(body,'$.op_id')=?1)
         GROUP BY json_extract(body,'$.op_id')",
        )
        .map_err(sql_error!())?;
    let mut rows = statement.query([exact]).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let subject: String = row.get(0).map_err(sql_error!())?;
        let admitted = row.get(1).map_err(sql_error!())?;
        let raw: String = row.get(2).map_err(sql_error!())?;
        let wait: OwnerWait = serde_json::from_str(&raw)
            .map_err(|_| crate::Error::new(ErrorCode::Corrupt, "Owner wait state is invalid"))?;
        if !needs_owner(&wait) {
            continue;
        }
        let actions = match subject.split(':').collect::<Vec<_>>().as_slice() {
            ["handoff", "agent", agent_id, generation] => {
                let generation = generation.parse::<i64>().map_err(|_| {
                    crate::Error::new(ErrorCode::Corrupt, "Handoff wait generation is invalid")
                })?;
                let Some(agent) = crate::load_agent_by_num(db, crate::parse_agent_id(agent_id)?)?
                    .filter(|agent| agent.generation == generation && !agent.archived)
                else {
                    continue;
                };
                let mut actions = vec![action("inspect", "agent.get", json!({"id": agent_id}))];
                if super::switch::handoff_resume_refusal(db, &agent)?.is_none() {
                    actions.push(action(
                        "resume",
                        "command.submit",
                        json!({"verb": "resume", "target": agent_id,
                               "expected_generation": generation, "args": {}}),
                    ));
                }
                actions
            }
            [_, "agent", agent_id, _] => {
                vec![action("inspect", "agent.get", json!({"id": agent_id}))]
            }
            [_, "task", task_id, _, _] => {
                vec![action("inspect", "task.get", json!({"task_id": task_id}))]
            }
            _ => Vec::new(),
        };
        let mut entry = item(
            OwnerInboxKind::Stuck,
            subject,
            format!("{admitted}:{raw}"),
            now,
            admitted,
            &wait.reason,
            None,
            actions,
        );
        apply_owner_wait(&mut entry, wait);
        items.push(entry);
    }
    Ok(())
}

fn apply_owner_wait(item: &mut OwnerInboxItem, wait: OwnerWait) {
    item.wait = Some(wait);
    item.blocks_work = true;
}

fn projection_query<'a>(
    db: &'a Connection,
    sql: &str,
    predicate: &str,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<CachedStatement<'a>> {
    if bindings.is_empty() {
        db.prepare_cached(sql)
    } else {
        db.prepare_cached(&format!("{sql} AND {predicate}"))
    }
    .map_err(sql_error!())
}

fn project_requests(
    db: &Connection,
    now: i64,
    items: &mut Items,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(db,
        "SELECT r.agent,r.generation,r.request_id,r.turn_id,r.kind,r.details,
                COALESCE((SELECT MIN(e.ts) FROM events e WHERE e.agent=r.agent
                  AND e.generation=r.generation AND e.kind='request.opened'
                  AND e.kind IN ('request.opened','request.resolved','request.closed')
                  AND json_extract(e.data,'$.request_id')=r.request_id),a.updated_at),
                COALESCE((SELECT MAX(e.seq) FROM events e WHERE e.agent=r.agent
                  AND e.generation=r.generation AND e.kind IN ('request.opened','request.resolved','request.closed')
                  AND json_extract(e.data,'$.request_id')=r.request_id),0)
         -- The request table stays outside: scanning every visible Agent
         -- to find no open request costs the whole fleet on each read.
         FROM pending_requests r CROSS JOIN agents a ON a.id=r.agent AND a.generation=r.generation
         WHERE r.state='pending' AND a.archived=0
           AND a.state NOT IN ('stopped','failed','lost')
           AND json_type(a.profile_snapshot, '$._harness_check') IS NULL
           AND NOT EXISTS (SELECT 1 FROM agent_successors s
             WHERE s.agent=r.agent AND s.generation=r.generation)", "r.agent=?1 AND r.generation=?2 AND r.request_id=?3", bindings)?;
    let mut rows = db!(stmt.query(bindings));
    while let Some(row) = db!(rows.next()) {
        let agent: i64 = db!(row.get(0));
        let generation: i64 = db!(row.get(1));
        let request: String = db!(row.get(2));
        let turn: String = db!(row.get(3));
        let kind: String = db!(row.get(4));
        let raw_details: String = db!(row.get(5));
        let since: i64 = db!(row.get(6));
        let event_seq: i64 = db!(row.get(7));
        let details: Value = serde_json::from_str(&raw_details).map_err(|e| {
            crate::Error::new(ErrorCode::Corrupt, format!("invalid request details: {e}"))
        })?;
        let subject = format!("a{agent}:g{generation}:{request}");
        let choices = request_choices(agent, generation, &request, &turn, &kind, &details);
        let mut projected = item(
            OwnerInboxKind::HarnessRequest,
            subject,
            format!("event:{event_seq}"),
            now,
            since,
            if kind == "question" {
                "Answer the Agent’s question."
            } else {
                "Approve or deny the Agent’s request."
            },
            None,
            choices,
        );
        projected.detail = if kind == "question" {
            details["questions"].as_array().map(|questions| {
                questions
                    .iter()
                    .map(|q| {
                        let prompt = q["prompt"]
                            .as_str()
                            .or(q["title"].as_str())
                            .unwrap_or("Answer this question");
                        format!("{}: {prompt}", q["id"].as_str().unwrap_or("?"))
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            })
        } else {
            let summary = details["summary"]
                .as_str()
                .unwrap_or("Approve or deny this request.");
            Some(match offered_scopes_detail(&details) {
                Some(scopes) => format!("{summary}\n{scopes}"),
                None => summary.to_owned(),
            })
        };
        items.push(projected);
    }
    Ok(())
}

/// Owner-facing offered choices with scopes for an approval request, so a
/// bare-verb refusal ("name choice_id") is actionable: the owner sees each
/// choice id with its scope. Bounded to a short list with truncated fields.
fn offered_scopes_detail(details: &Value) -> Option<String> {
    const LISTED: usize = 8;
    let choices = details.get("choices")?.as_array()?;
    if choices.is_empty() {
        return None;
    }
    let mut parts = Vec::new();
    for choice in choices.iter().take(LISTED) {
        let decision = choice
            .get("decision")
            .and_then(Value::as_str)
            .unwrap_or("?");
        let label = choice.get("label").and_then(Value::as_str).unwrap_or("?");
        let id = choice.get("id").and_then(Value::as_str).unwrap_or("?");
        let scope = choice
            .get("scope")
            .and_then(Value::as_str)
            .unwrap_or("unspecified");
        parts.push(format!(
            "{} {} [{}] ({})",
            truncate_chars(decision, 12),
            truncate_chars(label, 60),
            truncate_chars(id, 64),
            truncate_chars(scope, 16)
        ));
    }
    let mut detail = format!("Offered: {}", parts.join("; "));
    if choices.len() > LISTED {
        detail.push_str(&format!("; and {} more", choices.len() - LISTED));
    }
    Some(detail)
}

fn truncate_chars(text: &str, max: usize) -> String {
    text.chars().take(max).collect()
}

fn request_choices(
    agent: i64,
    generation: i64,
    request: &str,
    turn: &str,
    kind: &str,
    details: &Value,
) -> Vec<OwnerAction> {
    let verbs: &[&str] = match kind {
        "permission" | "approval" => &["approve", "deny"],
        "question" => {
            let secret = details
                .get("questions")
                .and_then(Value::as_array)
                .is_some_and(|questions| {
                    questions.iter().any(|question| {
                        question.get("is_secret").and_then(Value::as_bool) == Some(true)
                    })
                });
            if secret {
                &["deny"]
            } else {
                &["answer", "deny"]
            }
        }
        _ => &["deny"],
    };
    verbs
        .iter()
        .map(|verb| {
            let args = match *verb {
                "answer" => json!({"answers": null}),
                "approve" | "deny" => json!({"choice_id":null,"feedback":null}),
                _ => json!({}),
            };
            action(
                verb,
                "command.submit",
                json!({
                    "verb":verb, "target":format!("a{agent}"), "expected_generation":generation,
                    "expected_turn_id":turn, "request_id":request, "args":args
                }),
            )
        })
        .collect()
}

fn project_handoffs(
    db: &Connection,
    now: i64,
    items: &mut Items,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT e.seq, e.ts, a.id, a.generation, json_extract(e.data,'$.message'),
                json_extract(e.data,'$.reason'),
                a.harness, a.profile,
                CASE WHEN json_type(a.profile_snapshot,'$.account') = 'text'
                    THEN json_extract(a.profile_snapshot,'$.account') END,
                json_extract(e.data,'$.switch_command')
         FROM events e INDEXED BY events_kind
         JOIN agents a ON a.id = e.agent AND a.generation = e.generation
         WHERE e.kind = 'handoff.waiting' AND a.archived = 0 AND a.task_id IS NULL
           AND json_extract(e.data,'$.resume_blocker') IS NULL
           AND NOT EXISTS(SELECT 1 FROM agent_successors s WHERE s.agent = a.id)
           AND ((json_extract(e.data,'$.withheld_routes_blocked') = 1 AND a.state IN ('idle','lost','failed','stopped'))
                OR (a.state IN ('idle','stopped','lost','failed') AND EXISTS (
                    SELECT 1 FROM commands sw WHERE sw.id=json_extract(e.data,'$.switch_command')
                      AND sw.method='swarm.switch' AND sw.state IN ('rejected','failed','interrupted')
                      AND json_extract(sw.args,'$.from')='a' || a.id
                      AND json_extract(sw.args,'$.from_generation')=a.generation))
                OR (json_extract(e.data,'$.reason') = 'session_lost' AND a.state IN ('lost','failed'))
                OR (json_extract(e.data,'$.reason') = 'provider_hold' AND a.state = 'idle')
                OR (json_extract(e.data,'$.reason') = 'provider_response_withheld'
                    AND a.state IN ('idle','lost','failed')
                    AND EXISTS(SELECT 1 FROM events withheld INDEXED BY events_agent
                        WHERE withheld.agent = e.agent AND withheld.generation = e.generation
                          AND withheld.kind = 'provider.response_withheld'
                          AND json_type(withheld.data,'$.turn_id') = 'text'
                          AND json_extract(withheld.data,'$.turn_id') <> ''
                          AND json_type(withheld.data,'$.task_command') = 'text'
                          AND json_extract(withheld.data,'$.task_command') <> ''
                           AND withheld.seq < e.seq))
                OR (json_extract(e.data,'$.reason') = 'cyber_policy'
                     AND e.source = 'daemon' AND a.state IN ('idle','lost','failed','stopped')))
           AND NOT EXISTS(SELECT 1 FROM events newer INDEXED BY events_agent
               WHERE newer.agent = a.id AND newer.generation = a.generation AND newer.seq > e.seq
                 AND newer.kind IN ('handoff.waiting','handoff.queued','handoff.settled'))
           AND NOT (
             json_extract(e.data,'$.reason') = 'session_lost'
             AND json_extract(e.data,'$.waiting_turn') IS NULL
             AND a.generation = 1 AND a.state = 'failed'
             AND EXISTS(SELECT 1 FROM commands launch WHERE launch.target=a.id
               AND launch.generation=a.generation AND launch.verb='launch' AND launch.state='failed'
               AND json_extract(launch.outcome,'$.unspawned_start') = 1
               AND launch.updated_at <= e.ts)
             AND NOT EXISTS(SELECT 1 FROM turns t WHERE t.agent=a.id AND t.generation=a.generation)
             AND NOT EXISTS(SELECT 1 FROM commands c WHERE c.target=a.id AND c.generation=a.generation
               AND c.verb='send' AND NOT (c.state='cancelled'
                 AND COALESCE(json_extract(c.outcome,'$.reason') = 'launch_failed', 0)))
             AND NOT EXISTS(SELECT 1 FROM goals g WHERE g.agent=a.id AND g.generation=a.generation
               AND json_extract(g.state,'$.status') IN ('active','blocked'))
           )
           AND NOT (
             EXISTS(SELECT 1 FROM turns t WHERE t.agent=a.id AND t.generation=a.generation
               AND t.turn_id=json_extract(e.data,'$.waiting_turn') AND t.state='completed')
             AND NOT EXISTS(SELECT 1 FROM turns t WHERE t.agent=a.id AND t.generation=a.generation
               AND t.state = 'running')
             AND NOT EXISTS(SELECT 1 FROM commands c WHERE c.target=a.id AND c.generation=a.generation
               AND c.verb='send' AND c.state IN ('accepted','queued','dispatched'))
             AND NOT EXISTS(SELECT 1 FROM goals g WHERE g.agent=a.id AND g.generation=a.generation
               AND json_extract(g.state,'$.status') IN ('active','blocked'))
           )
           AND ((json_extract(e.data,'$.reason') NOT IN ('provider_response_withheld','cyber_policy')
                    AND json_extract(e.data,'$.switch_command') IS NULL)
                OR (NOT EXISTS(SELECT 1 FROM events newer_success INDEXED BY events_agent
                        WHERE newer_success.agent = a.id AND newer_success.generation = a.generation
                          AND newer_success.seq > e.seq
                          AND newer_success.kind = 'provider.failover_settled'
                          AND json_extract(newer_success.data,'$.state') = 'applied')
                    AND NOT EXISTS(SELECT 1 FROM events newer_turn INDEXED BY events_agent
                        WHERE newer_turn.agent = a.id AND newer_turn.generation = a.generation
                          AND newer_turn.seq > e.seq
                          AND newer_turn.kind IN ('turn.started','turn.completed'))))",
        "'waiting:a' || a.id || ':g' || a.generation = ?1",
        bindings,
    )?;
    let mut rows = db!(stmt.query(bindings));
    while let Some(row) = db!(rows.next()) {
        let seq: i64 = db!(row.get(0));
        let since: i64 = db!(row.get(1));
        let agent: i64 = db!(row.get(2));
        let generation: i64 = db!(row.get(3));
        let message: String = db!(row.get(4));
        let reason: String = db!(row.get(5));
        let harness: String = db!(row.get(6));
        let profile: String = db!(row.get(7));
        let account: Option<String> = db!(row.get(8));
        let switch: Option<String> = db!(row.get(9));
        if reason == "provider_hold" && switch.is_none() {
            let Some(agent) = crate::load_agent_by_num(db, agent)? else {
                continue;
            };
            if super::provider_holds::handoff_provider_holds(db, &agent)?.is_empty() {
                continue;
            }
        }
        let inspect = action("inspect", "agent.get", json!({"id":format!("a{agent}")}));
        let review = action(
            "review_profiles",
            "settings.read",
            json!({"sections":["profiles","routing"]}),
        );
        let mut projected = item(
            OwnerInboxKind::Handoff,
            format!("waiting:a{agent}:g{generation}"),
            format!("event:{seq}"),
            now,
            since,
            &message,
            None,
            vec![inspect, review],
        );
        projected.blocks_work = true;
        projected.instructions = Some(format!(
            "Choose an available profile in Settings > Routing, then switch a{agent} to it."
        ));
        projected.group = Some(eliot_core::api::OwnerInboxGroup {
            id: format!(
                "routing:{}",
                eliot_core::api::sha256_hex(
                    json!([reason, harness, profile, account, message])
                        .to_string()
                        .as_bytes(),
                )
            ),
            affected: 1,
        });
        items.push(projected);
    }
    Ok(())
}

#[derive(Deserialize)]
struct Observation {
    head: String,
    dirty_digest: Option<String>,
    dirty: Vec<GitPathStatus>,
}

pub(crate) struct MissingWorkObservation {
    pub seq: i64,
    pub dirty: Vec<GitPathStatus>,
    pub(super) head: String,
    pub(super) digest: Option<String>,
}

impl MissingWorkObservation {
    pub fn supports_reconciliation(&self) -> bool {
        self.digest.is_some()
            && !self.dirty.is_empty()
            && self.dirty.iter().all(|entry| {
                entry.original_path.is_none() && matches!(entry.status.as_str(), ".M" | ".D" | "??")
            })
    }
}

pub(crate) fn recorded_missing_work(
    db: &Connection,
    agent: i64,
    generation: i64,
    workspace: &str,
    outcome: &Value,
) -> eliot_core::Result<Option<MissingWorkObservation>> {
    let marker = &outcome["last_available_git_observation"];
    let Some(observed_at) = marker["observed_at"].as_i64() else {
        return Ok(None);
    };
    let event: Option<(i64, String)> = db
        .query_row(
            "SELECT seq, data FROM events INDEXED BY project_overview_git
             WHERE kind = 'git.changed' AND agent = ?1 AND generation = ?2
               AND ts = ?3 AND source = 'git'
               AND json_extract(data, '$.workspace') = ?4
               AND json_extract(data, '$.complete') = 1
             ORDER BY seq DESC LIMIT 1",
            params![agent, generation, observed_at, workspace],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((seq, data)) = event else {
        return Ok(None);
    };
    let Ok(observation) = serde_json::from_str::<Observation>(&data) else {
        return Ok(None);
    };
    if marker["head"].as_str() != Some(&observation.head)
        || marker["dirty_digest"].as_str() != observation.dirty_digest.as_deref()
        || marker["dirty_path_count"].as_u64() != Some(observation.dirty.len() as u64)
    {
        return Ok(None);
    }
    Ok(Some(MissingWorkObservation {
        seq,
        dirty: observation.dirty,
        head: observation.head,
        digest: observation.dirty_digest,
    }))
}

/// Work that a lost session or a removed directory could still cost.
fn project_work_not_in_git(
    db: &Connection,
    now: i64,
    items: &mut Items,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT a.id, json_extract(c.value,'$.generation'), json_extract(c.value,'$.state'),
                json_extract(c.value,'$.at'), json_extract(c.value,'$.error'),
                w.requested_branch, json_extract(c.value,'$.paths'), a.workspace
         FROM agents a JOIN json_each(a.legacy_work,'$.checkpoints') c
           ON json_extract(c.value,'$.generation')=a.generation
         LEFT JOIN workspaces w ON w.agent = a.id
             AND w.target_generation = json_extract(c.value,'$.generation')
         WHERE a.archived = 0
           AND (json_extract(c.value,'$.state') = 'failed'
                OR (json_extract(c.value,'$.state') = 'snapshot' AND a.state IN ('stopped','lost','failed')))
           AND NOT EXISTS(SELECT 1 FROM events x INDEXED BY events_generation_custody
               WHERE x.kind = 'agent.handed_off' AND x.agent = a.id
                 AND x.generation = json_extract(c.value,'$.generation'))",
        "a.id = ?1 AND json_extract(c.value,'$.generation') = ?2",
        bindings,
    )?;
    let mut rows = db!(stmt.query(bindings));
    while let Some(row) = db!(rows.next()) {
        let agent: i64 = db!(row.get(0));
        let generation: i64 = db!(row.get(1));
        let state: String = db!(row.get(2));
        let since: i64 = db!(row.get(3));
        let error: Option<String> = db!(row.get(4));
        let branch: Option<String> = db!(row.get(5));
        let paths: String = db!(row.get(6));
        let workspace: String = db!(row.get(7));
        let reason = if state == "failed" {
            "checkpoint_failed"
        } else {
            "ended_with_uncommitted_work"
        };
        let mut checkpoint = item(
            OwnerInboxKind::WorkNotInGit,
            format!("a{agent}:g{generation}:checkpoint"),
            format!("{state}:{since}"),
            now,
            since,
            reason,
            None,
            vec![action(
                "inspect",
                "agent.get",
                json!({"id": format!("a{agent}")}),
            )],
        );
        checkpoint.detail = error;
        let paths = super::decode_json(&paths)?;
        let paths = paths
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>();
        checkpoint.instructions = Some(format!(
            "Inspect the checkpoint for {}. Recorded paths are {}.",
            branch.as_deref().unwrap_or(&workspace),
            if paths.is_empty() {
                "unavailable".into()
            } else {
                paths.join(", ")
            }
        ));
        items.push(checkpoint);
    }
    project_worktree_receipts(db, now, items, bindings)
}

fn worktree_choices(mut discard: OwnerAction, path: &str) -> Vec<OwnerAction> {
    discard.confirmation = Some(format!("Discard all uncommitted changes in {path}?"));
    vec![action("keep", "snooze", json!({})), discard]
}

fn project_worktree_receipts(
    db: &Connection,
    now: i64,
    items: &mut Items,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT w.agent, w.target_generation, w.updated_at, w.repo_path, w.worktree_path,
                w.requested_branch, json_extract(c.value,'$.checkpoint_ref'), w.outcome, c.value IS NULL,
                CASE WHEN w.phase<>'removed' THEN w.start_command_id END, dirty.seq
         FROM workspaces w JOIN agents a ON a.id = w.agent
         LEFT JOIN events dirty ON dirty.seq=(
             SELECT e.seq FROM events e INDEXED BY project_overview_git
             WHERE w.phase='ready' AND a.task_id IS NULL AND a.archived=0
               AND a.state IN ('stopped','failed','lost') AND a.generation=w.target_generation
               AND e.kind='git.changed' AND e.source='git' AND e.agent=w.agent AND e.generation=w.target_generation
               AND json_extract(e.data,'$.workspace')=w.worktree_path AND json_extract(e.data,'$.complete')=1
               AND NOT EXISTS(SELECT 1 FROM agent_successors s WHERE s.agent=a.id)
             ORDER BY e.seq DESC LIMIT 1)
         LEFT JOIN json_each(a.legacy_work,'$.checkpoints') c
             ON json_extract(c.value,'$.generation') = w.target_generation
         WHERE ((json_array_length(dirty.data,'$.dirty')>0 AND c.value IS NULL
                  AND json_extract(w.outcome,'$.stage') IS NOT 'removal')
            OR (w.phase = 'removed' AND a.archived = 0
           AND json_extract(w.outcome,'$.result.directory_absent_before_remove') = 1
           AND (json_extract(c.value,'$.state') = 'snapshot'
                OR (json_extract(w.outcome,'$.last_available_git_observation.dirty') = 1
                    AND (json_extract(w.outcome,'$.work_in_git.observation_seq') IS NULL
                         OR json_extract(w.outcome,'$.work_in_git.dirty_digest') IS NOT
                            json_extract(w.outcome,'$.last_available_git_observation.dirty_digest')
                         OR json_extract(w.outcome,'$.work_in_git.head') IS NOT
                            json_extract(w.outcome,'$.last_available_git_observation.head')))))
            OR (w.phase IN ('ready','unknown') AND json_valid(w.outcome)
                AND json_extract(w.outcome,'$.stage') = 'removal'
                AND json_extract(w.outcome,'$.result.state') IN ('failed','unknown')))",
        "w.agent = ?1 AND w.target_generation = ?2",
        bindings,
    )?;
    let mut rows = db!(stmt.query(bindings));
    while let Some(row) = db!(rows.next()) {
        let agent: i64 = db!(row.get(0));
        let generation: i64 = db!(row.get(1));
        let since: i64 = db!(row.get(2));
        let repo: String = db!(row.get(3));
        let worktree: String = db!(row.get(4));
        let branch: String = db!(row.get(5));
        let checkpoint: Option<String> = db!(row.get(6));
        let outcome: Option<String> = db!(row.get(7));
        let no_checkpoint: bool = db!(row.get(8));
        let failed_start: Option<String> = db!(row.get(9));
        let outcome = outcome
            .as_deref()
            .map(super::decode_json)
            .transpose()?
            .unwrap_or_default();
        let dirty: Option<i64> = db!(row.get(10));
        if let Some(start) = failed_start {
            if dirty.is_some() && outcome["stage"] != "removal"
                || outcome["result"]["code"] == "dirty"
            {
                let target = format!("a{agent}");
                let save = action(
                    "save_and_remove",
                    "command.submit",
                    json!({
                        "verb":"worktree.remove","target":target,"expected_generation":generation,"args":{}
                    }),
                );
                let mut held = item(
                    OwnerInboxKind::CleanupWorktrees,
                    format!("{target}:g{generation}"),
                    json!([outcome["command_id"].as_str().unwrap_or(&start), dirty]).to_string(),
                    now,
                    since,
                    "dirty_workspace",
                    None,
                    vec![action("keep", "snooze", json!({})), save],
                );
                held.detail = Some(format!(
                    "Uncommitted changes: {worktree}. Keep this folder or save the changes on {branch} and remove the folder."
                ));
                items.push(held);
                continue;
            }
            let Some(id) = outcome["command_id"].as_str() else {
                continue;
            };
            if outcome["result"]["code"] == "busy" {
                continue;
            }
            let mut blocked = item(
                OwnerInboxKind::Stuck,
                format!("worktree-removal:a{agent}:g{generation}"),
                format!("{id}:{since}"),
                now,
                since,
                "prior_cleanup_attempt",
                None,
                vec![action("inspect", "command.get", json!({"id": id}))],
            );
            let result = &outcome["result"];
            let cause = result["message"]
                .as_str()
                .or_else(|| result["code"].as_str())
                .unwrap_or("Cleanup failed");
            blocked.detail = Some(format!("{branch}: {cause}"));
            blocked.instructions = Some(format!(
                "Run swarm cmd show {id} to inspect the failed cleanup."
            ));
            blocked.blocks_work = true;
            items.push(blocked);
            continue;
        }
        let observed = recorded_missing_work(db, agent, generation, &worktree, &outcome)?;
        let agent = format!("a{agent}");
        let mut choices = vec![action("inspect", "agent.get", json!({"id": &agent}))];
        if let Some(observed) = &observed
            && no_checkpoint
            && observed.supports_reconciliation()
        {
            choices.push(action(
                "verify_commit",
                "workspace.verify_work_commit",
                json!({
                    "agent": &agent,
                    "generation": generation,
                    "observation_seq": observed.seq,
                    "retained_ref": null,
                    "commit": null
                }),
            ));
        }
        let mut missing = item(
            OwnerInboxKind::WorkNotInGit,
            format!("{agent}:g{generation}:worktree"),
            format!("removed:{since}"),
            now,
            since,
            "worktree_missing_with_uncommitted_work",
            None,
            choices,
        );
        let paths = observed.as_ref().map(|observation| {
            observation
                .dirty
                .iter()
                .map(|entry| entry.path.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        });
        missing.instructions = Some(if let Some(checkpoint) = checkpoint.as_deref() {
            format!(
                "Inspect the original checkout for {branch} at {} and resolve its Git common directory. The registered checkpoint ref {checkpoint} remains available for readback. Recover the recorded paths manually from retained history or a worktree backup. Recorded paths are {}.",
                eliot_core::display_path(&repo),
                paths.as_deref().unwrap_or("unavailable")
            )
        } else {
            format!(
                "Inspect the original checkout for {branch} at {} and resolve its Git common directory. Recover the listed paths from retained history or a worktree backup. Recorded paths are {}.",
                eliot_core::display_path(&repo),
                paths.as_deref().unwrap_or("unavailable")
            )
        });
        items.push(missing);
    }
    Ok(())
}

fn project_holds(
    db: &Connection,
    now: i64,
    items: &mut Items,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    // The harness login already has an Inbox action. Otherwise offer one per maker.
    let mut stmt = projection_query(db,
        "SELECT scope,kind,source,retry_at,updated_at FROM provider_holds h
         WHERE kind='auth' AND NOT EXISTS(SELECT 1 FROM harness_auth WHERE resolved=0 AND harness=json_extract(h.source,'$.harness'))
            AND scope=(SELECT min(scope) FROM provider_holds other WHERE other.kind='auth'
                AND json_extract(other.source,'$.harness') IS json_extract(h.source,'$.harness'))",
        "h.scope=?1", bindings)?;
    let mut rows = db!(stmt.query(bindings));
    while let Some(row) = db!(rows.next()) {
        let hold = super::provider_holds::read_hold(row)?;
        let mut choices = vec![
            action("inspect", "provider.holds", json!({})),
            action(
                "clear_hold",
                "provider.clear_hold",
                json!({"scope":hold.scope}),
            ),
        ];
        let mut next_step = "Sign in to the provider.".to_owned();
        if let Some(source) = hold.source {
            next_step = format!("Sign in to {}.", source.harness);
            if eliot_core::api::HarnessCapabilities::supports_login(&source.harness) {
                choices.push(action(
                    "sign_in_provider",
                    "auth.login",
                    json!({"harness":source.harness,"revision":null}),
                ));
            }
        }
        let mut projected = item(
            OwnerInboxKind::Hold,
            hold.scope,
            hold.updated_at.to_string(),
            now,
            hold.updated_at,
            hold.kind.as_str(),
            None,
            choices,
        );
        apply_owner_wait(
            &mut projected,
            OwnerWait {
                reason: hold.kind.as_str().into(),
                next_step: next_step.clone(),
                next_at_ms: None,
                owner_action: Some(next_step),
            },
        );
        items.push(projected);
    }
    Ok(())
}

pub(super) fn project_harness_auth(
    db: &Connection,
    now: i64,
    items: &mut Items,
    keys: &[&dyn rusqlite::ToSql],
) -> eliot_core::Result<()> {
    let mut statement = db.prepare_cached(if keys.is_empty() {
        "SELECT harness, revision, phase, first_seen, signed_out, recovered FROM harness_auth WHERE resolved=0"
    } else {
        "SELECT harness, revision, phase, first_seen, signed_out, recovered FROM harness_auth WHERE resolved=0 AND harness=?1"
    }).map_err(sql_error!())?;
    let mut rows = statement.query(keys).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let harness: String = row.get(0).map_err(sql_error!())?;
        let revision: String = row.get(1).map_err(sql_error!())?;
        let phase: String = row.get(2).map_err(sql_error!())?;
        let first_seen: i64 = row.get(3).map_err(sql_error!())?;
        let signed_out: bool = row.get(4).map_err(sql_error!())?;
        let recovered: bool = row.get(5).map_err(sql_error!())?;
        let detail = match phase.as_str() {
            _ if !eliot_core::api::HarnessCapabilities::supports_login(&harness) => {
                "Use the harness’s own sign-in to restore access."
            }
            "open" => "The sign-in window is open. Complete sign-in with the vendor.",
            "queued" if recovered => "A sign-in claim expired. Swarm queued it again.",
            "queued" => {
                "This provider needs sign-in before it can run work. Choose Sign in on the desktop and finish signing in."
            }
            "claimed" => "Swarm is waiting for the desktop to confirm the sign-in window.",
            "unknown" => {
                "Swarm could not confirm whether the sign-in window opened. Complete sign-in with the vendor to clear this item."
            }
            "closed" if recovered => "The previous sign-in console process exited.",
            "closed" => "The sign-in window closed. Swarm is checking the vendor sign-in status.",
            "failed" => "The desktop could not open the vendor sign-in window.",
            _ => "This installation has no supported interactive vendor sign-in command.",
        };
        let choices = (eliot_core::api::HarnessCapabilities::supports_login(&harness)
            && !matches!(phase.as_str(), "unsupported" | "unknown"))
        .then(|| OwnerAction {
            choice: "sign_in".to_owned(),
            method: "auth.login".to_owned(),
            args: json!({"harness": harness, "revision": revision}),
            confirmation: None,
        })
        .into_iter()
        .collect();
        items.push(OwnerInboxItem {
            kind: OwnerInboxKind::HarnessAuth,
            subject: harness,
            revision,
            age_ms: now.saturating_sub(first_seen),
            reason: if phase == "unknown" {
                "auth_attempt_unknown"
            } else if signed_out {
                "auth_required"
            } else {
                "auth_requested"
            }
            .to_owned(),
            detail: Some(detail.to_owned()),
            recommended: None,
            choices,
            instructions: None,
            envelope: None,
            wait: None,
            group: None,
            blocks_work: false,
            outcome_unknown: phase == "unknown",
        });
    }
    Ok(())
}

/// One confirmed failure per blocked harness. A pending newer check keeps
/// the last confirmed failure visible until a pass restores routing.
fn project_harness_checks(
    db: &Connection,
    now: i64,
    items: &mut Items,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        "SELECT h.harness,
                COALESCE(f.checked_version, h.checked_version),
                COALESCE(f.checked_at, h.checked_at),
                COALESCE(f.check_profile, h.check_profile, ''),
                COALESCE(f.failure_step, h.failure_step),
                COALESCE(f.failure_error, h.failure_error)
         FROM harness_checks h
         LEFT JOIN harness_check_history f
           ON h.outcome <> 'failed' AND f.harness=h.harness AND f.version_key=(
               SELECT old.version_key FROM harness_check_history old
               WHERE old.harness=h.harness AND old.outcome='failed'
               ORDER BY old.checked_at DESC, old.version_key LIMIT 1
           )
         WHERE h.automatic_blocked=1 AND NOT EXISTS(SELECT 1 FROM harness_auth a WHERE a.harness=h.harness AND a.resolved=0)
           AND (h.outcome='failed' OR f.version_key IS NOT NULL)",
        "('harness:' || h.harness)=?1",
        bindings,
    )?;
    let mut rows = db!(stmt.query(bindings));
    while let Some(row) = db!(rows.next()) {
        let harness: String = db!(row.get(0));
        let checked: String = db!(row.get(1));
        let checked_at: i64 = db!(row.get(2));
        let profile: String = db!(row.get(3));
        let step: String = db!(row.get(4));
        let error: String = db!(row.get(5));
        items.push(item(
            OwnerInboxKind::HarnessCheck,
            format!("harness:{harness}"),
            format!("checked:{checked}:profile:{profile}:step:{step}"),
            now,
            checked_at,
            &format!("harness {harness} {checked} self-check failed at {step}: {error}. Fix the installation and run the check again."),
            None,
            Vec::new(),
        ));
    }
    Ok(())
}

/// Only unfinished work needs the Owner after a failed Resume.
fn project_resume_failures(
    db: &Connection,
    now: i64,
    items: &mut Items,
    bindings: &[&dyn ToSql],
) -> eliot_core::Result<()> {
    let mut stmt = projection_query(
        db,
        concat!(
            "SELECT a.id,a.generation,c.id,c.updated_at,
             a.state <> 'stopped' AND length(trim(a.native_scope)) > 0
               AND length(trim(a.native_ref)) > 0 AND a.active_turn IS NULL
               AND NOT EXISTS (SELECT 1 FROM commands start WHERE start.target=a.id
                   AND (start.generation=a.generation OR start.expected_generation=a.generation)
                   AND start.verb IN ('launch','resume')
                   AND start.state IN ('accepted','queued','dispatched'))
               AND NOT EXISTS (SELECT 1 FROM processes p WHERE p.owner IN
                 ('agent:a'||a.id||'#'||a.generation,'workspace:a'||a.id||'#'||a.generation)
                 AND p.state IN ('running','unknown')),
             a.active_turn IS NOT NULL
               OR EXISTS (SELECT 1 FROM commands pending WHERE pending.target=a.id
                   AND pending.state IN ('accepted','queued','dispatched'))
               OR EXISTS (SELECT 1 FROM turns t WHERE t.agent=a.id AND t.state = 'running')
               OR EXISTS (SELECT 1 FROM goals g WHERE g.agent=a.id
                   AND json_extract(g.state,'$.status') IN ('active','blocked')),
             -- A message sent during startup need not be linked to the Resume.
             EXISTS (SELECT 1 FROM commands sent
                 WHERE sent.target=a.id AND sent.verb='send'
                   AND sent.state IN ('cancelled','rejected','failed')
                   AND NOT EXISTS (SELECT 1 FROM commands started WHERE started.target=a.id
                     AND started.verb IN ('launch','resume') AND started.state='applied'
                     AND (started.created_at,started.rowid)>(sent.created_at,sent.rowid)))
         FROM commands c INDEXED BY owner_inbox_resume_tip
         CROSS JOIN agents a ON a.id=c.target AND a.generation=c.generation
         WHERE a.task_id IS NULL AND NOT EXISTS(SELECT 1 FROM commands retry WHERE retry.target=a.id
             AND retry.verb='resume' AND retry.state IN ('accepted','queued','dispatched')) AND ",
            super::coordination::owner_resume_failure_sql!(),
        ),
        "a.id=?1",
        bindings,
    )?;
    let rows = stmt
        .query_map(bindings, |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, Option<bool>>(4)?.unwrap_or(false),
                row.get::<_, bool>(5)?,
                row.get::<_, bool>(6)?,
            ))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (agent, generation, id, since, resume_safe, pending, undelivered) =
            row.map_err(sql_error!())?;
        let subject = format!("a{agent}");
        if !pending && !undelivered {
            continue;
        }
        let command = super::load_command(db, &id)?.ok_or_else(|| {
            crate::Error::new(
                ErrorCode::SourceIntegrity,
                "retained Resume failure disappeared",
            )
        })?;
        let failure = eliot_core::api::AgentResumeFailure::from_command(&command)?;
        let instructions = resume_failure_instructions(db, agent, &subject, &command)?;
        let recommended = (instructions.is_none() && resume_safe).then(|| {
            action(
                "resume",
                "command.submit",
                json!({
                    "verb":"resume","target":subject,"expected_generation":generation,"args":{}
                }),
            )
        });
        let choices = recommended
            .iter()
            .cloned()
            .chain([
                action("inspect_agent", "agent.get", json!({"id":subject})),
                action("inspect_command", "command.get", json!({"id":id})),
            ])
            .collect();
        let seq = agent_inbox_revision_seq(db, agent, generation)?;
        let mut projected = item(
            OwnerInboxKind::Agent,
            subject,
            format!("g{generation}:resume:{id}:event:{seq}"),
            now,
            since,
            "resume_failed",
            recommended,
            choices,
        );
        projected.blocks_work = true;
        projected.instructions =
            instructions.or_else(|| {
                projected.recommended.is_none().then(|| format!(
                "Run swarm why a{agent}. Restore the session or continue with another agent."
            ))
            });
        let mut detail = format!("The agent could not resume: {}.", failure.reason);
        if undelivered {
            detail.push_str(" A message to this agent was not delivered. Resume the agent and resend the message if it is still needed.");
        }
        if let Some(cause) = failure.detail {
            detail.push_str(&format!(" {cause}"));
        }
        projected.detail = Some(detail);
        items.push(projected);
    }
    Ok(())
}

fn resume_failure_instructions(
    db: &Connection,
    agent: i64,
    subject: &str,
    command: &eliot_core::Command,
) -> eliot_core::Result<Option<String>> {
    let Some(outcome) = command.outcome.as_ref() else {
        return Ok(None);
    };
    let code = outcome["code"].as_str().unwrap_or_default();
    let message = outcome["message"].as_str().unwrap_or_default();
    let location = outcome["where"].as_str().unwrap_or_default();
    let retry = format!("swarm resume {subject}");
    if outcome["stage"] == "workspace_resume_rejected" {
        return Ok(Some(
            if code == "workspace_branch_unattributed" || code == "workspace_branch_other_agent" {
                format!(
                    "In the retained worktree, preserve your changes and switch back to the expected branch. Then run {retry}."
                )
            } else {
                format!(
                    "Inspect the refusal with swarm cmd show {}. Correct the workspace precondition, then run {retry}.",
                    command.id
                )
            },
        ));
    }
    let instructions = match (code, location, message) {
        (
            _,
            "store.dispatch.workspace_gate",
            "registered workspace branch differs from the requested branch",
        ) => {
            let Some(workspace) = crate::workspace::load_workspace(db, agent)? else {
                return Ok(None);
            };
            format!(
                "Run {retry} to check current Git evidence. If the change is unattributed, run git switch --no-guess -- REGISTERED_BRANCH in the retained checkout, using '{}' as REGISTERED_BRANCH. If Git refuses, save your work before retrying the switch. Do not discard changes.",
                workspace.requested_branch
            )
        }
        (
            _,
            "store.dispatch.workspace_gate",
            "workspace registration is duplicate, locked, prunable, or incomplete",
        ) => format!(
            "Run git worktree list --porcelain in the registered repository. For a locked checkout, use git worktree unlock PATH on the retained worktree. For broken registration after a move, use git worktree repair PATH. Verify one valid entry before running {retry}."
        ),
        (_, "router.dispatch.prepare_artifact_root", "artifact ledger is full") => format!(
            "Run swarm cleanup plan --scope all and review the candidates. Once capacity is available, run {retry}."
        ),
        _ => return Ok(None),
    };
    Ok(Some(instructions))
}

fn agent_inbox_revision_seq(
    db: &Connection,
    agent: i64,
    generation: i64,
) -> eliot_core::Result<i64> {
    db.prepare_cached(
        "SELECT COALESCE(MAX(seq),0) FROM events INDEXED BY events_agent
         WHERE agent=?1 AND generation=?2",
    )
    .map_err(sql_error!())?
    .query_row([agent, generation], |row| row.get(0))
    .map_err(sql_error!())
}

fn project_task_owner_waits(
    db: &Connection,
    now: i64,
    items: &mut Items,
    exact: Option<&str>,
) -> eliot_core::Result<()> {
    let mut after = None;
    loop {
        let limit = if exact.is_some() { 1 } else { 100 };
        let rows =
            super::task_attempts::owner_inbox_task_waits(db, after.as_deref(), exact, limit)?;
        let full = rows.len() == limit;
        after = rows.last().map(|row| row.task_id.clone());
        for row in rows {
            if !row.plan_question && row.repair_open != Some(true) {
                items.extend(
                    project_task_owner_wait(db, &row)?.map(|state| state.into_item(&row, now)),
                );
            }
        }
        if exact.is_some() || !full {
            return Ok(());
        }
    }
}

pub(crate) struct TaskWait {
    pub wait: OwnerWait,
    pub detail: Option<String>,
    choices: Vec<OwnerAction>,
    since: i64,
}

impl TaskWait {
    fn into_item(self, row: &super::task_attempts::TaskOwnerWaitRow, now: i64) -> OwnerInboxItem {
        let binding = json!([
            row.project_id,
            row.rev,
            row.status,
            row.transition_key,
            row.attempt_id,
            row.r#gen,
            self.wait,
            self.detail
        ]);
        let mut entry = item(
            OwnerInboxKind::TaskWait,
            format!("task:{}", row.task_id),
            binding.to_string(),
            now,
            self.since,
            &self.wait.reason,
            None,
            self.choices,
        );
        entry.outcome_unknown = self.wait.reason == UNREADABLE_TASK_WAIT_REASON;
        entry.detail = self.detail;
        apply_owner_wait(&mut entry, self.wait);
        entry
    }
}

fn project_task_owner_wait(
    db: &Connection,
    row: &super::task_attempts::TaskOwnerWaitRow,
) -> eliot_core::Result<Option<TaskWait>> {
    let mut state = task_wait(db, row).unwrap_or_else(|error| TaskWait {
        wait: unreadable_wait(&error),
        detail: row.detail.clone(),
        choices: vec![action(
            "inspect",
            "task.get",
            json!({"task_id":row.task_id}),
        )],
        since: row.changed_at_ms,
    });
    if !needs_owner(&state.wait) {
        return Ok(None);
    }
    if state.wait.reason == "gate:manager_claim" {
        state.choices.push(action(
            "start_manager",
            "task.manager.start",
            json!({"task_id":row.task_id,"expected_rev":row.rev}),
        ));
    } else if state.choices.len() == 1
        && state.wait.reason != UNREADABLE_TASK_WAIT_REASON
        && let Some(controls) = project_task_controls(db, row.changed_at_ms, &row.task_id)?
    {
        state.choices.extend(
            controls
                .choices
                .into_iter()
                .filter(|c| c.choice != "pause_task"),
        );
    }
    Ok(Some(state))
}

pub(crate) fn task_wait(
    db: &Connection,
    row: &super::task_attempts::TaskOwnerWaitRow,
) -> eliot_core::Result<TaskWait> {
    use eliot_core::api::TaskStatus;

    let mut detail = row.detail.clone();
    let (mut wait, since) = if let Some(ref current) = row.state_wait {
        let saved = current
            .saved
            .as_deref()
            .map(super::tasks::decode::<OwnerWait>)
            .transpose()?;
        let mut wait = match saved {
            Some(wait)
                if (current.manager
                    || row.status != TaskStatus::Held
                    || wait.reason != current.reason) =>
            {
                wait
            }
            saved => {
                let mut live = super::tasks::task_owner_wait_on(db, &row.task_id, &current.reason)?;
                if live.owner_action.is_none()
                    || !matches!(current.reason.as_str(), "infra" | "children" | "analysis")
                {
                    live.next_at_ms = live
                        .next_at_ms
                        .or_else(|| saved.and_then(|wait| wait.next_at_ms));
                }
                live
            }
        };
        // The queue fence can change without a Task transition.
        if row.status == TaskStatus::Queued
            && wait.reason == "queued"
            && let Some(blocker) =
                super::task_integration::queued_publication_blocker_on(db, &row.task_id)?
        {
            wait.next_step = blocker;
        }
        (wait, current.since_ms)
    } else {
        let reason = row.claim_reason.ok_or_else(|| {
            eliot_core::Error::new(
                ErrorCode::SourceIntegrity,
                "Invalid Task claim blocker reason",
            )
        })?;
        let wait = OwnerWait {
            reason: format!("task_claim_blocked_{}", enum_text(reason)?),
            next_step: if row.next_step.is_empty() {
                "Swarm will retry admission when the blocker changes.".to_owned()
            } else {
                row.next_step.clone()
            },
            next_at_ms: row.retry_at_ms,
            owner_action: row.owner_action.clone(),
        };
        (wait, row.changed_at_ms)
    };

    // The controller records the provider wait only after exhausting the allowed routes.
    let quota = match wait.reason.as_str() {
        "provider" if row.state_wait.as_ref().is_some_and(|w| w.saved.is_some()) => db!(db.query_row(
            "SELECT h.scope FROM tasks t JOIN provider_holds h ON h.scope=t.provider_wait_scope
             WHERE t.id=?1 AND h.kind='quota'", [&row.task_id], |r|r.get::<_,String>(0)).optional()),
        "task_claim_blocked_hold" => db!(db.query_row(
            "SELECT scope FROM provider_holds WHERE kind='quota' AND scope IN (SELECT value FROM json_each(?1)) LIMIT 1",
            [json!(row.blocking_ids).to_string()], |r|r.get::<_,String>(0)).optional()),
        _ => None,
    };
    // The Step can be rescheduled without a Task transition.
    if (row.status == TaskStatus::Integrating || wait.reason == "integration_unknown")
        && let Some((due, outcome)) = db
            .query_row(
                &format!(
                    "SELECT deadline,outcome FROM ({}) WHERE task_id=?1 ORDER BY deadline LIMIT 1",
                    crate::Store::publication_deadlines()
                ),
                [&row.task_id],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)),
            )
            .optional()
            .map_err(sql_error!())?
    {
        wait.next_at_ms = Some(due);
        if outcome.as_deref() == Some("lease_lost") {
            wait.next_step = "The branch lease was rejected again. Swarm will read the branch tip before attempting a new push.".into();
        }
    }
    let mut choices = Vec::new();
    if let Some(scope) = quota {
        wait.owner_action = Some(
            "No other route has quota. Choose another account in Settings > Routing or clear the hold after restoring quota.".into(),
        );
        choices.push(action(
            "clear_hold",
            "provider.clear_hold",
            json!({"scope":scope}),
        ));
    }
    let mut inspect_args = json!({"task_id": row.task_id});
    // A claim receipt can name just the first blocker. Check the whole
    // current definition, including dependencies cancelled since admission.
    if wait.owner_action.is_none()
        && matches!(
            wait.reason.as_str(),
            "dependency" | "task_claim_blocked_dependencies"
        )
        && db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks t, json_each(t.depends) dep
               WHERE t.id=?1 AND NOT EXISTS (
                 SELECT 1 FROM tasks d WHERE d.id=dep.value AND d.status<>'cancelled'))",
                [&row.task_id],
                |r| r.get::<_, bool>(0),
            )
            .map_err(sql_error!())?
    {
        wait.next_at_ms = None;
        wait.next_step =
            "This task cannot start because a task it needs was cancelled or is missing."
                .to_owned();
        wait.owner_action = Some(format!(
            "Edit the task to remove or replace that dependency, or cancel it with `swarm task cancel --task-id {} --expected-rev {} --reason dependency-unavailable`.",
            row.task_id, row.rev
        ));
        inspect_args["section"] = json!("detail");
    }
    if matches!(
        wait.reason.as_str(),
        "gate" | "gate:accept_review" | "gate:analysis_verdict"
    ) && let Some(gate) = super::task_attempts::verdict_task_gate_on(db, &row.task_id)?
    {
        let report_gate = matches!(
            gate.subject,
            TaskGateSubject::AcceptReview {
                result: TaskVerdictSubject::Report { .. },
                ..
            }
        );
        if report_gate {
            inspect_args["section"] = json!("result");
            inspect_args["rev"] = json!(gate.rev);
            wait.next_step = "Read the saved report to decide the acceptance Gate.".to_owned();
            wait.owner_action = Some("Approve or reject the saved report.".to_owned());
        }
        if super::tasks::task_infra_custody_open_on(db, &row.task_id)? {
            wait.next_step =
                "Swarm will recheck the Gate after the assigned Runtime drains.".to_owned();
            wait.owner_action = None;
        } else {
            append_task_gate_choices(&mut choices, &gate);
        }
    }
    if let Some(gate) = super::task_integration::task_gate_on(db, &row.task_id)?
        && gate.state == eliot_core::api::TaskGateState::Open
        && !choices
            .iter()
            .any(|choice| choice.args["gate_id"].as_str() == Some(&gate.id))
    {
        append_task_gate_choices(&mut choices, &gate);
        wait.owner_action = Some("Approve or reject the merge.".into());
    }
    if wait.reason == "gate:replace_executor" {
        inspect_args["section"] = json!("detail");
    }
    if wait.reason == "blocked:owner_stop" {
        wait.next_step = "You paused this task. It will not restart automatically.".to_owned();
        wait.owner_action =
            Some("Open the task and choose Resume to continue or Cancel to end it.".to_owned());
        inspect_args["section"] = json!("detail");
    }
    choices.push(action("inspect", "task.get", inspect_args));

    let mut executor_can_approve = false;
    let mut executor_route_unavailable = false;
    let executor_gate = if row.status == TaskStatus::Held
        && matches!(wait.reason.as_str(), "gate:claim" | "gate:replace_executor")
    {
        match crate::Store::claim_task_gate_on(db, &row.task_id) {
            Ok(gate) => gate,
            Err(error)
                if error.failure_where.as_deref() == Some(crate::settings::TASK_ROUTING_INPUT)
                    && matches!(error.code, ErrorCode::Conflict | ErrorCode::ProfileError) =>
            {
                executor_route_unavailable = true;
                wait.owner_action = (error.code == ErrorCode::ProfileError)
                    .then(|| "Restore the executor profile in Settings > Routing.".into());
                wait.next_step = if error.code == ErrorCode::Conflict {
                    "Check this Task's gate again after routing settings finish saving."
                } else {
                    "Check routing settings, then inspect this Task's gate again."
                }
                .to_owned();
                detail = Some(EXECUTOR_ROUTE_UNVERIFIED_DETAIL.to_owned());
                None
            }
            Err(error) => return Err(error),
        }
    } else {
        None
    };
    if let Some(gate) = executor_gate
        && gate.state == TaskGateState::Open
    {
        let (route, evidence) = match &gate.subject {
            TaskGateSubject::Claim { route_binding } => {
                (&route_binding.route_id, "Executor claim".to_owned())
            }
            TaskGateSubject::ReplaceExecutor {
                prior_attempt_id,
                reason,
                route_binding,
            } => (
                &route_binding.route_id,
                format!("Executor replacement for {prior_attempt_id} ({reason})"),
            ),
            _ => {
                return Err(crate::Error::new(
                    ErrorCode::SourceIntegrity,
                    "Invalid executor Gate subject",
                ));
            }
        };
        detail = Some(format!("{evidence} on route {route}."));
        executor_can_approve = crate::Store::replacement_gate_can_approve_on(db, &gate)?;
        if executor_can_approve {
            wait.owner_action = Some(format!("Approve or reject using route {route}."));
            choices.push(action(
                "approve_executor",
                "task.gate.decide",
                json!({"task_id":row.task_id,"expected_rev":gate.rev,"gate_id":gate.id}),
            ));
        }
        choices.push(action("reject_executor", "task.gate.decide", json!({"task_id":row.task_id,"expected_rev":gate.rev,"gate_id":gate.id,"reject":"Declined executor admission."})));
    }
    if !executor_route_unavailable
        && !executor_can_approve
        && wait.reason == "gate:replace_executor"
    {
        crate::Store::project_task_replacement_wait_on(db, &row.task_id, &mut wait)?;
    }
    if !row.blocking_ids.is_empty() {
        let evidence = format!("Blocking IDs: {}.", row.blocking_ids.join(", "));
        detail = Some(detail.map_or_else(
            || evidence.clone(),
            |detail| format!("{detail}\n{evidence}"),
        ));
    }
    Ok(TaskWait {
        wait,
        since,
        detail,
        choices,
    })
}

pub const UNREADABLE_TASK_WAIT_REASON: &str = "task_wait_unreadable";
pub const EXECUTOR_ROUTE_UNVERIFIED_DETAIL: &str = "Executor route could not be verified.";

fn unreadable_wait(error: &eliot_core::Error) -> OwnerWait {
    OwnerWait {
        reason: UNREADABLE_TASK_WAIT_REASON.into(),
        next_step: format!("Swarm could not read this Task's wait: {error}"),
        next_at_ms: None,
        owner_action: Some("Open the Task and correct the reported problem.".into()),
    }
}

fn append_task_gate_choices(choices: &mut Vec<OwnerAction>, gate: &eliot_core::api::TaskGateView) {
    let mut args = json!({
        "task_id": gate.task_id, "expected_rev": gate.rev, "gate_id": gate.id,
    });
    choices.push(action("approve_gate", "task.gate.decide", args.clone()));
    args["reject"] = Value::Null;
    choices.push(action("reject_gate", "task.gate.decide", args));
}

fn project_trigger_waits(
    db: &Connection,
    now: i64,
    items: &mut Items,
    exact: Option<&str>,
) -> eliot_core::Result<()> {
    let mut statement = db.prepare_cached(
        "SELECT 'trigger:'||trigger_id,disabled_at,revision,disabled_reason FROM trigger_checkpoints
         WHERE disabled_reason IS NOT NULL AND retired=0 AND (?1 IS NULL OR 'trigger:'||trigger_id=?1)",
    ).map_err(sql_error!())?;
    let mut rows = statement.query([exact]).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let subject: String = row.get(0).map_err(sql_error!())?;
        let updated_at: i64 = row.get(1).map_err(sql_error!())?;
        let rev: i64 = db!(row.get(2));
        let reason: String = db!(row.get(3));
        let trigger = &subject[8..];
        let wait = if trigger == eliot_core::api::REPAIR_TRIGGER {
            OwnerWait {
                reason: "Some task history is missing.".into(),
                next_step: "Swarm cannot automatically ask a manager to fix stopped tasks.".into(),
                next_at_ms: None,
                owner_action: Some("Check the stopped tasks in this inbox.".into()),
            }
        } else {
            OwnerWait {
                reason: format!("Trigger {trigger} revision {rev} is held ({reason})"),
                next_step: "Swarm will resume scheduling after a new definition is accepted".into(),
                next_at_ms: None,
                owner_action: Some(
                    "Read triggers.get and use triggers.edit to accept a corrected revision".into(),
                ),
            }
        };
        let mut entry = item(
            OwnerInboxKind::TriggerWait,
            subject,
            format!("{updated_at}:{}", wait.reason),
            now,
            updated_at,
            &wait.reason,
            None,
            Vec::new(),
        );
        apply_owner_wait(&mut entry, wait);
        items.push(entry);
    }
    Ok(())
}

fn action(choice: &str, method: &str, args: Value) -> OwnerAction {
    OwnerAction {
        choice: choice.to_owned(),
        method: method.to_owned(),
        args,
        confirmation: match (choice, method) {
            ("approve_removal", "task.gate.decide") => {
                Some("Allow Swarm to remove the Task branch and close its PR.".to_owned())
            }
            ("cancel_task", "task.cancel") => {
                Some("Cancel this Task and stop its current work.".to_owned())
            }
            _ => None,
        },
    }
}
#[allow(
    clippy::too_many_arguments,
    reason = "The decision item's identity, timestamps, and actions are explicit at each call site"
)]
fn item(
    kind: OwnerInboxKind,
    subject: String,
    subject_revision: String,
    now: i64,
    since: i64,
    reason: &str,
    recommended: Option<OwnerAction>,
    choices: Vec<OwnerAction>,
) -> OwnerInboxItem {
    // The caller supplies a subject revision. Bind every projected choice and
    // recommendation here, including each action's method and arguments.
    let binding = json!([subject_revision, reason, &recommended, &choices]);
    let revision = eliot_core::api::sha256_hex(binding.to_string().as_bytes());
    OwnerInboxItem {
        kind,
        subject,
        revision,
        age_ms: now.saturating_sub(since).max(0),
        reason: reason.to_owned(),
        detail: None,
        recommended,
        choices,
        instructions: None,
        envelope: None,
        wait: None,
        group: None,
        blocks_work: false,
        outcome_unknown: false,
    }
}
