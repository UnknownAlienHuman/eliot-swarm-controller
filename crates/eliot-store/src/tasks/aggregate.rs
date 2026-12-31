use super::*;

/// Immutable parent provenance used while admitting an aggregate reviewer.
/// The plan author is retained separately from the parent report scope so a
/// reviewer can be checked against the exact manager or analyst and route that
/// produced the accepted split.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct TaskAggregateReview {
    pub task_id: String,
    pub rev: i64,
    pub r#gen: i64,
    pub project_id: String,
    pub author_attempt_id: String,
    pub author_route: AcceptedRouteBinding,
    pub author_family: Option<String>,
}

const MAX_AGGREGATE_REPORT_BYTES: usize = core::limits::MAX_FRAME_BYTES / 2;

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TaskPlanMember {
    pub(super) task_id: String,
    pub(super) rev: i64,
    pub(super) criteria: Vec<String>,
}

// The same current question belongs in the plan, not in repair or the Owner Inbox.
pub(crate) const PLAN_QUESTION: &str = "
    CASE WHEN child.mode='direct' AND EXISTS (
        SELECT 1 FROM tasks p JOIN task_attempts a ON a.attempt_id=p.split_by_attempt_id
        WHERE p.id=child.parent AND p.mode='aggregate' AND p.status='held' AND a.role='manager'
    ) THEN CASE
        WHEN child.status='held' AND child.held_reason IN ('blocked:input','blocked:cant')
        THEN (SELECT detail FROM task_blockers WHERE attempt_id=child.current_attempt_id
              AND rev=child.rev AND reason=child.held_reason)
        WHEN child.status='ready' THEN (
            SELECT CASE WHEN json_extract(receipt,'$.task.rev')=child.rev
                       AND json_extract(receipt,'$.claim_blocker.reason')='definition'
                   THEN COALESCE(json_extract(receipt,'$.claim_blocker.detail'),'Invalid Task definition') END
            FROM task_admissions WHERE task_id=child.id AND method='task.claim'
            ORDER BY created_at DESC,id DESC LIMIT 1)
    END END";

pub(super) fn stale_plan_child() -> String {
    format!(
        "(child.status='cancelled' OR child.rev<>json_extract(member.value,'$.rev')
        OR {PLAN_QUESTION} IS NOT NULL)"
    )
}

pub(super) const WAITING_CHILDREN: &str = "
    parent.mode='aggregate' AND parent.status='held' AND parent.plan_ready
    AND parent.plan_pending_id IS NULL AND (
        parent.held_reason='children'
        OR (parent.held_reason='blocked:owner_stop' AND parent.held_reason_before='children')
    )";

impl Store {
    /// A committed event wakes only the parent that still owns this child.
    pub fn task_aggregate_parent_for_child(&self, child_id: &str) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT parent.id FROM tasks child JOIN tasks parent ON parent.id=child.parent
             WHERE child.id=?1 AND {WAITING_CHILDREN}
             AND EXISTS (SELECT 1 FROM json_each(parent.children) member
                 WHERE json_extract(member.value,'$.task_id')=child.id
                 AND (child.status='done' OR {}))
             UNION ALL SELECT t.id {REPAIRED_FROM} AND repair.id=?1 AND repair.mode='aggregate'",
            stale_plan_child()
        );
        self.connection
            .prepare_cached(&sql)
            .map_err(sql_error!())?
            .query_row([child_id], |row| row.get(0))
            .optional()
            .map_err(sql_error!())
    }

    pub fn task_aggregate_work_keys(&self) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let sql = format!(
            "SELECT parent.id FROM tasks parent WHERE parent.plan_pending_id IS NOT NULL
             OR ({WAITING_CHILDREN} AND EXISTS (
                 SELECT 1 FROM json_each(parent.children) member
                 JOIN tasks child ON child.id=json_extract(member.value,'$.task_id')
                 WHERE child.parent=parent.id AND {}))
             OR (parent.mode='aggregate' AND parent.status='review'
                 AND parent.plan_ready AND parent.result IS NOT NULL
                 AND parent.current_attempt_id IS NULL)
             OR (parent.mode='aggregate' AND parent.kind='report'
                 AND parent.status='held' AND parent.held_reason='children'
                 AND parent.plan_ready AND parent.plan_pending_id IS NULL
                 AND parent.result IS NULL AND parent.children <> '[]'
                 AND NOT EXISTS (
                     SELECT 1 FROM json_each(parent.children) member
                     LEFT JOIN tasks child ON child.id=json_extract(member.value,'$.task_id')
                     WHERE child.id IS NULL OR child.parent<>parent.id
                        OR child.rev<>json_extract(member.value,'$.rev')
                        OR child.status<>'done'
                 )) UNION ALL SELECT t.id {REPAIRED_FROM} ORDER BY 1",
            stale_plan_child()
        );
        let mut statement = db!(self.connection.prepare_cached(&sql));
        let rows = db!(statement.query_map([], |row| row.get(0)));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    /// Return the current reviewer admission candidate for a frozen report or
    /// an aggregate whose planned children and dependencies are durably done.
    pub fn task_aggregate_review_candidate(
        &self,
        task_id: &str,
    ) -> Result<Option<TaskAggregateReview>> {
        self.ensure_committed_reads()?;
        Ok(task_aggregate_review_on(&self.connection, task_id)?.map(|(candidate, _)| candidate))
    }
}

pub(super) fn settled_plan_child_subtree_on(
    conn: &Connection,
    parent: &str,
    child: &str,
) -> Result<Option<Vec<String>>> {
    let mut descendants = db!(conn.prepare_cached(
        "WITH RECURSIVE subtree(id,parent,depth) AS (
            SELECT id,parent,0 FROM tasks WHERE id=?1 AND parent=?2
            UNION ALL
            SELECT child.id,child.parent,p.depth+1 FROM subtree p
            JOIN tasks t ON t.id=p.id JOIN json_each(t.children) member
            JOIN tasks child ON child.parent=t.id AND child.id=json_extract(member.value,'$.task_id')
            WHERE p.depth<3
        ) SELECT id FROM subtree ORDER BY depth DESC,id"
    ));
    let rows = db!(descendants.query_map(params![child, parent], |row| row.get::<_, String>(0)));
    let descendants = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    if descendants.is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Plan child membership changed",
        ));
    }
    for id in &descendants {
        // Old cancelled Tasks may still have planned business dispatches.
        // Their cancellation already revoked sender authority.
        let busy: bool = db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_attempts a WHERE a.task_id=?1
              AND NOT (a.status='stopped' OR (a.status='lost' AND a.native_work='confirmed_absent')
                OR (a.status='parked' AND EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='done')
                  AND a.stop_proof_json IS NOT NULL)))
              OR EXISTS(SELECT 1 FROM check_runs WHERE task_id=?1 AND status IN ('queued','running'))
              OR EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND (plan_pending_id IS NOT NULL OR status='integrating'))",
            [id],
            |row| row.get(0),
        ));
        if busy {
            return Ok(None);
        }
    }
    Ok(Some(descendants))
}

pub(super) fn remove_task_plan_child_tx(
    tx: &Transaction<'_>,
    parent: &str,
    child: &str,
    cancel_child: &impl Fn(&Transaction<'_>, &str) -> Result<Vec<Event>>,
) -> Result<Vec<Event>> {
    let Some(descendants) = settled_plan_child_subtree_on(tx, parent, child)? else {
        return Err(Error::new(
            ErrorCode::Conflict,
            format!("Child Task {child} has unsettled work."),
        ));
    };
    let mut events = Vec::new();
    for id in descendants {
        events.extend(cancel_child(tx, &id)?);
    }
    Ok(events)
}

struct AggregatePlanSnapshot {
    rev: i64,
    r#gen: i64,
    children: String,
    depends: String,
    project_id: String,
    definition: String,
    result: Option<String>,
}

/// Read the frozen result or build it from current committed child outcomes.
pub(crate) fn task_aggregate_review_on(
    conn: &Connection,
    task_id: &str,
) -> Result<Option<(TaskAggregateReview, TaskResult)>> {
    let parent = db!(conn
        .query_row(
            "SELECT t.rev,t.gen,t.children,t.depends,t.project_id,e.definition,t.result
             FROM tasks t JOIN export_pending e ON e.task_id=t.id AND e.rev=t.rev
             WHERE t.id=?1 AND t.kind='report' AND t.mode='aggregate' AND t.plan_ready
               AND t.plan_pending_id IS NULL AND t.split_by_attempt_id IS NOT NULL
               AND t.current_attempt_id IS NULL AND (
                 (t.status='held' AND t.held_reason='children' AND t.result IS NULL)
                 OR (t.status='review' AND t.result IS NOT NULL)
               )",
            [task_id],
            |row| {
                Ok(AggregatePlanSnapshot {
                    rev: row.get(0)?,
                    r#gen: row.get(1)?,
                    children: row.get(2)?,
                    depends: row.get(3)?,
                    project_id: row.get(4)?,
                    definition: row.get(5)?,
                    result: row.get(6)?,
                })
            },
        )
        .optional());
    let Some(AggregatePlanSnapshot {
        rev,
        r#gen,
        children: children_raw,
        depends: parent_depends_raw,
        project_id,
        definition: definition_raw,
        result: frozen_result,
    }) = parent
    else {
        return Ok(None);
    };
    let Some((author, author_route_raw)) = review_plan_author_on(conn, task_id)? else {
        return Ok(None);
    };
    let author_route: AcceptedRouteBinding =
        serde_json::from_str(&author_route_raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Aggregate plan author route binding is invalid",
            )
        })?;
    let author_family =
        crate::definitions::route_at_binding(conn, &author_route)?.map(|route| route.family);
    let candidate = TaskAggregateReview {
        task_id: task_id.to_owned(),
        rev,
        r#gen,
        project_id: project_id.clone(),
        author_attempt_id: author.attempt_id,
        author_route,
        author_family,
    };
    if let Some(raw) = frozen_result {
        let result = decode(&raw)?;
        if !matches!(&result, TaskResult::Report {
            scope: TaskReportScope::Aggregate { task, rev: report_rev, r#gen: report_gen },
            artifact, payload_digest,
        } if task == task_id && *report_rev == rev && *report_gen == r#gen
            && *payload_digest == core::task_revision_digest(artifact.as_bytes()))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Frozen aggregate report is invalid",
            ));
        }
        return Ok(Some((candidate, result)));
    }

    let definition: TaskDefinition = decode(&definition_raw)?;
    if definition.kind != eliot_core::api::TaskKind::Report
        || definition.mode != TaskMode::Aggregate
    {
        return Ok(None);
    }
    let members: Vec<TaskPlanMember> = decode(&children_raw)?;
    if members.is_empty() {
        return Ok(None);
    }
    let Some(parent_dependencies) = dependency_snapshot(conn, &parent_depends_raw, true)? else {
        return Ok(None);
    };

    let mut child_payloads = Vec::with_capacity(members.len());
    for member in members {
        let child: Option<(i64, i64, String, String, String)> = db!(conn
            .query_row(
                "SELECT c.rev,c.gen,c.status,c.parent,c.depends
                 FROM tasks c WHERE c.id=?1",
                [&member.task_id],
                |row| Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?
                )),
            )
            .optional());
        let Some((child_rev, child_gen, child_status, child_parent, child_depends_raw)) = child
        else {
            return Ok(None);
        };
        if child_rev != member.rev || child_parent != task_id || child_status != "done" {
            return Ok(None);
        }
        let child_dependencies = dependency_snapshot(conn, &child_depends_raw, true)?;
        let Some(child_dependencies) = child_dependencies else {
            return Ok(None);
        };
        let Some(child_result) = task_result_on(conn, &member.task_id)? else {
            return Ok(None);
        };
        let (result_task, result_rev, result_gen) = task_result_scope(&child_result);
        if result_task != member.task_id || result_rev != child_rev || result_gen != child_gen {
            return Ok(None);
        }
        let check_runs = task_check_references(conn, &member.task_id, child_rev, child_gen)?;
        let merge_evidence = task_merge_evidence(conn, &member.task_id)?;
        child_payloads.push(json!({
            "task_id": member.task_id,
            "rev": member.rev,
            "criteria": member.criteria,
            "status": child_status,
            "dependencies": child_dependencies,
            "result": serde_json::to_value(&child_result).map_err(|_| Error::new(
                ErrorCode::Internal, "Aggregate child result encoding failed"))?,
            "check_runs": check_runs,
            "merge_evidence": merge_evidence,
        }));
    }

    let source_request = definition.source_request.clone();
    let goal = definition.goal.clone();
    let criteria = definition.criteria.clone();
    let mut artifact_value = json!({
        "task_id": task_id,
        "rev": rev,
        "gen": r#gen,
        "project_id": project_id,
        "source_request": source_request,
        "goal": goal,
        "criteria": criteria,
        "request": definition,
        "parent_dependencies": parent_dependencies,
        "children": child_payloads,
        "split_by_attempt_id": candidate.author_attempt_id,
    });
    let artifact = bound_aggregate_artifact(&mut artifact_value)?;
    let payload_digest = core::task_revision_digest(artifact.as_bytes());
    let result = TaskResult::Report {
        scope: TaskReportScope::Aggregate {
            task: task_id.to_owned(),
            rev,
            r#gen,
        },
        artifact,
        payload_digest,
    };
    Ok(Some((candidate, result)))
}

// Committing either kind of plan advances the Task, not its author's fence.
pub(crate) fn review_plan_author_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<(core::CommandScope, String)>> {
    conn.query_row(
        "SELECT a.attempt_id,a.authorized_rev,a.gen,a.route_binding_json FROM tasks t
         JOIN task_attempts a ON a.attempt_id=t.split_by_attempt_id AND a.task_id=t.id
         WHERE t.id=?1 AND t.mode='aggregate' AND a.role IN ('manager','analyst')
           AND a.gen=t.gen AND a.authorized_rev=t.rev-1
           AND (a.status='stopped' OR (a.status='lost' AND a.native_work='confirmed_absent'))",
        [task],
        |row| {
            let id: String = row.get(0)?;
            Ok((
                core::CommandScope {
                    op_id: id.clone(),
                    task: task.to_owned(),
                    rev: row.get(1)?,
                    r#gen: row.get(2)?,
                    attempt_id: id,
                },
                row.get(3)?,
            ))
        },
    )
    .optional()
    .map_err(sql_error!())
}

fn task_result_scope(result: &TaskResult) -> (&str, i64, i64) {
    match result {
        TaskResult::Change { scope, .. } | TaskResult::NoChange { scope, .. } => {
            (&scope.task, scope.rev, scope.r#gen)
        }
        TaskResult::Report { scope, .. } => (scope.task(), scope.rev(), scope.r#gen()),
    }
}

/// Keep the exact admission evidence even when a later plan replaces the
/// Task's current result. A reviewer retry shares this immutable receipt.
pub(crate) fn retain_task_aggregate_report_tx(
    tx: &Transaction<'_>,
    result: &TaskResult,
    now: i64,
) -> Result<String> {
    const METHOD: &str = "task.aggregate.report";
    let TaskResult::Report {
        scope: TaskReportScope::Aggregate { task, rev, r#gen },
        payload_digest,
        ..
    } = result
    else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Aggregate report snapshot has the wrong result scope",
        ));
    };
    let id = format!("{task}/aggregate-report/{rev}/{gen}/{payload_digest}");
    let digest = canonical::digest_serializable(result)?;
    let retained = db!(tx
        .query_row(
            "SELECT digest FROM task_admissions WHERE id=?1 AND task_id=?2 AND method=?3",
            params![id, task, METHOD],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .optional());
    match retained {
        Some(retained) if retained == digest => {}
        Some(_) => {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Aggregate report snapshot changed",
            ));
        }
        None => insert_task_admission_tx(
            tx,
            &id,
            "task-scheduler",
            METHOD,
            &digest,
            task,
            result,
            now,
        )?,
    }
    Ok(id)
}

fn dependency_snapshot(
    conn: &Connection,
    raw: &str,
    require_done: bool,
) -> Result<Option<Vec<Value>>> {
    let dependencies: Vec<String> = decode(raw)?;
    let mut snapshot = Vec::with_capacity(dependencies.len());
    for dependency in dependencies {
        let row: Option<(i64, String)> = db!(conn
            .query_row(
                "SELECT rev,status FROM tasks WHERE id=?1",
                [&dependency],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional());
        let Some((rev, status)) = row else {
            return Ok(None);
        };
        if require_done && status != "done" {
            return Ok(None);
        }
        snapshot.push(json!({"task_id": dependency, "rev": rev, "status": status}));
    }
    Ok(Some(snapshot))
}

fn task_check_references(
    conn: &Connection,
    task_id: &str,
    rev: i64,
    r#gen: i64,
) -> Result<Vec<Value>> {
    let mut statement = db!(conn.prepare(
        "SELECT id,attempt_id,subject_key,check_id,status,output_digest
         FROM check_runs WHERE task_id=?1 AND rev=?2 AND gen=?3 ORDER BY id"
    ));
    let rows = db!(statement.query_map(params![task_id, rev, r#gen], |row| {
        Ok(json!({
            "id": row.get::<_, String>(0)?,
            "attempt_id": row.get::<_, String>(1)?,
            "subject_key": row.get::<_, String>(2)?,
            "check_id": row.get::<_, String>(3)?,
            "status": row.get::<_, String>(4)?,
            "output_digest": row.get::<_, Option<String>>(5)?,
        }))
    }));
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

fn task_merge_evidence(conn: &Connection, task_id: &str) -> Result<Vec<Value>> {
    let mut statement = db!(conn.prepare(
        "SELECT rev,exported_oid,blocked_reason FROM export_pending
         WHERE task_id=?1 AND exported_oid IS NOT NULL ORDER BY rev"
    ));
    let rows = db!(statement.query_map([task_id], |row| {
        Ok(json!({
            "rev": row.get::<_, i64>(0)?,
            "exported_oid": row.get::<_, String>(1)?,
            "blocked_reason": row.get::<_, Option<String>>(2)?,
        }))
    }));
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

fn bound_aggregate_artifact(value: &mut Value) -> Result<String> {
    let initial = serde_json::to_vec(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "Aggregate report encoding failed"))?;
    if initial.len() > MAX_AGGREGATE_REPORT_BYTES {
        if let Some(children) = value.get_mut("children").and_then(Value::as_array_mut) {
            for child in children {
                let Some(result) = child.get_mut("result").and_then(Value::as_object_mut) else {
                    continue;
                };
                let Some(artifact) = result.get("artifact").and_then(Value::as_str) else {
                    continue;
                };
                let bytes = artifact.len();
                let digest = result.get("payload_digest").cloned().unwrap_or(Value::Null);
                result.insert("artifact".into(), Value::Null);
                result.insert(
                    "artifact_ref".into(),
                    json!({"payload_digest": digest, "bytes": bytes}),
                );
            }
        }
        value["artifact_evidence_only"] = Value::Bool(true);
    }
    let encoded = serde_json::to_vec(value)
        .map_err(|_| Error::new(ErrorCode::Internal, "Aggregate report encoding failed"))?;
    if encoded.len() > MAX_AGGREGATE_REPORT_BYTES {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "Aggregate report exceeds the Store payload bound",
        ));
    }
    String::from_utf8(encoded).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Aggregate report encoding is not UTF-8",
        )
    })
}
