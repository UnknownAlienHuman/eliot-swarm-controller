//! One executor handover from the frozen result or rejected integration.
use super::*;

/// The rejected Candidate and the main commit its executor must integrate.
pub struct TaskIntegrationRework {
    pub rejected_commit: String,
    pub required_base: String,
    pub source: CommandScope,
    pub(crate) original_base: String,
    pub(crate) common_dir: String,
}

impl TaskIntegrationRework {
    pub fn seed_handoff(&self, pinned_base: Option<&str>) -> Option<TaskWorkspaceHandoff> {
        Some(TaskWorkspaceHandoff {
            source: self.source.clone(),
            source_revision: self.source.rev,
            tip: self.rejected_commit.clone(),
            comparison_base: pinned_base?.to_owned(),
        })
    }
}

/// The result retains the exact pre-review run set across claims. Integration
/// clears that result on rejection and owns the replacement range and runs.
struct ExecutorRework {
    source: CommandScope,
    base: String,
    commit: String,
    checks: Option<String>,
    step: Option<String>,
    comparison: Option<TaskIntegrationRework>,
}

impl Store {
    pub fn executor_rework(&self, scope: &CommandScope) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let mut text = rework_instructions_on(&self.connection, scope)?;
        if let Some((route, detail)) = infra::launch_failure_on(&self.connection, &scope.task)? {
            let detail = core::fence_untrusted_text(&detail);
            text.get_or_insert_default().push_str(&format!(
                "\nPrevious executor launch failed on route {route}.\n{detail}"
            ));
        }
        Ok(text)
    }
}

pub(crate) fn task_integration_rework_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<TaskIntegrationRework>> {
    Ok(executor_rework_on(conn, scope)?.and_then(|work| work.comparison))
}

pub(crate) fn rework_instructions_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<String>> {
    let Some(work) = executor_rework_on(conn, scope)? else {
        return Ok(None);
    };
    let detail = match failed_check(
        conn,
        &work.source,
        work.checks.as_deref(),
        work.step.as_deref(),
    )? {
        Some(check) => check,
        None if let Some(id) = &work.step => db!(conn
            .query_row(
                "SELECT json_extract(data,'$.detail') FROM events
             WHERE source='daemon' AND kind='task.step_rejected'
               AND json_extract(data,'$.task_id')=?1 AND json_extract(data,'$.step_id')=?2
             ORDER BY seq DESC LIMIT 1",
                params![scope.task, id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional())
        .flatten()
        .unwrap_or_else(|| "Integration rejected".to_owned()),
        None => return Ok(None),
    };
    let mut text = format!("Candidate {} on base {}.", work.commit, work.base);
    if let Some(id) = work.step {
        text.push_str(&format!(" IntegrationStep {id}."));
        // A later submission still compares against the integrated base,
        // but a failed check on that submission does not request another merge.
        if let Some(required_main) = work.comparison {
            text.push_str(&format!(
                "\nMerge exactly main {} into the Task branch at {} or rebase onto it.",
                required_main.required_base, required_main.rejected_commit
            ));
        }
    }
    Ok(Some(format!(
        "{text}\nCorrect the failure, commit and submit done again.\n\n{detail}"
    )))
}

fn executor_rework_on(conn: &Connection, scope: &CommandScope) -> Result<Option<ExecutorRework>> {
    scope.validate()?;
    let mut query = db!(conn.prepare_cached(
        "SELECT s.id,s.gen,s.common_dir,s.observed_oid,json_extract(s.input,'$.author'),
                json_extract(s.input,'$.base'),json_extract(s.input,'$.commit'),s.new_oid,
                json_extract(s.admissions,'$.check_runs'),json_extract(t.result,'$.scope'),
                coalesce(json_extract(t.result,'$.base'),json_extract(t.result,'$.base_oid')),
                coalesce(json_extract(t.result,'$.commit'),json_extract(t.result,'$.base_oid')),
                json_extract(t.result,'$.check_run_ids')
         FROM tasks t JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev
         LEFT JOIN integration_steps s ON s.task_id=t.id AND s.rev=t.rev AND s.gen<=t.gen
           AND s.state='failed' AND s.observed_oid IS NOT NULL
           AND ((s.kind='merge_test' AND s.outcome IN ('red','conflict','rejected'))
                OR (s.kind='push_main' AND s.outcome='red'))
         WHERE t.id=?1 AND t.rev=?2 AND t.gen=?3 AND t.kind='change'
           AND a.attempt_id=?4 AND a.role='executor'
         ORDER BY s.gen DESC,s.updated_at DESC,s.id DESC LIMIT 1"
    ));
    let mut rows = db!(query.query(params![
        scope.task,
        scope.rev,
        scope.r#gen,
        scope.attempt_id
    ]));
    let Some(row) = db!(rows.next()) else {
        return Ok(None);
    };
    let result: Option<String> = db!(row.get(9));
    let mut comparison = None;
    if let Some(id) = db!(row.get::<_, Option<String>>(0))
        && !analysis::restart_clean_applied_on(conn, scope, db!(row.get(1)))?
    {
        let main: String = db!(row.get(3));
        let source: CommandScope = decode_runtime_json(&db!(row.get::<_, String>(4)))?;
        let original_base: String = db!(row.get(5));
        let rejected_commit: String = db!(row.get(6));
        if source.validate().is_err()
            || source.task != scope.task
            || source.rev != scope.rev
            || source.r#gen != db!(row.get::<_, i64>(1))
            || [&original_base, &rejected_commit, &main]
                .into_iter()
                .any(|oid| !core::api::is_git_oid(oid) || oid.len() != main.len())
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Rejected integration is missing its exact Candidate and main OIDs",
            ));
        }
        if original_base != main {
            comparison = Some(TaskIntegrationRework {
                rejected_commit: rejected_commit.clone(),
                source: source.clone(),
                original_base,
                required_base: main.clone(),
                common_dir: db!(row.get(2)),
            });
        }
        if result.is_none() {
            return Ok(Some(ExecutorRework {
                source,
                base: main,
                commit: db!(row.get::<_, Option<String>>(7)).unwrap_or(rejected_commit),
                checks: db!(row.get(8)),
                step: Some(id),
                comparison,
            }));
        }
    }
    let Some(result) = result else {
        return Ok(None);
    };
    let source: CommandScope = decode_runtime_json(&result)?;
    if source.task != scope.task
        || source.rev != scope.rev
        || source.r#gen > scope.r#gen
        || analysis::restart_clean_applied_on(conn, scope, source.r#gen)?
    {
        return Ok(None);
    }
    Ok(Some(ExecutorRework {
        source,
        base: db!(row.get(10)),
        commit: db!(row.get(11)),
        checks: db!(row.get(12)),
        step: None,
        comparison,
    }))
}

fn failed_check(
    conn: &Connection,
    source: &CommandScope,
    ids: Option<&str>,
    step: Option<&str>,
) -> Result<Option<String>> {
    Ok(db!(conn.query_row(
        "SELECT r.id,r.check_id,r.exit_code,r.findings,json_extract(r.local_receipt,'$.job_id'),
                json_extract(r.command,'$.argv')
         FROM check_runs c JOIN check_runs r ON r.task_id=c.task_id AND r.rev=c.rev
           AND r.check_id=c.check_id AND r.status='failed'
           AND r.id=CASE WHEN c.status='superseded' AND c.reason GLOB 'duplicate:*'
                         THEN substr(c.reason,length('duplicate:')+1) ELSE c.id END
         WHERE c.task_id=?1 AND c.rev=?2 AND c.gen=?3 AND c.attempt_id=?4
           AND (c.id IN (SELECT value FROM json_each(?5))
             OR json_extract(c.ci_receipt,'$.subject.step_id')=?6)
         ORDER BY r.finished_at DESC,r.id DESC LIMIT 1",
        params![source.task, source.rev, source.r#gen, source.attempt_id, ids, step],
        |row| {
            let id: String = row.get(0)?;
            let check: String = row.get(1)?;
            let mut text = format!("Required check {check} failed (CheckRun {id})");
            if let Some(code) = row.get::<_, Option<i32>>(2)? {
                text.push_str(&format!(" with exit code {code}"));
                if let Some(job) = row.get::<_, Option<String>>(4)? {
                    text.push_str(&format!("\nFull output under the Swarm data root: task-check-output/{job}.stdout and task-check-output/{job}.stderr"));
                }
            }
            for column in [5, 3] {
                if let Some(value) = row.get::<_, Option<String>>(column)? {
                    text.push_str(&format!("\n{}", core::fence_untrusted_text(&value)));
                }
            }
            Ok(text)
        },
    ).optional()))
}
