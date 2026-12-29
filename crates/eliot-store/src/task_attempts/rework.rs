//! One executor handover from the frozen result or rejected integration.
use super::*;

/// The rejected Candidate and the main commit its executor must integrate.
pub struct TaskIntegrationRework {
    step_id: String,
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
    /// Build the first input from the accepted claim, not the current Gate
    /// (already consumed) or the most recent move on the Task.
    pub fn executor_handoff(
        &self,
        intent: &TaskRuntimeIntent,
        workspace: Option<&TaskWorkspaceHandoff>,
        policy: &core::SecretPolicy,
    ) -> Result<String> {
        self.ensure_committed_reads()?;
        let scope = &intent.scope;
        let conn = &self.connection;
        let fence = |text: &str| core::fence_untrusted_text(policy.payload_text(text));
        let mut text = String::new();
        if let Some(replacement) =
            admission_gate::claim_authority_on(conn, scope)?.and_then(|claim| claim.replacement)
        {
            text.push_str("\n\n");
            text.push_str(&replacement_reason(conn, &scope.task, &replacement, fence)?);
        }
        if let Some((route, detail)) = infra::launch_failure_on(conn, &scope.task)? {
            text.push_str(&format!(
                "\n\nPrevious executor launch failed on route {route}.\n{}",
                fence(&detail)
            ));
        }
        // An edit can replace a parked executor instead of resuming it.
        // Carry the refusal of the preceding revision, never its raw output.
        if scope.rev > 1
            && scope.r#gen > 1
            && let Some(detail) = db!(conn.query_row(
                "SELECT coalesce(json_extract(data,'$.detail'),json_extract(data,'$.error_message'))
                 FROM events WHERE source='daemon' AND (
                   (kind='task.secret_scan_finding' AND json_extract(data,'$.scope.task')=?1
                    AND json_extract(data,'$.scope.rev')=?2 AND json_extract(data,'$.scope.gen')=?3)
                   OR (kind='task.publication_blocked' AND json_extract(data,'$.task_id')=?1
                    AND json_extract(data,'$.rev')=?2 AND json_extract(data,'$.gen')=?3
                    AND json_extract(data,'$.error_where')='publication.admission.secret_scan'))
                 ORDER BY seq DESC LIMIT 1",
                params![scope.task,scope.rev-1,scope.r#gen-1], |row| row.get::<_,Option<String>>(0)
            ).optional())
            .flatten()
        {
            text.push_str(&format!("\n\nPrevious scan refusal:\n{}", fence(&detail)));
        }
        if let Some(handoff) = workspace {
            text.push_str(&format!(
                "\n\nTask handoff from executor Attempt {} (generation {}, revision {}). \
                 The verified handoff tip is {}. The previous comparison base was {}.",
                handoff.source.attempt_id,
                handoff.source.r#gen,
                handoff.source_revision,
                handoff.tip,
                handoff.comparison_base,
            ));
            if intent.attempt.route_binding.harness != "copilot" {
                text.push_str(" Inspect the retained Workspace and continue the remaining work using the current task card.");
            }
        }
        if let Some(work) = rework_instructions_on(conn, scope)? {
            text.push_str("\n\n");
            text.push_str(policy.payload_text(&work));
        }
        if let Some(findings) = self.previous_review_findings(scope)? {
            text.push_str(&format!(
                "\n\nAddress the previous review findings before submitting done.\n\n{}",
                fence(&findings)
            ));
        }
        Ok(text)
    }
}

fn replacement_reason(
    conn: &Connection,
    task: &str,
    replacement: &admission_gate::ReplacementAuthority,
    fence: impl Fn(&str) -> String,
) -> Result<String> {
    use admission_gate::ReplacementReason;
    let prior = replacement.prior_attempt_id();
    let (mut reason, diagnostic) = match replacement.reason() {
        ReplacementReason::RouteChanged => {
            return Ok(format!(
                "The route or process profile of executor Attempt {prior} changed or is no longer available. Continue on the newly admitted route."
            ));
        }
        ReplacementReason::OwnerMove { .. } => {
            return Ok(format!(
                "The Owner moved this Task from executor Attempt {prior}."
            ));
        }
        ReplacementReason::Analysis { verdict_id } => {
            let (raw, failure): (String, Option<String>) = db!(conn.query_row(
                "SELECT json_extract(s.verdict,'$.request'),json_extract(e.data,'$.native_error.message')
                 FROM task_analysis_subjects s LEFT JOIN events e
                   ON e.seq=json_extract(s.evidence,'$.stop.source_seq')
                  AND e.task_id=s.task_id AND e.attempt_id=s.executor_attempt_id AND e.task_rev=s.rev
                  AND e.source='runtime' AND e.kind='turn.completed' AND json_extract(e.data,'$.outcome')='failure'
                 WHERE s.task_id=?1 AND s.executor_attempt_id=?2 AND json_extract(s.verdict,'$.request.id')=?3",
                params![task, prior, verdict_id], |r| Ok((r.get(0)?, r.get(1)?)),
            ));
            let verdict: core::api::TaskVerdictRequest = decode_runtime_json(&raw)?;
            let mut reason = format!(
                "Analyst verdict for Attempt {prior}: {}.",
                enum_text(verdict.verdict)?
            );
            if let Some(note) = verdict.note {
                reason.push_str(&format!("\n{}", fence(&note)));
            }
            if let Some(evidence) = verdict.evidence {
                reason.push_str(&format!("\nEvidence:\n{}", fence(&evidence)));
            }
            (reason, failure)
        }
        ReplacementReason::Provider { hold_scope } => {
            // A shared Hold can originate on another Task. Only quote
            // evidence from the replaced Attempt, never another caller.
            let cause: Option<(String, Option<String>)> = db!(conn.query_row(
                "SELECT json_extract(h.data,'$.kind'),json_extract(e.data,'$.native_error.message')
                 FROM events h JOIN events e ON e.seq=json_extract(h.data,'$.task_terminal_seq')
                 WHERE h.kind='provider.hold_updated' AND h.source='daemon' AND json_extract(h.data,'$.scope')=?3
                   AND e.task_id=?1 AND e.attempt_id=?2 AND e.source='runtime'
                 ORDER BY h.seq DESC LIMIT 1",
                params![task, prior, hold_scope], |r| Ok((r.get(0)?,r.get(1)?)),
            ).optional());
            let mut reason = format!("Provider Hold on the route of Attempt {prior}.");
            let failure = if let Some((kind, message)) = cause {
                reason.push_str(&format!(" Reason: {kind}."));
                message
            } else {
                db!(conn
                    .query_row(
                        "SELECT json_extract(e.data,'$.message') FROM events e
                     JOIN task_runtime_intents i ON i.op_id=json_extract(e.data,'$.operation_id')
                     WHERE e.kind='x.user.notify' AND e.source='daemon' AND i.task_id=?1
                       AND i.attempt_id=?2 AND i.kind='start' AND i.state='refused'
                     ORDER BY e.seq DESC LIMIT 1",
                        params![task, prior],
                        |r| r.get(0),
                    )
                    .optional())
            };
            (reason, failure)
        }
        ReplacementReason::CyberPolicy { refusal_seq } => (
            format!("Provider policy refused Attempt {prior}."),
            latest_task_cyber_policy_refusal_on(conn, task)?
                .filter(|r| r.seq == *refusal_seq && r.attempt_id == prior)
                .and_then(|r| r.message),
        ),
    };
    if let Some(message) = diagnostic {
        reason.push_str(&format!("\nNative failure:\n{}", fence(&message)));
    }
    Ok(reason)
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
        None if work.checks.is_none() => {
            let Some((true, detail)) = check_runs::captured_result_issue(conn, &work.source)?
            else {
                return Ok(None);
            };
            core::fence_untrusted_text(&detail)
        }
        None => return Ok(None),
    };
    let mut text = format!("Candidate {} on base {}.", work.commit, work.base);
    if let Some(id) = work.step {
        text.push_str(&format!(" IntegrationStep {id}."));
        if let Some(required_main) = work.comparison
            && required_main.step_id == id
        {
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
        "SELECT s.id,s.gen,s.common_dir,coalesce(s.observed_oid,json_extract(s.input,'$.base')),
                json_extract(s.input,'$.author'),
                json_extract(s.input,'$.base'),json_extract(s.input,'$.commit'),s.new_oid,
                json_extract(s.admissions,'$.check_runs'),json_extract(t.result,'$.scope'),
                coalesce(json_extract(t.result,'$.base'),json_extract(t.result,'$.base_oid')),
                coalesce(json_extract(t.result,'$.commit'),json_extract(t.result,'$.base_oid')),
                json_extract(t.result,'$.check_run_ids'),s.kind='merge_test'
         FROM tasks t JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev
         LEFT JOIN integration_steps s ON s.task_id=t.id AND s.rev=t.rev AND s.gen<=t.gen
           AND s.state='failed'
           AND ((s.kind='merge_test' AND s.outcome IN ('red','conflict','rejected') AND s.observed_oid IS NOT NULL)
                OR (s.kind='push_main' AND s.outcome='red' AND s.observed_oid IS NOT NULL)
                OR (s.kind IN ('push_main','push_branch','pr') AND s.outcome='rejected'))
         WHERE t.id=?1 AND t.rev=?2 AND t.gen=?3 AND t.kind='change'
           AND a.attempt_id=?4 AND a.role='executor'
         ORDER BY s.gen DESC,s.updated_at DESC,s.id DESC"
    ));
    let mut rows = db!(query.query(params![
        scope.task,
        scope.rev,
        scope.r#gen,
        scope.attempt_id
    ]));
    // A result or a later push failure supplies the reason, but only the
    // newest failed merge test can change the submission comparison base.
    let mut work = None;
    while let Some(row) = db!(rows.next()) {
        if work.is_none()
            && let Some(result) = db!(row.get::<_, Option<String>>(9))
        {
            let source: CommandScope = decode_runtime_json(&result)?;
            if source.task != scope.task
                || source.rev != scope.rev
                || source.r#gen > scope.r#gen
                || analysis::restart_clean_applied_on(conn, scope, source.r#gen)?
            {
                return Ok(None);
            }
            work = Some(ExecutorRework {
                source,
                base: db!(row.get(10)),
                commit: db!(row.get(11)),
                checks: db!(row.get(12)),
                step: None,
                comparison: None,
            });
        }
        let Some(id) = db!(row.get::<_, Option<String>>(0)) else {
            break;
        };
        let merge_test: bool = db!(row.get(13));
        if !merge_test && work.is_some() {
            continue;
        }
        if analysis::restart_clean_applied_on(conn, scope, db!(row.get(1)))? {
            break;
        }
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
        if work.is_none() {
            work = Some(ExecutorRework {
                source: source.clone(),
                base: main.clone(),
                commit: db!(row.get::<_, Option<String>>(7))
                    .unwrap_or_else(|| rejected_commit.clone()),
                checks: db!(row.get(8)),
                step: Some(id.clone()),
                comparison: None,
            });
        }
        if merge_test {
            if original_base != main
                && let Some(work) = &mut work
            {
                work.comparison = Some(TaskIntegrationRework {
                    step_id: id,
                    rejected_commit,
                    source,
                    original_base,
                    required_base: main,
                    common_dir: db!(row.get(2)),
                });
            }
            break;
        }
    }
    Ok(work)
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
