//! One executor handover from the frozen result or rejected integration.
use super::*;

/// A rejected Candidate and the main commit required by this revision.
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
    required_main: Option<TaskIntegrationRework>,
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
            let accepted = accepted_base_on(conn, scope)?;
            let base = accepted.as_ref().unwrap_or(&handoff.comparison_base);
            text.push_str(&format!(
                "\n\nTask handoff from executor Attempt {} (generation {}, revision {}). \
                 The verified handoff tip is {}. Compare the result against {base}.",
                handoff.source.attempt_id,
                handoff.source.r#gen,
                handoff.source_revision,
                handoff.tip,
            ));
            text.push_str(" Inspect the retained Workspace and continue the remaining work using the current task card.");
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

/// The route and model recorded for one earlier executor Attempt, from its
/// own route binding. A legacy row without a binding, route or model yields
/// `None`, so the caller keeps the wording that names only the Attempt.
fn prior_attempt_route_on(
    conn: &Connection,
    task: &str,
    attempt: &str,
) -> Result<Option<(String, String)>> {
    let row: Option<(Option<String>, Option<String>)> = db!(conn
        .query_row(
            "SELECT json_extract(route_binding_json,'$.route_id'),
                    json_extract(route_binding_json,'$.model')
             FROM task_attempts WHERE task_id=?1 AND attempt_id=?2",
            params![task, attempt],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional());
    Ok(match row {
        Some((Some(route), Some(model))) if !route.is_empty() && !model.is_empty() => {
            Some((route, model))
        }
        _ => None,
    })
}

fn replacement_reason(
    conn: &Connection,
    task: &str,
    replacement: &admission_gate::ReplacementAuthority,
    fence: impl Fn(&str) -> String,
) -> Result<String> {
    use admission_gate::ReplacementReason;
    let prior = replacement.prior_attempt_id();
    // Both early-return reasons name where the replaced Attempt ran, read
    // from its own recorded binding; a legacy Attempt without one keeps the
    // wording that names only the Attempt.
    let origin = match prior_attempt_route_on(conn, task, prior)? {
        Some((route, model)) => format!(" on route {route} (model {model})"),
        None => String::new(),
    };
    let (mut reason, diagnostic) = match replacement.reason() {
        ReplacementReason::RouteChanged => {
            return Ok(format!(
                "The route or process profile of executor Attempt {prior}{origin} changed or is no longer available. Continue on the newly admitted route."
            ));
        }
        ReplacementReason::OwnerMove { .. } => {
            return Ok(format!(
                "The Owner moved this Task from executor Attempt {prior}{origin}."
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

/// Review and integration retain admitted executor Candidates after an edit
/// clears the live result. A rebuild belongs to the integrator, not the branch.
pub(crate) fn accepted_base_on(conn: &Connection, scope: &CommandScope) -> Result<Option<String>> {
    let candidate: Option<(i64, String)> = db!(conn.query_row(
        "WITH candidates(gen,rev,at_ms,base,tip) AS (
           SELECT json_extract(result,'$.scope.gen'),json_extract(result,'$.scope.rev'),updated_at,
                  coalesce(json_extract(result,'$.base'),json_extract(result,'$.base_oid')),json_extract(result,'$.commit')
           FROM tasks WHERE id=?1 AND json_extract(result,'$.kind') IN ('change','no_change')
             AND json_type(result,'$.check_run_ids')='array'
           UNION ALL
           SELECT gen,rev,updated_at,json_extract(input,'$.base'),json_extract(input,'$.commit')
           FROM integration_steps WHERE task_id=?1 AND kind='merge_test'
           UNION ALL
           SELECT i.gen,i.rev,i.created_at,json_extract(a.receipt,'$.base'),json_extract(a.receipt,'$.commit')
           FROM task_runtime_intents i JOIN task_admissions a ON a.id=i.op_id AND a.task_id=i.task_id
           WHERE i.task_id=?1 AND i.kind='start' AND a.method=?4 AND json_extract(a.receipt,'$.kind')='code_candidate'
         )
         SELECT gen,base FROM candidates c WHERE gen<=?2 AND rev<=?3
           AND EXISTS (SELECT 1 FROM task_attempts WHERE task_id=?1 AND gen=?2 AND attempt_id=?5 AND role='executor')
           AND NOT EXISTS (SELECT 1 FROM integration_steps s
             WHERE s.task_id=?1 AND s.rev=c.rev AND s.gen=c.gen AND s.kind='merge_test'
               AND s.outcome='rebased' AND s.new_oid=c.tip)
         ORDER BY gen DESC,rev DESC,at_ms DESC LIMIT 1",
        params![scope.task, scope.r#gen, scope.rev, analysis::REVIEW_ASSIGNMENT, scope.attempt_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional());
    let Some((generation, base)) = candidate else {
        return Ok(None);
    };
    if !core::api::is_git_oid(&base) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Invalid Task Candidate base",
        ));
    }
    Ok((!analysis::restart_clean_applied_on(conn, scope, generation)?).then_some(base))
}

pub(crate) fn task_integration_rework_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<TaskIntegrationRework>> {
    Ok(executor_rework_on(conn, scope)?.and_then(|work| work.required_main))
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
            let issue = check_runs::captured_result_issue(conn, &work.source)?;
            // Older releases could reject the right commit against the launch pin.
            if matches!(issue, Some((true, _)))
                && work.required_main.is_none()
                && let Some(base) = accepted_base_on(conn, scope)?
                && base != work.base
            {
                return Ok(Some(format!(
                    "The previous refusal used an obsolete base. Check the committed changes against {base}."
                )));
            }
            match issue {
                Some((true, detail)) => core::fence_untrusted_text(&detail),
                _ if work.required_main.is_some() => "Integration rejected".to_owned(),
                _ => return Ok(None),
            }
        }
        None => return Ok(None),
    };
    let mut text = format!("Candidate {} on base {}.", work.commit, work.base);
    if let Some(id) = work.step {
        text.push_str(&format!(" IntegrationStep {id}."));
    }
    if let Some(required_main) = work.required_main {
        text.push_str(&format!(
            "\nMerge exactly main {} into the Task branch at {} or rebase onto it.",
            required_main.required_base, required_main.rejected_commit
        ));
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
    let result = if let Some(result) = db!(row.get::<_, Option<String>>(9)) {
        let source: CommandScope = decode_runtime_json(&result)?;
        if source.task != scope.task
            || source.rev != scope.rev
            || source.r#gen > scope.r#gen
            || analysis::restart_clean_applied_on(conn, scope, source.r#gen)?
        {
            return Ok(None);
        }
        Some(ExecutorRework {
            source,
            base: db!(row.get(10)),
            commit: db!(row.get(11)),
            checks: db!(row.get(12)),
            step: None,
            required_main: None,
        })
    } else {
        None
    };
    // A result admitted to checks has already satisfied any earlier merge
    // instruction. A refusal before checks has not.
    if result.as_ref().is_some_and(|work| work.checks.is_some()) {
        return Ok(result);
    }
    let Some(id) = db!(row.get::<_, Option<String>>(0)) else {
        return Ok(result);
    };
    if analysis::restart_clean_applied_on(conn, scope, db!(row.get(1)))? {
        return Ok(result);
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
    let mut work = if let Some(result) = result {
        result
    } else {
        ExecutorRework {
            source: source.clone(),
            base: main.clone(),
            commit: db!(row.get::<_, Option<String>>(7)).unwrap_or_else(|| rejected_commit.clone()),
            checks: db!(row.get(8)),
            step: Some(id),
            required_main: None,
        }
    };
    if db!(row.get::<_, bool>(13))
        && original_base != main
        && accepted_base_on(conn, scope)?.as_ref() != Some(&main)
    {
        work.required_main = Some(TaskIntegrationRework {
            rejected_commit,
            source,
            original_base,
            required_base: main,
            common_dir: db!(row.get(2)),
        });
    }
    Ok(Some(work))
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
