//! Project the existing Task and CheckRun evidence for Owner waits.
use super::*;

/// The pending action belongs to the exact settled Stop and active packet.
pub(crate) fn analyst_report_repair_on(conn: &Connection, task: &str) -> Result<Option<String>> {
    Ok(db!(conn
        .query_row(
            "SELECT i.op_id FROM tasks t
         JOIN task_analysis_subjects s ON s.task_id=t.id AND s.rev=t.rev AND s.gen=t.gen
         JOIN task_runtime_intents i ON i.task_id=t.id AND i.rev=t.rev AND i.gen=t.gen
         WHERE t.id=?1 AND t.status='held' AND t.held_reason='analysis'
           AND s.closed_at IS NULL AND s.verdict IS NULL AND s.analyst_attempt_id IS NULL
           AND s.executor_attempt_id=t.current_attempt_id
           AND i.kind='stop' AND i.state='confirmed_absent' AND i.source_state='closed'
           AND CASE WHEN json_valid(i.reason) THEN
             json_extract(i.reason,'$.analysis_packet_digest')=s.packet_digest
             AND json_type(i.reason,'$.analysis_repair_pending')='true' ELSE 0 END
         ORDER BY i.updated_at DESC,i.op_id DESC LIMIT 1",
            [task],
            |row| row.get(0),
        )
        .optional()))
}

/// A policy check named secret_scan has a derived ID and a policy command.
/// Unknown legacy rows must fence both a different key and a cached pass.
pub(crate) fn unresolved_scanner_on(conn: &Connection, task: &str) -> Result<Option<String>> {
    let mut running = db!(conn.prepare_cached(
        "SELECT r.id,r.command FROM check_runs r JOIN tasks t ON t.id=r.task_id
         WHERE r.check_id='secret_scan' AND t.id=?1 AND r.rev=t.rev AND r.gen=t.gen
           AND r.attempt_id=t.current_attempt_id AND r.status='running'
         ORDER BY r.started_at,r.id"
    ));
    let mut rows = db!(running.query([task]));
    while let Some(row) = db!(rows.next()) {
        let id: String = db!(row.get(0));
        let command: String = db!(row.get(1));
        let ordinary = id.ends_with("-secret_scan")
            && serde_json::from_str::<eliot_core::api::ProjectPolicyCheck>(&command)
                .is_ok_and(|check| check.argv.first().is_some_and(|arg| !arg.trim().is_empty()));
        if !ordinary {
            return Ok(Some(id));
        }
    }
    Ok(None)
}

/// The Stop survives submission pruning. An edit can continue the same
/// executor's cant series, but only current evidence belongs in its wait.
pub(crate) fn blocker_text_on(
    conn: &Connection,
    task: &str,
    reason: &str,
) -> Result<Option<String>> {
    Ok(db!(conn
        .query_row(
            "SELECT b.detail FROM tasks t JOIN task_blockers b ON b.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND b.reason=?2 AND b.task_id=t.id AND b.gen=t.gen
               AND (t.status='running' OR b.rev=t.rev)",
            params![task, reason],
            |row| row.get(0),
        )
        .optional()))
}

pub(crate) fn blocked_scan_finding_on(conn: &Connection, task: &str) -> Result<Option<String>> {
    Ok(db!(conn.query_row(
        "SELECT r.findings FROM tasks t JOIN check_runs r
         ON r.task_id=t.id AND r.rev=t.rev AND r.gen=t.gen AND r.attempt_id=t.current_attempt_id
         WHERE t.id=?1 AND r.check_id='secret_scan' AND r.status='failed' AND r.reason='secret_found'
           AND r.findings IS NOT NULL
           AND (json_extract(t.result,'$.commit') IS NULL
             OR json_extract(t.result,'$.commit')=json_extract(r.command,'$.tip'))
         ORDER BY r.finished_at DESC,r.id DESC LIMIT 1",
        [task], |row| row.get(0)
    ).optional()))
}

pub(crate) fn task_owner_wait_on(
    conn: &Connection,
    task: &str,
    reason: &str,
) -> Result<eliot_core::api::OwnerWait> {
    if reason == "children" {
        let split: Option<String> = db!(conn
            .query_row(
                "SELECT plan_pending_id FROM tasks WHERE id=?1 AND mode='direct'",
                [task],
                |row| row.get(0),
            )
            .optional())
        .flatten();
        if let Some(plan_id) = split {
            let mut wait = task_owner_wait("analysis_split_draining");
            wait.next_step = format!(
                "Swarm will verify Runtime drain and the terminal receipts before applying approved child plan {plan_id}."
            );
            return Ok(wait);
        }
    }
    let mut wait = task_owner_wait(reason);
    if reason == "done_pending" {
        if let Some((due, detail)) = db!(conn.query_row(
            &format!("SELECT {TASK_DONE_DUE},CASE WHEN json_extract(t.counters,'$.done_wait.seq')=e.seq
                       THEN json_extract(t.counters,'$.done_wait.detail') END
                       {PENDING_TASK_DONE} AND t.id=?1 ORDER BY e.seq DESC LIMIT 1"),
            [task], |row| Ok((row.get(0)?, row.get::<_, Option<String>>(1)?))
        ).optional()) {
            wait.next_at_ms = Some(due);
            if let Some(detail) = detail {
                wait.next_step = format!("{detail}\n\n{}", wait.next_step);
            }
        }
        return Ok(wait);
    }
    if reason == "blocked:owner_stop"
        && db!(conn.query_row(
            &format!("SELECT EXISTS(SELECT 1 {PENDING_TASK_DONE} AND t.id=?1)"),
            [task],
            |row| row.get::<_, bool>(0),
        ))
    {
        wait.next_step = "A task.done submission awaits verification. Resuming the same Attempt will verify it. A replacement Attempt will supersede it.".into();
        return Ok(wait);
    }
    if core::TaskExecutionState::publication_verdict(reason) {
        // Old verdicts have no diagnostic. Never borrow one from another
        // generation, revision or a previous refusal of the same Candidate.
        let detail: Option<(Option<String>, bool)> = db!(conn.query_row(
            "SELECT json_extract(e.data,'$.error_code') || ': ' || json_extract(e.data,'$.error_message'),
                    json_extract(e.data,'$.error_where') IS 'publication.admission.secret_scan'
             FROM tasks t JOIN events e ON e.kind='task.publication_blocked' AND e.source='daemon'
             WHERE t.id=?1 AND json_extract(e.data,'$.task_id')=t.id
               AND json_extract(e.data,'$.rev')=t.rev AND json_extract(e.data,'$.gen')=t.gen
               AND json_extract(e.data,'$.reason')=?2
             ORDER BY e.seq DESC LIMIT 1",
            params![task, reason], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional());
        if let Some((Some(detail), scan)) = detail {
            wait.next_step = format!("{detail}\n\n{}", wait.next_step);
            if scan {
                wait.owner_action = Some("Edit the Task to correct the goal or request clean commits and publication text. Do not resume the unchanged Candidate.".into());
            }
        }
        return Ok(wait);
    }
    if reason == "analysis"
        && db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks t
             JOIN task_analysis_subjects s ON s.task_id=t.id AND s.rev=t.rev AND s.gen=t.gen
             WHERE t.id=?1 AND s.closed_at IS NULL
               AND json_type(s.evidence,'$.previous_manager_stop')='text'
               AND NOT EXISTS (
                 SELECT 1 FROM task_custody_with_workspace c
                 WHERE c.task_id=t.id AND c.gen=t.gen AND c.attempt_id=s.executor_attempt_id
                   AND c.workspace_state='ready' AND c.workspace_json IS NOT NULL
               ))",
            [task],
            |row| row.get::<_, bool>(0),
        ))
    {
        wait.next_step = "The Manager twice stopped without a plan. Analysis is waiting for the retained Manager Workspace; no replacement Manager has been launched.".into();
        return Ok(wait);
    }
    if reason == "analysis"
        && let Some(stop) = analyst_report_repair_on(conn, task)?
    {
        // A missing-report Stop is keyed by its terminal source sequence.
        // Never substitute another turn if that evidence has been pruned.
        let seq = stop
            .strip_prefix(MISSING_REPORT_STOP)
            .and_then(|s| s.parse::<i64>().ok());
        let (rev, raw): (i64, Option<String>) = db!(conn.query_row(
            "SELECT t.rev,json_extract(e.data,'$.provider_restriction') FROM tasks t
             LEFT JOIN task_runtime_intents i ON i.op_id=?2 AND i.task_id=t.id AND i.rev=t.rev AND i.gen=t.gen
             LEFT JOIN events e ON e.seq=?3 AND e.task_id=t.id AND e.task_rev=t.rev AND e.task_gen=t.gen
               AND e.attempt_id=i.attempt_id AND e.current=1 AND e.source='runtime' AND e.native_id IS NOT NULL
               AND e.kind='turn.completed' AND json_extract(e.data,'$.outcome')='failure'
               AND json_extract(e.data,'$.origin')='provider' AND json_type(e.data,'$.provider_restriction')='object'
             WHERE t.id=?1",
            params![task, stop, seq],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ));
        wait.next_step = "Two Analysts stopped without a verdict for this packet.".into();
        if let Some(raw) = raw
            && let Ok(cause) = serde_json::from_str::<core::ProviderRestriction>(&raw)
            && cause.validate().is_ok()
        {
            wait.next_step.push_str(" Last Analyst turn: provider ");
            wait.next_step.push_str(cause.kind.as_str());
            if let Some(status) = cause.http_status {
                wait.next_step.push_str(&format!(" (HTTP {status})"));
            }
            wait.next_step.push('.');
        }
        wait.next_step
            .push_str(" Fix the cause, then confirm the repair before analysis resumes.");
        wait.owner_action = Some(infra_fixed_owner_action(task, rev));
        wait.next_at_ms = None;
        return Ok(wait);
    }
    // The analyst can already be the current Attempt. Use its frozen Stop
    // instead of showing a finding from an earlier done submission.
    if reason == "analysis"
        && let Some(text) = db!(conn
            .query_row(
                "SELECT json_extract(s.evidence,'$.stop.detail') FROM task_analysis_subjects s
             JOIN tasks t ON t.id=s.task_id AND t.rev=s.rev AND t.gen=s.gen
             WHERE t.id=?1 AND s.closed_at IS NULL
               AND json_extract(s.evidence,'$.stop.reason')='blocked:cant'",
                [task],
                |row| row.get::<_, String>(0),
            )
            .optional())
    {
        wait.next_step = format!(
            "The executor reported the same blocker again.\n\n{text}\n\n{}",
            wait.next_step
        );
        return Ok(wait);
    }
    if core::TaskBlocker::is_hold(reason)
        && let Some(text) = blocker_text_on(conn, task, reason)?
    {
        wait.next_step = format!("The executor reported a blocker.\n\n{text}");
        wait.owner_action = Some(
            "Resolve the blocker and resume the Task, or edit the Task to provide new instructions.".into()
        );
        return Ok(wait);
    }
    if (matches!(
        reason,
        "blocked:secret_scan" | "infra:secret_scan" | "infra:cloud_import" | "gate:merge"
    ) || reason.starts_with("integration_"))
        && let Some(id) = unresolved_scanner_on(conn, task)?
    {
        wait.next_step = format!(
            "Scanner CheckRun {id} has no confirmed exit. Swarm will keep the block and will not repeat the scan."
        );
        wait.owner_action = None;
        return Ok(wait);
    }
    if matches!(reason, "blocked:secret_scan" | "infra:secret_scan") {
        let method = if reason == "blocked:secret_scan" {
            "task.resume"
        } else {
            TASK_INFRA_FIXED_METHOD
        };
        let retry: Option<(String, Option<String>)> = db!(conn.query_row(
            "SELECT r.status,coalesce(r.findings,r.reason) FROM tasks t JOIN check_runs r
               ON r.task_id=t.id AND r.rev=t.rev AND r.gen=t.gen AND r.attempt_id=t.current_attempt_id
             JOIN task_admissions a ON a.task_id=t.id AND r.id='secret-scan-retry-'||a.id
             WHERE t.id=?1 AND r.check_id='secret_scan' AND a.method=?2 AND a.principal='owner'
               AND a.control_seq>0 AND a.control_record IS NULL
               AND NOT EXISTS (SELECT 1 FROM task_admissions later WHERE later.task_id=t.id
                   AND later.control_seq>a.control_seq AND later.method IN ('task.stop','task.cancel','task.edit'))
             ORDER BY a.control_seq DESC LIMIT 1",
            params![task,method], |row| Ok((row.get(0)?,row.get(1)?)),
        ).optional());
        match retry
            .as_ref()
            .map(|(status, detail)| (status.as_str(), detail.as_deref()))
        {
            Some(("queued", _)) => {
                wait.next_step =
                    "An Owner-requested scan of the exact result is queued.".to_owned();
                wait.owner_action = None;
            }
            Some(("error", Some(detail))) => {
                wait.next_step = format!(
                    "The scan retry could not complete: {detail}. {}",
                    wait.next_step
                );
                wait.owner_action =
                    Some("After repairing the scanner, request another retry.".to_owned());
            }
            Some(("failed", detail)) => {
                wait.next_step = format!(
                    "The result remains held. {}",
                    detail.unwrap_or("Correct the frozen Git range.")
                );
            }
            None if reason == "blocked:secret_scan" => {
                if let Some(detail) = blocked_scan_finding_on(conn, task)? {
                    wait.next_step = detail;
                    wait.owner_action = Some("Edit the Task to request a corrected result. Resume only to recheck the same frozen range.".into());
                }
            }
            None if reason == "infra:secret_scan" => {
                let detail: Option<String> = db!(conn.query_row(
                    "SELECT r.reason FROM check_runs r JOIN tasks t ON t.id=r.task_id
                     WHERE t.id=?1 AND t.rev=r.rev AND t.gen=r.gen AND t.current_attempt_id=r.attempt_id
                       AND r.id GLOB 'secret-scan-*' AND r.check_id='secret_scan'
                       AND r.status='error' AND r.reason IS NOT NULL
                     ORDER BY r.finished_at DESC,r.id DESC LIMIT 1",
                    [task], |row| row.get(0)
                ).optional());
                if let Some(detail) = detail {
                    wait.next_step = format!("Scan incomplete ({detail}). {}", wait.next_step);
                }
            }
            _ => {}
        }
    }
    if core::TaskRouteWait::from_reason(reason).is_some() {
        let (route, profile, rev): (String, String, i64) = db!(conn.query_row(
            "SELECT json_extract(a.route_binding_json,'$.route_id'),
                    json_extract(a.route_binding_json,'$.process_profile_id'),t.rev
             FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id WHERE t.id=?1",
            [task],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ));
        wait.next_step = format!(
            "Swarm will recheck the retained route {route} and profile {profile} after restoration."
        );
        wait.owner_action = Some(format!(
            "Restore the original route {route} and profile {profile}, or cancel with `swarm task cancel --task-id {task} --expected-rev {rev} --reason route-unavailable`."
        ));
        return Ok(wait);
    }
    if matches!(reason, "cyber_policy" | "cyber_policy_route")
        && let Some(refusal) = latest_task_cyber_policy_refusal_on(conn, task)?
    {
        wait.next_step = format!(
            "Evidence: Attempt {} on route {} received the structured cyber_policy refusal: {}\n\n{}",
            refusal.attempt_id,
            refusal.route_id,
            refusal.message.as_deref().unwrap_or("no message"),
            wait.next_step
        );
        return Ok(wait);
    }
    if reason == "infra:cloud_import" {
        wait.next_at_ms = db!(conn
            .query_row(
                "SELECT rr.next_poll_at_ms FROM tasks t JOIN task_remote_runtimes rr
             ON rr.swarm_task_id=t.id AND rr.rev=t.rev AND rr.gen=t.gen
             AND rr.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND rr.state_class='terminal_ok' AND rr.terminal_id IS NOT NULL
               AND rr.result_oid IS NOT NULL AND rr.orphan=0",
                [task],
                |row| row.get(0),
            )
            .optional());
    } else if matches!(reason, "infra" | "children" | "analysis") {
        if reason == "infra" {
            let rev = db!(
                conn.query_row("SELECT rev FROM tasks WHERE id=?1", [task], |row| row
                    .get(0))
            );
            wait.owner_action = Some(infra_fixed_owner_action(task, rev));
            if let Some(deadline) = task_infra_probe_deadline_on(conn, task)? {
                wait.next_at_ms = Some(deadline);
                wait.owner_action = None;
                wait.next_step =
                    "Swarm will recheck the approved origin/main base before another claim.".into();
            }
        }
        if wait.next_at_ms.is_none()
            && let Some(retry) = task_infra_retry_on(conn, task)?
            && retry.pending()
        {
            let step = match (reason, retry.kind) {
                ("infra", InfraRetryKind::Checking) => {
                    "Swarm will retry outstanding checks on the frozen result after custody closes."
                }
                ("infra", InfraRetryKind::Integration) => {
                    "Publication was not sent. Swarm will recheck custody and the Candidate before fresh admission."
                }
                ("infra", InfraRetryKind::Launch) => {
                    "Swarm will recheck launch admission after prior custody closes."
                }
                ("analysis", InfraRetryKind::Analysis) | ("children", InfraRetryKind::Children) => {
                    "Swarm will recheck assignment on the same subject after custody closes."
                }
                _ => return Ok(wait),
            };
            if let Some((route, detail)) = retry.failed_profile
                && retry.next_at.is_none()
            {
                wait.next_step = format!("Launch failed on {route}: {detail}");
                wait.owner_action = Some(if detail.starts_with(HANDOFF_WITHHELD) {
                    format!(
                        "Recover a clean copy locally, cancel with `swarm task cancel --task-id {task} --expected-rev {} --reason withheld-commit`, then start a new Task.",
                        retry.rev
                    )
                } else {
                    infra_fixed_owner_action(task, retry.rev)
                });
                return Ok(wait);
            }
            wait.next_at_ms = retry.next_at;
            wait.owner_action = None;
            wait.next_step = step.into();
            if retry.kind == InfraRetryKind::Integration {
                return Ok(wait);
            }
        }
    }
    let result_evidence = match reason {
        "infra" => task_result_wait_on(
            conn,
            task,
            &[
                "task.result_rejected",
                "task.result_unavailable",
                "task.check_infra",
            ],
        )?,
        "analysis" => task_result_wait_on(conn, task, &["task.checks_red", "task.false_done"])?,
        _ => None,
    };
    if let Some((rev, mut detail)) = result_evidence {
        if detail.starts_with(LEGACY_SCOPE_FINDING) {
            if reason == "infra" {
                let scope = task_scope_at_revision(conn, task, rev)?;
                detail.push_str(&format!("\nTask write scope: {}", scope.join(", ")));
                wait.next_step = "Wait for a corrected Task write scope.".to_owned();
            }
            let action = "Edit the Task if its write scope is incorrect.";
            wait.owner_action = Some(match wait.owner_action {
                Some(next) => format!("{action} {next}"),
                _ => action.to_owned(),
            });
        }
        wait.next_step = format!("Evidence: {detail}\n\n{}", wait.next_step);
    } else if reason != "queued" {
        let mut detail: String = db!(conn.query_row(
            "SELECT CASE ?2
                WHEN 'infra' THEN 'An infrastructure receipt requires attention.'
                WHEN 'provider' THEN COALESCE('Provider hold ' || t.provider_wait_scope || '.',
                    'The selected route could not start or continue.')
                WHEN 'dependency' THEN COALESCE('Waiting for ' || (
                    SELECT GROUP_CONCAT(dep.value, ', ') FROM json_each(t.depends) dep
                    WHERE NOT EXISTS(SELECT 1 FROM tasks d WHERE d.id=dep.value AND d.status='done')
                ) || '.', 'Dependency admission is pending.')
                WHEN 'children' THEN CASE WHEN t.plan_ready=0 THEN 'The current revision needs a child plan.'
                    ELSE printf('Current children: %d.',json_array_length(t.children)) END
                ELSE COALESCE('Gate ' || json_extract(t.gate_wait,'$.id') || '.',
                    'Task revision ' || t.rev || COALESCE(', Attempt ' || t.current_attempt_id,'') || '.')
             END FROM tasks t WHERE t.id=?1",
            params![task, reason],
            |row| row.get(0),
        ));
        if reason == "infra" {
            let last: Option<String> = conn
                .query_row(
                    "SELECT json_extract(i.reason,'$.wait.detail')
                     FROM task_runtime_intents i JOIN tasks t ON t.id=i.task_id
                     WHERE i.task_id=?1 AND i.kind='start' AND i.gen=t.gen
                       AND json_valid(i.reason)
                       AND json_extract(i.reason,'$.wait.detail') IS NOT NULL
                     ORDER BY i.updated_at DESC,i.op_id DESC LIMIT 1",
                    [task],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if let Some(last) = last {
                detail.push_str(&format!(" Last launch failure: {last}"));
                if let Some(action) = &mut wait.owner_action {
                    action.push_str(&format!(" Last recorded failure: {last}"));
                }
            }
        }
        wait.next_step = format!("Evidence: {detail}\n\n{}", wait.next_step);
    }
    Ok(wait)
}
