//! Project the existing Task and CheckRun evidence for Owner waits.
use super::*;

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
            "SELECT json_extract(e.data,'$.detail') FROM tasks t JOIN events e
           ON json_extract(e.data,'$.scope.task')=t.id
         WHERE t.id=?1 AND e.kind='task.stop' AND e.source='daemon'
           AND json_extract(e.data,'$.scope.gen')=t.gen
           AND (t.status='running' OR json_extract(e.data,'$.scope.rev')=t.rev)
           AND json_extract(e.data,'$.scope.attempt_id')=t.current_attempt_id
           AND json_extract(e.data,'$.reason')=?2
         ORDER BY e.seq DESC LIMIT 1",
            params![task, reason],
            |row| row.get(0),
        )
        .optional()))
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
            "SELECT r.status,r.reason FROM tasks t JOIN check_runs r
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
            Some(("failed", _)) => {
                wait.next_step = "The retry still finds a problem in the frozen Git range. The result remains held.".to_owned();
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
    if let Some(route_wait) = core::TaskRouteWait::from_reason(reason) {
        let (route, profile, rev): (String, String, i64) = db!(conn.query_row(
            "SELECT json_extract(a.route_binding_json,'$.route_id'),
                    json_extract(a.route_binding_json,'$.process_profile_id'),t.rev
             FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id WHERE t.id=?1",
            [task],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ));
        wait.next_step = match route_wait {
            core::TaskRouteWait::Missing => format!(
                "Retained route {route} is absent from the accepted routes. Swarm will recheck it after restoration."
            ),
            core::TaskRouteWait::Qualification => format!(
                "Route {route} cannot resume with the original profile {profile}. Swarm will recheck that revision automatically. Qualifying a changed profile cannot update this Attempt."
            ),
        };
        wait.owner_action = Some(format!(
            "Restore the original route {route} and profile {profile}. If only the executable changed, requalify that original route. Otherwise cancel with `swarm task cancel --task-id {task} --expected-rev {rev} --reason route-unavailable`."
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
    if reason == "auth_required" {
        let has_resume = db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='held' AND held_reason='auth_required')",
            [task],
            |row| row.get::<_, bool>(0),
        ));
        if !has_resume {
            wait.owner_action = None;
        }
    }
    if reason == "integration_workflow_changed" {
        let rev: i64 = db!(
            conn.query_row("SELECT rev FROM tasks WHERE id=?1", [task], |row| row
                .get(0))
        );
        wait.owner_action = Some(format!(
            "Restore a compatible workflow or re-admit this queued Task for fresh checks and review. \
             To re-admit, run `swarm task stop --task-id {task} --expected-rev {rev} --reason readmit` to release its FIFO ticket. \
             Wait for blocked:owner_stop before editing. Save the full definition from `swarm task get --task-id {task} --section definition` (the text field) as task.json. \
             Run `swarm task edit --task-id {task} --expected-rev {rev} --definition task.json` to invalidate the old result. \
             Use the applied revision in `swarm task resume --task-id {task} --expected-rev <new-rev>` to return the Task to Ready."
        ));
    } else if reason == "infra:cloud_import" {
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
    } else if reason == "infra" {
        let rev = db!(
            conn.query_row("SELECT rev FROM tasks WHERE id=?1", [task], |row| row
                .get::<_, i64>(0))
        );
        wait.owner_action = Some(infra_fixed_owner_action(task, rev));
        if let Some(deadline) = task_infra_probe_deadline_on(conn, task)? {
            wait.next_at_ms = Some(deadline);
            wait.next_step =
                "Swarm will recheck the approved origin/main base before another claim.".to_owned();
        } else if let Some(retry) = task_infra_retry_on(conn, task)?
            && retry.next_at.is_some()
        {
            wait.next_at_ms = retry.next_at;
            wait.next_step = match retry.kind {
                InfraRetryKind::Checking => "Swarm will retry the outstanding checks on the same frozen result after prior custody closes.",
                _ => "Swarm will recheck admission for one bounded launch after prior custody closes.",
            }.to_owned();
        }
    } else if (matches!(reason, "analysis" | "children") || reason.starts_with("integration_"))
        && let Some(retry) = task_infra_retry_on(conn, task)?
        && retry.next_at.is_some()
    {
        wait.next_at_ms = retry.next_at;
        wait.next_step = match retry.kind {
            InfraRetryKind::Analysis => "Swarm will recheck analyst admission on the same subject after prior custody closes.",
            InfraRetryKind::Children => "Swarm will recheck manager admission after prior custody closes.",
            InfraRetryKind::Integration => "Swarm will reset the exhausted auxiliary series after sender custody closes. Origin reconciliation continues on the recorded step.",
            InfraRetryKind::Launch | InfraRetryKind::Checking => return Ok(wait),
        }.to_owned();
        wait.owner_action = Some(infra_fixed_owner_action(task, retry.rev));
    }
    let result_evidence = match reason {
        "infra" => task_result_wait_on(conn, task, "task.result_unavailable", "task.check_infra")?,
        "analysis" => task_result_wait_on(conn, task, "task.checks_red", "task.false_done")?,
        "integration_unexpected" => db!(conn.query_row(
            "SELECT t.rev,json_extract(e.data,'$.detail') FROM tasks t
             JOIN integration_steps s ON s.task_id=t.id AND s.rev=t.rev AND s.gen=t.gen
             JOIN events e ON e.kind='task.step_unexpected' AND json_extract(e.data,'$.step_id')=s.id
             WHERE t.id=?1 AND s.state='failed' AND s.outcome='unexpected' AND s.updated_at=t.updated_at
               AND json_type(e.data,'$.detail')='text' ORDER BY e.seq DESC LIMIT 1",
            [task], |row| Ok((row.get(0)?,row.get(1)?)),
        ).optional()),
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
                WHEN 'infra' THEN CASE WHEN json_extract(t.counters,'$.launch_failures')>0
                    THEN printf('Recorded launch failures: %d.',json_extract(t.counters,'$.launch_failures'))
                    ELSE 'An infrastructure receipt requires attention.' END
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
                wait.owner_action = Some(match wait.owner_action.take() {
                    Some(action) => format!("{action} Last recorded failure: {last}"),
                    None => format!("Last recorded failure: {last}"),
                });
            }
        }
        wait.next_step = format!("Evidence: {detail}\n\n{}", wait.next_step);
    }
    Ok(wait)
}
