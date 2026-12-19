use super::*;

pub(crate) const TASK_INFRA_FIXED_METHOD: &str = "task.infra_fixed";

pub(crate) const TASK_REPLACEMENT_DISK_WAIT: &str = "replacement_disk_reserve";

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum InfraRetryKind {
    Launch,
    Checking,
    Analysis,
    Children,
    Integration,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct InfraRetry {
    pub rev: i64,
    pub kind: InfraRetryKind,
    pub failures: u32,
    pub next_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_profile: Option<(String, String)>,
}

// A queued retry may race with later custody evidence. The transaction that
// consumes the retry repeats this predicate immediately before admission.
pub(crate) const INFRA_TASK_CUSTODY_OPEN: &str = "EXISTS (
    SELECT 1 FROM task_attempts a LEFT JOIN task_custody_with_workspace c ON c.attempt_id=a.attempt_id
    WHERE a.attempt_id=t.current_attempt_id AND a.task_id=t.id AND (
        a.status IN ('starting','running','stopping')
        OR (a.status='lost' AND a.native_work<>'confirmed_absent')
        OR c.attempt_id IS NULL OR c.workspace_state NOT IN ('not_reserved','ready','removed')
        OR (a.status IN ('parked','stopped') AND c.stop_proof_json IS NULL)
        OR EXISTS (SELECT 1 FROM task_runtime_intents i WHERE i.attempt_id=a.attempt_id
            AND (i.state IN ('sending','unknown') OR (i.kind='stop' AND i.state='planned')))))";

// Start at the exact role Attempt, then use the observation PK prefix and
// deterministic Stop operation PK. Analyst exit restores the executor pointer.
macro_rules! auxiliary_report_missing {
    () => {
        "EXISTS (SELECT 1 FROM task_counter_observations o
          JOIN task_runtime_intents i ON i.op_id='missing-report-stop-' || o.source_seq
          JOIN task_attempt_custody c ON c.attempt_id=o.attempt_id
          WHERE o.attempt_id=(SELECT a.attempt_id FROM task_attempts a
            WHERE a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev
              AND a.role=CASE t.held_reason WHEN 'analysis' THEN 'analyst' WHEN 'children' THEN 'manager' END
            ORDER BY a.n DESC LIMIT 1)
            AND o.task_id=t.id AND o.gen=t.gen AND o.rev=t.rev
            AND i.attempt_id=o.attempt_id AND i.task_id=t.id AND i.gen=t.gen AND i.rev=t.rev
            AND i.kind='stop' AND i.state='confirmed_absent' AND i.source_state='closed'
            AND c.task_id=t.id AND c.gen=t.gen AND c.stop_proof_json IS NOT NULL
            AND CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.reason') ELSE i.reason END
              ='missing_report')"
    };
}

pub(crate) const TASK_AUXILIARY_REPORT_MISSING: &str = auxiliary_report_missing!();

pub(crate) fn auxiliary_report_missing_on(conn: &Connection, task: &str) -> Result<bool> {
    Ok(db!(conn.query_row(
        concat!(
            "SELECT ",
            auxiliary_report_missing!(),
            " FROM tasks t WHERE t.id=?1"
        ),
        [task],
        |row| row.get(0),
    )))
}

pub(crate) fn auxiliary_report_repair_required_on(
    conn: &Connection,
    task: &str,
    reason: &str,
) -> Result<bool> {
    Ok(matches!(reason, "analysis" | "children")
        && task_aux_restarts_on(conn, task)? >= 3
        && auxiliary_report_missing_on(conn, task)?)
}

pub(crate) const TASK_LOCAL_INFRA_RETRIES: &str = concat!("SELECT t.id AS task_id,
       json_extract(t.counters,'$.infra_retry.next_at') AS deadline
    FROM tasks t WHERE t.status='held' AND json_extract(t.counters,'$.infra_retry.rev')=t.rev
      AND json_extract(t.counters,'$.infra_retry.next_at') IS NOT NULL
      AND CASE json_extract(t.counters,'$.infra_retry.kind')
        WHEN 'launch' THEN t.held_reason='infra'
        WHEN 'checking' THEN t.held_reason='infra'
        WHEN 'analysis' THEN t.held_reason='analysis' AND NOT ", auxiliary_report_missing!(), "
        WHEN 'children' THEN t.held_reason='children' AND t.plan_ready=0 AND t.plan_pending_id IS NULL
          AND NOT ", auxiliary_report_missing!(), "
        WHEN 'integration' THEN t.held_reason='infra' OR t.held_reason GLOB 'integration_*'
        ELSE 0 END");

// An unsent publication has closed its step. Auxiliary restart recovery
// instead needs the original step to remain open for reconciliation.
pub(crate) const TASK_INTEGRATION_RETRY_READY: &str = "CASE WHEN t.held_reason='infra' THEN
    NOT EXISTS(SELECT 1 FROM integration_steps s
      WHERE s.task_id=t.id AND s.kind<>'cleanup' AND s.state IN ('sending','unknown','planned'))
    ELSE EXISTS(
    SELECT 1 FROM integration_steps s WHERE s.task_id=t.id AND s.rev=t.rev AND s.gen=t.gen
     AND s.state IN ('sending','unknown','planned')
    ) AND NOT EXISTS(SELECT 1 FROM integration_steps s WHERE s.task_id=t.id
      AND s.sender_armed=1 AND s.state IN ('sending','unknown','planned')) END";

pub(crate) const LEGACY_LOCAL_INFRA_KIND: &str = concat!("CASE
    WHEN t.held_reason='infra' AND t.prev_status='checking' AND t.result IS NOT NULL THEN 'checking'
    WHEN t.held_reason='infra' AND json_extract(t.counters,'$.launch_failures')>=3
      AND COALESCE(t.prev_status,'ready') IN ('claimed','ready','running') THEN 'launch'
    WHEN t.held_reason='analysis' AND json_extract(t.counters,'$.aux_restarts')>=3
      AND NOT ", auxiliary_report_missing!(), " THEN 'analysis'
    WHEN t.held_reason='children' AND t.plan_ready=0 AND t.plan_pending_id IS NULL
      AND json_extract(t.counters,'$.aux_restarts')>=3
      AND NOT ", auxiliary_report_missing!(), " THEN 'children'
    WHEN t.held_reason GLOB 'integration_*' AND json_extract(t.counters,'$.aux_restarts')>=3 THEN 'integration'
    ELSE NULL END");

pub(crate) fn task_infra_retry_on(conn: &Connection, task: &str) -> Result<Option<InfraRetry>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(counters,'$.infra_retry') FROM tasks WHERE id=?1 AND
           json_extract(counters,'$.infra_retry.rev')=rev",
            [task],
            |row| row.get(0),
        )
        .optional())
    .flatten();
    raw.as_deref().map(decode).transpose()
}

pub(crate) fn task_infra_custody_open_on(conn: &Connection, task: &str) -> Result<bool> {
    Ok(db!(conn.query_row(
        &format!("SELECT {INFRA_TASK_CUSTODY_OPEN} FROM tasks t WHERE id=?1"),
        [task],
        |row| row.get(0)
    )))
}

pub(crate) fn task_aux_restarts_on(conn: &Connection, task: &str) -> Result<u32> {
    Ok(db!(conn.query_row(
        "SELECT COALESCE(json_extract(counters,'$.aux_restarts'),0) FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0)
    )))
}

pub(crate) fn infra_fixed_owner_action(task: &str, rev: i64) -> String {
    format!(
        "After repairing the reported failure, run `swarm task infra-fixed --task-id {task} --expected-rev {rev} --id <ULID>`."
    )
}

// Select only the current failed start. A string match supports old holds
// written before workspace_base was recorded as typed evidence.
pub(crate) const TASK_INFRA_PROBES: &str = "
    SELECT t.id AS task_id,t.project_id,i.scope_json,i.reason,
           CASE WHEN json_valid(i.reason) THEN json_extract(i.reason,'$.wait.retry_at_ms') END AS deadline,
           a.status IN ('stopped','lost') AND i.state IN ('refused','superseded','confirmed_absent')
             AND NOT EXISTS(SELECT 1 FROM task_runtime_intents p
               WHERE p.task_id=t.id AND p.attempt_id=a.attempt_id AND
                 (p.state IN ('sending','unknown') OR (p.kind='stop' AND p.state='planned'))) AS closed
    FROM tasks t JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen
      AND a.attempt_id=t.current_attempt_id AND a.authorized_rev=t.rev AND a.role='executor'
    JOIN task_custody_with_workspace c ON c.task_id=t.id AND c.gen=t.gen AND c.attempt_id=a.attempt_id
    JOIN task_runtime_intents i ON i.op_id=(
        SELECT newest.op_id FROM task_runtime_intents newest
        WHERE newest.task_id=t.id AND newest.gen=t.gen AND newest.attempt_id=a.attempt_id
          AND newest.rev=t.rev AND newest.kind='start'
        ORDER BY newest.created_at DESC,newest.op_id DESC LIMIT 1)
    WHERE t.status='held' AND t.held_reason='infra' AND c.workspace_state='not_reserved'
      AND (t.prev_status IS NULL OR t.prev_status IN ('ready','claimed'))
      AND (a.status<>'lost' OR a.native_work='confirmed_absent')
      AND CASE WHEN json_valid(i.reason) THEN (
        json_extract(i.reason,'$.wait.workspace_base')=1 OR
        trim(substr(json_extract(i.reason,'$.wait.detail'),
          instr(json_extract(i.reason,'$.wait.detail'),':')+1)) IN (
          'Configure an approved origin publication endpoint for the change Task',
          'Swarm could not fetch the Project''s approved origin/main'
        )) ELSE 0 END";

/// `tasks.provider_wait_scope` marker for a Task held by a cyber-policy
/// refusal. It names no Hold; route Holds use `route:`/`account-id:` scopes.
pub(crate) const CYBER_POLICY_WAIT: &str = "cyber_policy";
/// Owner wait while the one allowed reroute has no eligible fallback route.
pub(crate) const CYBER_POLICY_ROUTE_WAIT: &str = "cyber_policy_route";
/// Durable record of each executor cyber-policy refusal and its decision.
pub const TASK_CYBER_POLICY_REFUSED: &str = "task.cyber_policy_refused";

/// The retained executor refusal behind a Task's cyber-policy provider wait.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskCyberPolicyRefusal {
    pub seq: i64,
    pub ts: i64,
    pub task_id: String,
    pub attempt_id: String,
    pub turn_id: String,
    pub route_id: String,
    pub message: Option<String>,
    /// A refusal after the one allowed reroute at this revision ends final.
    pub r#final: bool,
}

/// Latest refusal recorded for the Task's current revision, regardless of
/// its current status. Replacement authority stays bound to this exact record.
pub(crate) fn latest_task_cyber_policy_refusal_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<TaskCyberPolicyRefusal>> {
    Ok(db!(conn
        .query_row(
            "SELECT e.seq,json_extract(e.data,'$.attempt_id'),json_extract(e.data,'$.turn_id'),
                json_extract(e.data,'$.route_id'),json_extract(e.data,'$.message'),
                json_extract(e.data,'$.final'),e.ts
             FROM tasks t JOIN events e INDEXED BY events_kind ON e.kind=?2
               AND json_extract(e.data,'$.task_id')=t.id AND json_extract(e.data,'$.rev')=t.rev
               AND json_extract(e.data,'$.auxiliary') IS NOT 1
             WHERE t.id=?1 ORDER BY e.seq DESC LIMIT 1",
            params![task, TASK_CYBER_POLICY_REFUSED],
            |row| Ok(TaskCyberPolicyRefusal {
                seq: row.get(0)?,
                task_id: task.to_owned(),
                attempt_id: row.get(1)?,
                turn_id: row.get(2)?,
                route_id: row.get(3)?,
                message: row.get(4)?,
                r#final: row.get(5)?,
                ts: row.get(6)?,
            }),
        )
        .optional()))
}

/// The refusal a Task is currently held on, if its provider wait is a cyber-policy refusal.
pub(crate) fn task_cyber_policy_wait_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<TaskCyberPolicyRefusal>> {
    let waiting: bool = db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='held'
           AND held_reason='provider' AND provider_wait_scope=?2)",
        params![task, CYBER_POLICY_WAIT],
        |row| row.get(0),
    ));
    if !waiting {
        return Ok(None);
    }
    latest_task_cyber_policy_refusal_on(conn, task)
}

impl Store {
    /// The cyber-policy refusal behind a Task's current provider wait.
    pub fn task_cyber_policy_refusal(&self, task: &str) -> Result<Option<TaskCyberPolicyRefusal>> {
        self.ensure_committed_reads()?;
        task_cyber_policy_wait_on(&self.connection, task)
    }
}

pub(crate) fn sync_task_wait_tx(
    tx: &Transaction<'_>,
    task: &str,
    reason: Option<&str>,
    now: i64,
) -> Result<()> {
    let wait = reason
        .map(|reason| task_owner_wait_on(tx, task, reason))
        .transpose()?;
    sync_task_notice_tx(tx, &format!("task:{task}"), wait.as_ref(), now)
}

const PUBLICATION_RECHECK: &str =
    "Swarm will recheck the saved candidate when the workflow or publication settings change.";

pub(super) fn task_owner_wait(reason: &str) -> eliot_core::api::OwnerWait {
    let (next_step, owner_action) = match reason {
        "done_pending" => (
            "Swarm will verify the latest task.done submission before starting checks or review.",
            None,
        ),
        "queued" => (
            "The integrator will prepare this change when its repository is available.",
            None,
        ),
        "integration_unknown" => (
            "Swarm will read the recorded origin ref again before allowing another push in this repository.",
            None,
        ),
        "integration_workflow_changed" => (
            "Swarm is rerunning checks under the updated workflow. The change keeps its queue ticket.",
            None,
        ),
        "integration_preflight" => (
            PUBLICATION_RECHECK,
            Some(
                "Inspect the frozen Candidate, check and review evidence, and approved origin endpoint.",
            ),
        ),
        "integration_target_configuration" => (
            PUBLICATION_RECHECK,
            Some(
                "Check the Project registration, approved publication origin, main ref and selected Git credential helper.",
            ),
        ),
        "integration_target_access" => (
            "Swarm will retry the bounded read of the approved Git endpoint and ref.",
            None,
        ),
        "integration_sender_access" => (
            "Swarm will reconcile the original send against its recorded Git ref before authorizing another push.",
            None,
        ),
        "integration_owner_gate" | "gate:merge" => (
            "Swarm will recheck the approved Candidate, current policy and target before sending.",
            Some(
                "Read the current Gate with swarm task gate. Use swarm task gate-decide to approve or reject it.",
            ),
        ),
        "integration_hardened_forge_steps" => (
            PUBLICATION_RECHECK,
            Some("Select main-only Task publication for the hardened route."),
        ),
        "integration_hardened_target" => (
            PUBLICATION_RECHECK,
            Some("Set the approved origin to the configured github.com repository and main ref."),
        ),
        "integration_hardened_credential" => (
            PUBLICATION_RECHECK,
            Some("Restore the approved GitHub credential, App JWT or installation permissions."),
        ),
        "integration_hardened_scope" => (
            PUBLICATION_RECHECK,
            Some(
                "Use an approved credential with a verifiable repository write scope, or select a scoped App installation.",
            ),
        ),
        "integration_hardened_os" | "integration_hardened_network" => (
            PUBLICATION_RECHECK,
            Some("Select a publication deployment with evidence for the requested isolation."),
        ),
        "integration_hardened_merge" => (
            PUBLICATION_RECHECK,
            Some("Select a target where the expected-old direct update is allowed."),
        ),
        "integration_hardened_policy" => (
            PUBLICATION_RECHECK,
            Some(
                "Restore complete ruleset and bypass read access and verify the protections on main.",
            ),
        ),
        "integration_hardened_visibility" => (
            PUBLICATION_RECHECK,
            Some(
                "Use an approved policy reader with write access to every applicable ruleset so GitHub returns the actor lists.",
            ),
        ),
        "integration_hardened_bypass" => (
            PUBLICATION_RECHECK,
            Some("Choose a target with no bypass actors under the supported hardened policy."),
        ),
        "integration_preparing" => (
            "Swarm will read origin/main and prepare and check the Candidate before sending.",
            None,
        ),
        "integration_readback" => (
            "Swarm will read the recorded origin ref to establish the outcome of this push.",
            None,
        ),
        "integration_forge_readback" => (
            "Swarm will read the recorded branch or pull request before sending another publication step.",
            None,
        ),
        "integration_forge_conflict" => (
            PUBLICATION_RECHECK,
            Some(
                "Inspect the pull request on the owned head and restore the expected publication binding.",
            ),
        ),
        "integration_forge_unreadable" => (
            "Swarm will retry a bounded read of the recorded branch or pull request.",
            None,
        ),
        "integration_ci_configuration" => (
            PUBLICATION_RECHECK,
            Some(
                "Configure the approved GitHub repository and enable owned branch publication for this project.",
            ),
        ),
        "integration_ci_hardened" => (
            PUBLICATION_RECHECK,
            Some(
                "Select a publication route that supports external CI before enabling this policy.",
            ),
        ),
        "integration_ci_pending" | "integration_ci_missing" => (
            "Swarm will read the required CI results for the exact published OID at the next probe.",
            None,
        ),
        "integration_ci_unreadable" => {
            ("Swarm will retry a bounded GitHub read for this OID.", None)
        }
        "integration_ci_failed" | "integration_ci_producer" => (
            "Swarm will check for new CI evidence on the same published OID.",
            None,
        ),
        "integration_origin_unreadable" => (
            "Swarm will retry reading origin/main and hold the Task at its integration deadline if the read still fails. Only this repository's publication queue is waiting.",
            None,
        ),
        reason if eliot_core::TaskExecutionState::publication_verdict(reason) => (
            "Publication stopped before the change reached main.",
            Some(
                "Inspect the integration events. Use swarm task resume to retry publication or swarm task cancel to cancel the Task.",
            ),
        ),
        "gate" => (
            "Read the saved report to decide the acceptance Gate.",
            Some("Approve or reject the saved report."),
        ),
        "provider" => ("Recheck this Task when its provider Hold is lifted.", None),
        "infra" => (
            "Swarm will keep the Task held until the recorded infrastructure failure is resolved.",
            None,
        ),
        "infra:secret_scan" => (
            "The Task stays held until its frozen range can be scanned.",
            Some(
                "Install Betterleaks v2 on the daemon's PATH if missing, or repair the installation and frozen base configuration.",
            ),
        ),
        "infra:cloud_import" => (
            "Swarm will retry the same terminal result before admitting a Candidate.",
            None,
        ),
        "blocked:secret_scan" => (
            "The affected range is held before review, analysis, or publication.",
            Some(
                "Remove the secret from the candidate commit range and rotate the exposed credential.",
            ),
        ),
        "children" => ("Recheck after child planning or a child outcome.", None),
        "dependency" => ("Recheck when the dependency changes.", None),
        "analysis" => (
            "Park the executor, then assign an analyst when custody and route capacity permit.",
            None,
        ),
        "gate:manager_claim" => (
            "Wait for the Owner to assign a manager.",
            Some("Call task.manager.start with the Task ID and current expected_rev."),
        ),
        "gate:claim" => (
            "Wait for the claim decision before assigning the executor.",
            Some("Review the proposed Task claim."),
        ),
        "claim_gate_approval" => (
            "The edited Task waits for approval of its exact revision before the retained Attempt can start.",
            Some("Read the current Task Gate and approve or reject it."),
        ),
        "claim_gate_approved" => (
            "Swarm will recheck the approved route, dependencies, writer scope and capacity before claiming.",
            None,
        ),
        "claim_gate_rejected" => (
            "Swarm will wait for a changed claim basis or a Task edit.",
            None,
        ),
        "retained_claim_gate_approved" => (
            "The exact edited revision is approved; Swarm will dispatch the retained Attempt.",
            None,
        ),
        "retained_claim_gate_rejected" => (
            "The retained Attempt will not start; edit the Task to request a new Gate or wait for its original claim deadline.",
            None,
        ),
        "replacement_gate_rejected" => ("Swarm will wait for a changed replacement basis.", None),
        "replacement_route" => (
            "Swarm will recheck the configured replacement route and prior writer custody.",
            None,
        ),
        "cyber_policy" => (
            "OpenAI refused the executor turn under its cyber policy after the one reroute allowed for this Task revision. Swarm will not reroute it again.",
            Some("Edit or cancel the Task."),
        ),
        "cyber_policy_route" => (
            "Swarm will continue on the first route in the refused route's fallback list whose qualified profile has a model/list-verified cyber access program.",
            Some(
                "Add a qualified route with an approved cyber access program to the refused route's fallback list, or edit or cancel the Task.",
            ),
        ),
        "review_custody" => (
            "Swarm will assign a reviewer when the previous Runtime has drained.",
            None,
        ),
        "review_admission" => (
            "Swarm will assign a reviewer when custody, a qualified route and capacity permit.",
            None,
        ),
        "review_verdict" => (
            "Swarm will request a missing verdict once, then check other eligible review paths after the reviewer stops.",
            None,
        ),
        "review_route" => (
            "Swarm will retry reviewer admission when a qualified route has capacity.",
            None,
        ),
        "review_independent_route" => (
            "Swarm will retry reviewer admission when a different qualified model has capacity.",
            None,
        ),
        "review_scan_pending" => (
            "Swarm will admit a reviewer after the frozen Candidate has an exact clean secret scan.",
            None,
        ),
        "gate:dependency" => (
            "Swarm will use the committed dependency graph until the edit is approved.",
            Some("Read the exact edit and approve or reject it with swarm task gate-decide."),
        ),
        "analysis_split_draining" => (
            "Swarm will apply the approved child plan after proving Runtime drain and final accounting.",
            None,
        ),
        "gate:analysis_verdict" | "gate:replace_executor" | "gate:accept_review" => (
            "Drain the assigned role and retain the verdict for a gate decision.",
            Some("Review the proposed verdict."),
        ),
        "blocked:unclear" => (
            "Wait for an updated Task definition.",
            Some("Edit the Task to clarify the request or its constraints."),
        ),
        core::TASK_REMOTE_INPUT_WAIT => (
            "Swarm will keep this Attempt reserved and poll the same Copilot session.",
            Some("Respond in the bound Copilot task, or cancel this Swarm Task."),
        ),
        "blocked:owner_stop" => (
            "The Task waits for the Owner to lift the stop.",
            Some("Review the Task before lifting the stop."),
        ),
        "blocked:permission" => (
            "Wait for the required permission.",
            Some("Review the reported operation and grant the required permission if appropriate."),
        ),
        _ => (
            "Wait until the recorded Task blocker is resolved.",
            Some("Read the Task and resolve the reported blocker."),
        ),
    };
    let reason = if reason == "gate:merge" {
        "integration_owner_gate"
    } else {
        reason
    };
    eliot_core::api::OwnerWait {
        reason: reason.to_owned(),
        next_step: next_step.to_owned(),
        next_at_ms: None,
        owner_action: owner_action.map(str::to_owned),
    }
}

pub(super) const LEGACY_SCOPE_FINDING: &str = "Task result changes paths outside its write scope";

pub(super) fn task_result_wait_on(
    conn: &Connection,
    task: &str,
    kinds: &[&str],
) -> Result<Option<(i64, String)>> {
    Ok(db!(conn
        .query_row(
            "SELECT json_extract(submitted.data,'$.scope.rev'),
                COALESCE(json_extract(e.data,'$.code') || ': ', '') ||
                COALESCE(json_extract(e.data,'$.detail'),json_extract(e.data,'$.reason'))
         FROM tasks t JOIN events submitted ON submitted.seq=t.done_seq
         JOIN events e ON e.seq>submitted.seq
         WHERE t.id=?1 AND submitted.kind='task.done_submitted' AND submitted.source='daemon'
           AND e.source='daemon' AND e.kind IN (SELECT value FROM json_each(?2))
           AND json_extract(e.data,'$.scope.task')=t.id
           AND json_extract(e.data,'$.scope.gen')=t.gen
           AND json_extract(e.data,'$.scope')=json_extract(submitted.data,'$.scope')
           AND COALESCE(json_extract(e.data,'$.submission_seq'),t.done_seq)=t.done_seq
           AND NOT EXISTS (
               SELECT 1 FROM task_runtime_intents i
                WHERE i.task_id=t.id AND i.gen=t.gen AND i.kind='start'
                  AND i.rev>json_extract(submitted.data,'$.scope.rev')
           )
           AND COALESCE(json_extract(e.data,'$.detail'),json_extract(e.data,'$.reason')) IS NOT NULL
         ORDER BY e.seq DESC LIMIT 1",
            params![task, json!(kinds).to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()))
}

pub(super) fn task_scope_at_revision(
    conn: &Connection,
    task: &str,
    rev: i64,
) -> Result<Vec<String>> {
    let raw: String = db!(conn.query_row(
        "SELECT json_extract(definition,'$.scope') FROM export_pending WHERE task_id=?1 AND rev=?2",
        params![task, rev],
        |row| row.get(0),
    ));
    decode(&raw)
}

pub(crate) fn legacy_task_scope_repaired_on(
    conn: &Connection,
    task: &str,
    scope: &[String],
) -> Result<bool> {
    let Some((rev, detail)) = task_result_wait_on(conn, task, &["task.result_unavailable"])? else {
        return Ok(false);
    };
    // Only the complete, pre-fix scope finding can release this legacy hold.
    // The result remains superseded; any new submission is verified normally.
    let Some((header, paths)) = detail.split_once('\n') else {
        return Ok(false);
    };
    let Some(count) = header
        .strip_prefix(LEGACY_SCOPE_FINDING)
        .and_then(|suffix| suffix.strip_prefix(" ("))
        .and_then(|suffix| suffix.strip_suffix(" paths):"))
        .and_then(|count| count.parse::<usize>().ok())
    else {
        return Ok(false);
    };
    let old = task_scope_at_revision(conn, task, rev)?;
    let covers = |globs: &[String], path| {
        globs.is_empty()
            || globs
                .iter()
                .any(|glob| eliot_core::api::claim_glob_matches(glob, path))
    };
    let paths = paths
        .lines()
        .map(|line| line.strip_prefix("- "))
        .collect::<Option<Vec<_>>>();
    Ok(paths.is_some_and(|paths| {
        count > 0
            && paths.len() == count
            && paths.iter().any(|path| !covers(&old, path))
            && paths
                .iter()
                .all(|path| *path != ".swarm/task.md" && covers(scope, path))
    }))
}

pub(crate) fn task_infra_probe_deadline_on(conn: &Connection, task: &str) -> Result<Option<i64>> {
    Ok(db!(conn.query_row(
        &format!("SELECT deadline FROM ({TASK_INFRA_PROBES}) WHERE task_id=?1 AND deadline IS NOT NULL"),
        [task], |row| row.get(0),
    ).optional()))
}
