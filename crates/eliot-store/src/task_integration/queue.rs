use super::*;

// The filter limits repositories, never Tasks, before computing FIFO heads.
macro_rules! publication_queue_heads {
    ($repository_filter:literal) => {
        concat!(
            "WITH heads AS (
             SELECT p.repo_common_dir,MIN(t.queue_ticket) AS ticket
             FROM tasks t JOIN project_registrations p ON p.id=t.project_id
             JOIN task_attempts a ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
             WHERE t.status='queued' AND t.queue_ticket>0
               AND a.status IN ('parked','stopped')
               AND json_extract(t.result,'$.kind')='change' ",
            $repository_filter,
            "
             GROUP BY p.repo_common_dir
         ), queued_publications AS (
         SELECT t.id AS task_id,t.project_id,p.repo_common_dir AS common_dir,t.queue_ticket FROM tasks t
         JOIN project_registrations p ON p.id=t.project_id
         JOIN heads h ON h.repo_common_dir=p.repo_common_dir AND h.ticket=t.queue_ticket
         WHERE t.status='queued'
           AND NOT EXISTS(SELECT 1 FROM integration_steps s WHERE s.common_dir=p.repo_common_dir AND s.kind<>'cleanup'
                          AND s.state IN ('planned','sending','unknown')
                          AND NOT (s.kind='push_main' AND s.state='planned' AND s.outcome IS 'gate_wait'))
         )"
        )
    };
}

impl Store {
    // These wake the repository dispatcher, never a Task Runtime. A suspended
    // gate can only re-enter the slot through activate_approved_merge_gate.
    pub(crate) fn publication_deadlines() -> String {
        format!(
            "SELECT task_id,outcome,updated_at+CASE WHEN outcome='remote_unreadable' AND state<>'unknown'
                 THEN {ORIGIN_RECOVERY_BACKOFF_MS} ELSE {} END AS deadline
             FROM integration_steps WHERE kind<>'cleanup'
               AND (state IN ('sending','unknown')
                 OR (state='planned' AND outcome IN ('gate_wait','lease_lost')))",
            Self::TASK_RECHECK_MS
        )
    }

    // Requalify legacy, unlabelled preflight failures once. Both discovery and
    // readmission require the exact failed local Step, never a pending sender.
    const CHANGED_VERDICTS: &str = "SELECT t.id,t.held_reason,p.repo_common_dir FROM tasks t
        JOIN project_registrations p ON p.id=t.project_id
        WHERE t.status='held' AND t.held_reason GLOB 'integration_*'
          AND (t.verdict_publication_rev IS NOT COALESCE(p.publication_since,p.revision)
            OR t.verdict_workflow_rev IS NOT
               (SELECT MAX(revision) FROM accepted_definitions WHERE kind='workflow')
            OR (t.held_reason='integration_preflight' AND EXISTS (
                SELECT 1 FROM events e JOIN integration_steps s
                  ON s.id=json_extract(e.data,'$.step_id')
                WHERE e.kind='task.publication_blocked' AND e.source='daemon'
                  AND e.ts=t.updated_at AND json_extract(e.data,'$.task_id')=t.id
                  AND json_extract(e.data,'$.error_code') IS NULL
                  AND s.task_id=t.id AND s.rev=t.rev AND s.gen=t.gen
                  AND s.state='failed' AND s.outcome=t.held_reason
                  AND s.kind IN ('merge_test','squash') AND s.sender_started=0
                  AND s.sender_armed=0 AND s.sender_process IS NULL)))";

    pub fn changed_publication_inputs(&self) -> Result<Vec<(String, String)>> {
        self.ensure_committed_reads()?;
        let mut statement = db!(self.connection.prepare_cached(Self::CHANGED_VERDICTS));
        let mut rows = db!(statement.query([]));
        let mut changed = Vec::new();
        while let Some(row) = db!(rows.next()) {
            if core::TaskExecutionState::publication_verdict(&db!(row.get::<_, String>(1))) {
                changed.push((db!(row.get(2)), db!(row.get(0))));
            }
        }
        Ok(changed)
    }

    pub fn recheck_publication_inputs(&mut self, task: &str, now: i64) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            // A resume, a new verdict or another readmission can overtake discovery.
            let mut statement =
                db!(tx.prepare_cached(&format!("{} AND t.id=?1", Self::CHANGED_VERDICTS)));
            let reason: Option<String> =
                db!(statement.query_row([task], |row| row.get(1)).optional());
            let mut events = Vec::new();
            if reason
                .as_deref()
                .is_some_and(core::TaskExecutionState::publication_verdict)
            {
                readmit_tx(tx, task, now, &mut events)?;
            }
            Ok(events)
        })
    }

    pub fn task_publication_work(
        &self,
        now: i64,
        completed: &mut std::collections::HashMap<String, i64>,
    ) -> Result<(Vec<TaskPublicationWork>, Option<i64>)> {
        self.ensure_committed_reads()?;
        // Rebuild lost replies immediately on boot. After a worker returns,
        // back off only its own unchanged operation, never its successor.
        completed.retain(|_, at| at.saturating_add(ORIGIN_RECOVERY_BACKOFF_MS) > now);
        let mut statement = db!(self.connection.prepare_cached(&format!(
            "{}, work AS (
                 SELECT common_dir,id AS operation_id,NULL AS project_id,task_id,
                   CASE WHEN outcome='remote_unreadable' AND state<>'unknown' THEN updated_at+?1
                        WHEN state='planned' AND outcome='lease_lost' THEN updated_at+?2
                        WHEN kind='push_main' AND state='planned' THEN (
                          SELECT MIN(MAX(json_extract(c.ci_receipt,'$.next_probe_at')),
                                     MIN(json_extract(c.ci_receipt,'$.deadline_at')))
                          FROM check_runs c WHERE c.task_id=s.task_id AND c.rev=s.rev AND c.gen=s.gen
                            AND c.status='queued' AND c.ci_receipt IS NOT NULL
                            AND json_extract(c.ci_receipt,'$.subject.step_id')=s.id)
                   END AS due, state IN ('sending','unknown') AS readback,
                   kind='push_main' AND state='planned' AND outcome IS 'gate_wait' AS parked
                 FROM integration_steps s
                 WHERE kind<>'cleanup' AND state IN ('planned','sending','unknown')
                 UNION ALL
                 SELECT common_dir,task_id,project_id,task_id,NULL,0,0 FROM queued_publications
             )
             SELECT common_dir,operation_id,w.project_id,due,t.updated_at,readback,parked FROM work w
             LEFT JOIN tasks t ON t.id=w.task_id
             ORDER BY common_dir,operation_id",
            publication_queue_heads!("")
        )));
        let mut rows = db!(statement.query([ORIGIN_RECOVERY_BACKOFF_MS, Self::TASK_RECHECK_MS]));
        let mut ready = Vec::new();
        let mut next = None;
        while let Some(row) = db!(rows.next()) {
            // Refresh policy and approval on the next pass without admitting
            // the suspended Step into an occupied repository slot.
            if db!(row.get(6)) {
                let at = now.saturating_add(Self::TASK_RECHECK_MS);
                next = Some(next.map_or(at, |prior: i64| prior.min(at)));
                continue;
            }
            let id: String = db!(row.get(1));
            let due: Option<i64> = db!(row.get(3));
            let changed: Option<i64> = db!(row.get(4));
            let last = completed.get(&id).copied();
            // An old probe deadline must not spin if readback failed before
            // updating its receipt. A newer Task decision invalidates the wait.
            let at = match last {
                Some(at) if changed.is_some_and(|updated| updated > at) => None,
                Some(at) if due.is_none_or(|due| due <= at) => {
                    Some(at.saturating_add(if db!(row.get(5)) {
                        Self::TASK_RECHECK_MS
                    } else {
                        ORIGIN_RECOVERY_BACKOFF_MS
                    }))
                }
                _ => due,
            };
            if let Some(at) = at
                && at > now
            {
                next = Some(next.map_or(at, |prior: i64| prior.min(at)));
                continue;
            }
            let common_dir = db!(row.get(0));
            ready.push(match db!(row.get(2)) {
                Some(project_id) => TaskPublicationWork::Candidate {
                    task_id: id,
                    project_id,
                    common_dir,
                },
                None => TaskPublicationWork::Step { id, common_dir },
            });
        }
        Ok((ready, next))
    }

    /// A committed hint can wake only its exact ready FIFO head. Report its
    /// verified repository before filtering out followers and occupied slots.
    pub fn publication_wake_work(
        &self,
        event: &Event,
        wake_preview: impl FnOnce(&str),
    ) -> Result<Option<(TaskPublicationWork, TaskPublicationCandidate, i64)>> {
        if !matches!(
            event.kind.as_str(),
            "task.review_accepted" | "task.checks_green" | "task.owner_resumed"
        ) || event.source != "daemon"
        {
            return Ok(None);
        }
        self.ensure_committed_reads()?;
        let _snapshot = self.begin_projection()?;
        let tx = &self.connection;
        let row: Option<String> = db!(tx
            .query_row(
                "SELECT data FROM events
             WHERE seq=?1 AND ts=?2 AND kind=?3 AND family='task' AND source='daemon'",
                params![event.seq, event.ts, event.kind],
                |row| row.get(0),
            )
            .optional());
        let Some(data) = row else {
            return Ok(None);
        };
        let data: Value = decode_step(&data)?;
        if event.data != data {
            return Ok(None);
        }
        let Some(wake) = PublicationWake::read(&event.kind, &data) else {
            return Ok(None);
        };
        let (task, rev, r#gen) = wake.coordinates();
        let wake_ticket = (!matches!(wake, PublicationWake::Review(_))).then_some(event.seq);
        let repository: Option<(String, i64)> = db!(tx.query_row(
            "SELECT p.repo_common_dir,t.queue_ticket FROM tasks t JOIN project_registrations p ON p.id=t.project_id
             WHERE t.id=?1 AND t.rev=?2 AND (?3 IS NULL OR t.gen=?3) AND t.status='queued' AND t.queue_ticket>0
               AND (?4 IS NULL OR t.queue_ticket=?4)",
            params![task, rev, r#gen, wake_ticket],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional());
        let Some((repository, ticket)) = repository else {
            return Ok(None);
        };
        let candidate = match current_candidate(tx, task) {
            Ok(candidate) => candidate,
            Err(error) if matches!(error.code, ErrorCode::NotFound | ErrorCode::StaleSubject) => {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if !wake.matches_candidate(tx, &candidate)? {
            return Ok(None);
        }
        wake_preview(&repository);

        let mut statement = db!(tx.prepare_cached(&format!(
            "{} SELECT project_id FROM queued_publications WHERE task_id=?2",
            publication_queue_heads!("AND p.repo_common_dir=?1")
        )));
        let project: Option<String> = db!(statement
            .query_row(params![repository, task], |row| row.get(0))
            .optional());
        Ok(project.map(|project_id| {
            (
                TaskPublicationWork::Candidate {
                    task_id: task.to_owned(),
                    project_id,
                    common_dir: repository,
                },
                candidate,
                ticket,
            )
        }))
    }

    /// Snapshot the ticket before driving an already-prepared local rebuild.
    pub fn integration_rebuild_ticket(&self, step: &TaskIntegrationStep) -> Result<Option<i64>> {
        if step.phase != IntegrationPhase::MergeTestSending
            || step.rebuild.is_none()
            || step.origin_wait_expired
            || step.access_unknown
        {
            return Ok(None);
        }
        self.ensure_committed_reads()?;
        let scope = &step.candidate.author;
        Ok(db!(self
            .connection
            .query_row(
                "SELECT queue_ticket FROM tasks WHERE id=?1 AND rev=?2 AND gen=?3
               AND current_attempt_id=?4 AND status='integrating' AND queue_ticket>0",
                params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
                |row| row.get(0),
            )
            .optional()))
    }

    /// Continue only the exact locally rebuilt FIFO head with its original
    /// ticket. Another repository, a review reservation or an open Step
    /// still goes through the ordinary scheduler.
    pub fn publication_after_rebuild(
        &self,
        step_id: &str,
        repository: &str,
        ticket: i64,
    ) -> Result<Option<(String, TaskPublicationCandidate)>> {
        self.ensure_committed_reads()?;
        let _snapshot = self.begin_projection()?;
        publication_after_rebuild_on(&self.connection, step_id, repository, ticket)
    }

    /// A confirmed main publication, same-base no-op, or cancelled initial
    /// preparation without a sender can free the next exact repository head.
    pub fn publication_after_released_step(
        &self,
        repository: &str,
        step: &str,
    ) -> Result<Option<TaskPublicationWork>> {
        self.ensure_committed_reads()?;
        publication_ready_head_on(&self.connection, repository, Some(step))
    }

    /// Re-read the eligible head after a stale hint or an unproven worker
    /// exit. Open effects and parked gates follow the normal FIFO predicate.
    pub fn publication_after_unadmitted_wake(
        &self,
        repository: &str,
    ) -> Result<Option<TaskPublicationWork>> {
        self.ensure_committed_reads()?;
        publication_ready_head_on(&self.connection, repository, None)
    }

    pub fn integration_candidate(&self, task: &str) -> Result<TaskPublicationCandidate> {
        self.ensure_committed_reads()?;
        current_candidate(&self.connection, task)
    }

    pub fn integration_step(&self, id: &str) -> Result<TaskIntegrationStep> {
        self.ensure_committed_reads()?;
        read_step(&self.connection, id)
    }

    pub fn verify_integration_target(&self, task: &str, transport: &FrozenGitFetch) -> Result<()> {
        self.ensure_committed_reads()?;
        let summary = task_summary(&self.connection, task)?;
        verify_publication_target(&self.connection, &summary.project_id, transport)?;
        Ok(())
    }
}

/// Name what currently keeps a queued change Task out of `queued_publications`,
/// then check whether its frozen Candidate is readable. None means this
/// repository is eligible for publication work.
pub(crate) fn queued_publication_blocker_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<String>> {
    let Some((ticket, kind, attempt, attempt_status, repository)) = db!(conn
        .query_row(
            "SELECT t.queue_ticket,json_extract(t.result,'$.kind'),a.attempt_id,a.status,p.repo_common_dir
             FROM tasks t JOIN project_registrations p ON p.id=t.project_id
             LEFT JOIN task_attempts a ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND t.status='queued'",
            [task],
            |row| Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, String>(4)?,
            )),
        )
        .optional())
    else {
        return Ok(None);
    };
    if kind.as_deref() != Some("change") {
        return Ok(None);
    }
    if ticket <= 0 {
        return Ok(Some(
            "The Task has no publication ticket, so the integrator cannot select it.".to_owned(),
        ));
    }
    let step = db!(conn
        .query_row(
            "SELECT s.id,s.task_id,s.kind,s.state,s.outcome,t.status,t.held_reason,
                    json_array_length(s.input,'$.train.members'),
                    EXISTS(SELECT 1 FROM json_each(s.input,'$.train.members') m
                           WHERE json_extract(m.value,'$.candidate.author.task')=?2)
             FROM integration_steps s JOIN tasks t ON t.id=s.task_id
             WHERE s.common_dir=?1 AND s.kind<>'cleanup' AND s.state IN ('planned','sending','unknown')
               AND NOT (s.kind='push_main' AND s.state='planned' AND s.outcome IS 'gate_wait')
             ORDER BY s.updated_at,s.id LIMIT 1",
            params![repository,task],
            |row| {
                let (step, owner, kind, state) = (
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                );
                if row.get::<_, bool>(8)? {
                    let count = row.get::<_, i64>(7)?;
                    return Ok(format!("This Task is in the {count}-Task train on {kind} step {step} ({state})."));
                }
                let outcome = row
                    .get::<_, Option<String>>(4)?
                    .map(|outcome| format!(", {outcome}"))
                    .unwrap_or_default();
                let holder = if owner == task {
                    "This Task".to_owned()
                } else {
                    let held = row
                        .get::<_, Option<String>>(6)?
                        .map(|held| format!(" at {held}"))
                        .unwrap_or_default();
                    format!("Task {owner} ({}{held})", row.get::<_, String>(5)?)
                };
                Ok(format!(
                    "{holder} holds this repository's open {kind} step {step} ({state}{outcome}). \
                     Publication resumes after that step settles."
                ))
            },
        )
        .optional());
    if step.is_some() {
        return Ok(step);
    }
    let head: Option<(String, String)> = db!(conn
        .query_row(
            "SELECT t.id,t.status
             FROM tasks t JOIN project_registrations p ON p.id=t.project_id
             JOIN task_attempts a ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
             WHERE p.repo_common_dir=?1 AND t.status='queued' AND t.queue_ticket>0
               AND a.status IN ('parked','stopped')
               AND json_extract(t.result,'$.kind')='change'
             ORDER BY t.queue_ticket,t.id LIMIT 1",
            [&repository],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional());
    if let Some((head, status)) = head
        && head != task
    {
        return Ok(Some(format!(
            "Waiting behind Task {head} ({status}) at the head of this repository's publication queue."
        )));
    }
    match (attempt, attempt_status) {
        (Some(_), Some(status)) if matches!(status.as_str(), "parked" | "stopped") => {
            match current_candidate(conn, task) {
                Ok(_) => Ok(None),
                Err(error) if error.code == ErrorCode::StaleSubject => Ok(Some(*error.message)),
                Err(error) => Err(error),
            }
        }
        (Some(attempt), Some(status)) => Ok(Some(format!(
            "Publication waits for Attempt {attempt} to park or stop; it is {status}."
        ))),
        _ => Ok(Some(
            "The Task has no current Attempt, so the integrator cannot select it.".to_owned(),
        )),
    }
}

pub(super) fn queued_publication_ticket_on(conn: &Connection, task: &str) -> Result<Option<i64>> {
    let mut statement = db!(conn.prepare_cached(&format!(
        "{} SELECT queue_ticket FROM queued_publications WHERE task_id=?1",
        publication_queue_heads!(
            "AND p.repo_common_dir=(
                 SELECT project.repo_common_dir FROM tasks task
                 JOIN project_registrations project ON project.id=task.project_id WHERE task.id=?1
             )"
        )
    )));
    statement
        .query_row([task], |row| row.get(0))
        .optional()
        .map_err(sql_error!())
}

pub(super) fn verify_admission(
    conn: &Connection,
    candidate: &TaskPublicationCandidate,
    transport: &FrozenGitFetch,
) -> Result<Value> {
    if let Some(train) = &candidate.train {
        return train.verify(conn, candidate, transport);
    }
    crate::cleanup::require_workspace_unreserved(
        conn,
        &transport.canonical_checkout,
        Some(&transport.common_dir),
    )?;
    let task = &candidate.author.task;
    let summary = task_summary(conn, task)?;
    if current_candidate(conn, task)? != *candidate {
        return Err(stale(
            "Publication candidate no longer has the current Task revision",
        ));
    }
    let (pending, dependencies_done): (bool, bool) = db!(conn.query_row(
        "SELECT json_array_length(t.pending)<>0 OR t.pending_edit_id IS NOT NULL,
         NOT EXISTS(SELECT 1 FROM json_each(p.definition,'$.depends') d
                    LEFT JOIN tasks dependency ON dependency.id=d.value
                    WHERE dependency.status IS NOT 'done')
         FROM tasks t JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev WHERE t.id=?1",
        [task],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    if pending || !dependencies_done {
        return Err(stale(
            "Publication is blocked by a dependency or owner control",
        ));
    }
    verify_publication_target(conn, &summary.project_id, transport)?;
    let (workflow_rev, _) = accepted_task_workflow(conn)?;
    if candidate.workflow_rev < workflow_rev {
        return Err(stale("Candidate checks predate the current workflow")
            .with_where("publication.admission.workflow"));
    }
    if candidate.workflow_rev != workflow_rev {
        return Err(stale("Candidate workflow revision is unavailable"));
    }
    let ResultEvidence { checks, review } = result_evidence_on(conn, candidate, summary.review)?;
    Ok(json!({
        "workflow_rev":workflow_rev,"merge_gate":"auto",
        "check_workflow_rev":candidate.workflow_rev,"checks":checks,"review":review,
    }))
}

struct ResultEvidence {
    checks: Vec<(String, String)>,
    review: Option<(String, String)>,
}

fn result_evidence_on(
    conn: &Connection,
    candidate: &TaskPublicationCandidate,
    review_required: bool,
) -> Result<ResultEvidence> {
    let checks = publication_check_receipts_on(
        conn,
        &candidate.author,
        candidate.workflow_rev,
        &candidate.check_runs,
    )?;
    let review = publication_review_on(conn, candidate)?.map(|review| review.receipt);
    if (review_required || checks.is_empty()) && review.is_none() {
        return Err(stale(
            "Publication requires an accepted Verdict for the exact Candidate",
        ));
    }
    Ok(ResultEvidence { checks, review })
}

pub(super) fn verify_publication_target(
    conn: &Connection,
    project_id: &str,
    transport: &FrozenGitFetch,
) -> Result<ProjectGitPublicationView> {
    publication_target_if_registered(conn, project_id, transport)?
        .ok_or_else(publication_registration_unavailable)
}

/// Distinguish no registration row from a present but unauthorized target.
/// An absent row is not publication authority.
pub(super) fn publication_target_if_registered(
    conn: &Connection,
    project_id: &str,
    transport: &FrozenGitFetch,
) -> Result<Option<ProjectGitPublicationView>> {
    let Some(project) = crate::projects::project_registration_tx(conn, project_id)? else {
        return Ok(None);
    };
    if project.id == transport.repository
        && transport.registration_revision < project.revision
        && crate::projects::publication_revision(conn, project_id)?
            .is_none_or(|since| transport.registration_revision < since)
    {
        return Err(
            stale("The registered publication target changed before sending")
                .with_where("publication.admission.registration"),
        );
    }
    verify_exact_publication_target(&project, transport).map(Some)
}

// Observing completed publication is not authority to send or delete.
pub(super) fn verify_finished_pr_readback_target(
    conn: &Connection,
    project_id: &str,
    transport: &FrozenGitFetch,
) -> Result<(ProjectGitPublicationView, i64)> {
    let publication_since = crate::projects::publication_revision(conn, project_id)?
        .ok_or_else(|| {
            stale("Publication registration boundary is unavailable")
                .with_where("publication.target.registration")
        })?;
    let project = registered_publication_project(conn, project_id)?;
    let publication = verify_exact_publication_target(&project, transport)?;
    Ok((publication, publication_since))
}

fn registered_publication_project(
    conn: &Connection,
    project_id: &str,
) -> Result<core::api::ProjectRegistrationView> {
    crate::projects::project_registration_tx(conn, project_id)?
        .ok_or_else(publication_registration_unavailable)
}

pub(super) fn publication_registration_unavailable() -> Error {
    stale("Publication project registration is unavailable")
        .with_where("publication.target.registration")
}

fn verify_exact_publication_target(
    project: &core::api::ProjectRegistrationView,
    transport: &FrozenGitFetch,
) -> Result<ProjectGitPublicationView> {
    let git = project.git.as_ref();
    let publication = git
        .and_then(|git| git.publication.as_ref())
        .ok_or_else(|| {
            stale("The registered publication policy is unavailable")
                .with_where("publication.target.registration")
        })?;
    let hardened = publication.hardened.as_ref();
    if project.id != transport.repository
        || transport.registration_revision > project.revision
        || transport.remote != "origin"
        || project.checkout != transport.canonical_checkout
        || project.repo_common_dir != transport.common_dir
        || transport.source_ref != "refs/heads/main"
        || hardened != transport.hardened.as_ref().map(|binding| &binding.policy)
        || (hardened.is_some()
            && publication.github_cli.as_ref()
                != transport.hardened.as_ref().map(|binding| &binding.cli))
        || git
            .and_then(|git| git.credential_helper)
            .filter(|_| hardened.is_none())
            != transport
                .credential_helper
                .as_ref()
                .map(|_| core::api::GitCredentialHelper::Manager)
        || publication.remotes.get(&transport.remote) != Some(&transport.endpoint)
    {
        return Err(
            stale("Publication target or its registered authority changed")
                .with_where("publication.target.registration"),
        );
    }
    if !publication.supports_hardened_task_publication() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Hardened Task publication requires main mode or pull-request mode with a GitHub CLI user",
        )
        .with_where("publication.hardened.forge_steps"));
    }
    Ok(publication.clone())
}

enum PublicationWake {
    Review(TaskVerdictSubject),
    OwnerResume(TaskControlResponse),
    InitialCheck {
        scope: CommandScope,
        id: String,
        ids: Vec<String>,
    },
}

impl PublicationWake {
    fn read(kind: &str, data: &Value) -> Option<Self> {
        match kind {
            "task.review_accepted" => reviewed_code_candidate(data).map(Self::Review),
            "task.owner_resumed" if data.get("held_reason") == Some(&Value::Null) => {
                let response = serde_json::from_value::<TaskControlResponse>(data.clone()).ok()?;
                validate_ulid(&response.id).ok()?;
                validate_ulid(&response.task_id).ok()?;
                (response.rev > 0
                    && response.status == TaskStatus::Queued
                    && !response.pending
                    && response.held_reason.is_none())
                .then_some(Self::OwnerResume(response))
            }
            "task.checks_green" if data.get("exit_code")?.as_i64() == Some(0) => {
                let scope =
                    serde_json::from_value::<CommandScope>(data.get("scope")?.clone()).ok()?;
                scope.validate().ok()?;
                let id = data.get("check_run_id")?.as_str()?;
                let ids: Vec<String> =
                    serde_json::from_value(data.get("check_run_ids")?.clone()).ok()?;
                ids.iter().any(|run| run == id).then(|| Self::InitialCheck {
                    scope,
                    id: id.to_owned(),
                    ids,
                })
            }
            _ => None,
        }
    }

    fn coordinates(&self) -> (&str, i64, Option<i64>) {
        match self {
            Self::Review(subject) => {
                let (task, rev, generation) = subject.coordinates();
                (task, rev, Some(generation))
            }
            Self::OwnerResume(response) => (&response.task_id, response.rev, None),
            Self::InitialCheck { scope, .. } => (&scope.task, scope.rev, Some(scope.r#gen)),
        }
    }

    fn matches_candidate(
        &self,
        conn: &Connection,
        candidate: &TaskPublicationCandidate,
    ) -> Result<bool> {
        match self {
            Self::Review(subject) => Ok(publication_subject(candidate) == *subject
                && publication_review_on(conn, candidate)?
                    .is_some_and(|evidence| evidence.subject == *subject)),
            Self::OwnerResume(response) => {
                // Delegated receipts may also name "owner", but only local
                // Owner controls retain an acknowledged journal frame here.
                let receipt: Option<String> = db!(conn.query_row(
                    "SELECT a.receipt FROM task_admissions a JOIN tasks t ON t.id=a.task_id
                     WHERE a.id=?1 AND a.task_id=?2 AND a.principal='owner' AND a.method='task.resume'
                       AND a.control_seq>0 AND a.control_record IS NULL
                       AND length(a.control_hash)=64 AND a.control_hash NOT GLOB '*[^0-9a-f]*'
                       AND t.rev=?3 AND t.gen=?4 AND t.held_reason IS NULL
                       AND t.pending_edit_id IS NULL AND json_type(t.pending)='array'
                       AND json_array_length(t.pending)=0",
                    params![response.id, response.task_id, response.rev, candidate.author.r#gen],
                    |row| row.get(0),
                ).optional());
                Ok(receipt
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<TaskControlResponse>(raw).ok())
                    .as_ref()
                    == Some(response))
            }
            Self::InitialCheck { scope, id, ids } => {
                if *scope != candidate.author || *ids != candidate.check_runs {
                    return Ok(false);
                }
                // Only the initial last successful CheckRun can own a green
                // event's queue ticket. Verify that exact retained receipt too.
                match crate::check_runs::publication_check_receipts_on(
                    conn,
                    scope,
                    candidate.workflow_rev,
                    ids,
                ) {
                    Ok(receipts) => Ok(receipts.iter().any(|(run, _)| run == id)),
                    Err(error) if error.code == ErrorCode::StaleSubject => Ok(false),
                    Err(error) => Err(error),
                }
            }
        }
    }
}

fn reviewed_code_candidate(data: &Value) -> Option<TaskVerdictSubject> {
    let subject: TaskVerdictSubject = serde_json::from_value(data.get("subject")?.clone()).ok()?;
    let TaskVerdictSubject::CodeCandidate { task_id, .. } = &subject else {
        return None;
    };
    let wrapper = match data.get("decided_by")?.as_str()? {
        "owner" => data.get("task_id")?,
        "auto" => data.pointer("/scope/task")?,
        _ => return None,
    };
    if wrapper.as_str() != Some(task_id)
        || data
            .get("task_id")
            .is_some_and(|task| task.as_str() != Some(task_id))
        || (data.get("scope").is_some()
            && data.pointer("/scope/task").and_then(Value::as_str) != Some(task_id))
    {
        return None;
    }
    Some(subject)
}

fn publication_subject(candidate: &TaskPublicationCandidate) -> TaskVerdictSubject {
    let scope = &candidate.author;
    TaskVerdictSubject::CodeCandidate {
        task_id: scope.task.clone(),
        rev: scope.rev,
        r#gen: scope.r#gen,
        base: candidate.base.clone(),
        tree: candidate.tree.clone(),
        commit: candidate.commit.clone(),
    }
}

impl Store {
    /// The previous verdict is context only. Resolve it against the exact
    /// failed input, including a verdict carried through a clean rebuild.
    pub fn conflict_review_context(
        &self,
        subject: &TaskVerdictSubject,
    ) -> Result<Option<(String, String)>> {
        let TaskVerdictSubject::CodeCandidate {
            task_id,
            rev,
            r#gen,
            base,
            ..
        } = subject
        else {
            return Ok(None);
        };
        self.ensure_committed_reads()?;
        let conn = &self.connection;
        let raw: Option<String> = db!(conn
            .query_row(
                "SELECT input FROM integration_steps
             WHERE task_id=?1 AND rev=?2 AND gen<=?3 AND kind='merge_test'
               AND state='failed' AND outcome='conflict' AND observed_oid=?4
             ORDER BY gen DESC,updated_at DESC,id DESC LIMIT 1",
                params![task_id, rev, r#gen, base],
                |row| row.get(0),
            )
            .optional());
        let Some(raw) = raw else { return Ok(None) };
        let candidate: TaskPublicationCandidate = decode_step(&raw)?;
        let Some(review) = publication_review_on(conn, &candidate)? else {
            return Ok(Some((
                candidate.commit,
                "No previous acceptance is available.".to_owned(),
            )));
        };
        let verdict = db!(conn.query_row(
            "SELECT json_extract(receipt,'$.verdict.request') FROM task_admissions
             WHERE id=?1 AND task_id=?2 AND method='task.verdict'",
            params![review.receipt.0, task_id],
            |row| row.get(0),
        ));
        Ok(Some((candidate.commit, verdict)))
    }
}

pub(super) fn publication_review_on(
    conn: &Connection,
    candidate: &TaskPublicationCandidate,
) -> Result<Option<ReviewEvidence>> {
    let scope = &candidate.author;
    let subject = publication_subject(candidate);
    if let Some(receipt) = accepted_code_review_on(conn, &subject)? {
        return Ok(Some(ReviewEvidence { subject, receipt }));
    }
    let raw: Option<String> = db!(conn.query_row(
        "SELECT admissions FROM integration_steps WHERE id=?1 AND task_id=?2 AND rev=?3 AND gen=?4
           AND kind='merge_test' AND state='done' AND outcome='rebased' AND new_oid=?5 AND admissions IS NOT NULL",
        params![scope.op_id, scope.task, scope.rev, scope.r#gen, candidate.commit],
        |row| row.get(0),
    ).optional());
    let Some(raw) = raw else {
        return Ok(None);
    };
    let RebuildAdmission {
        rebuild,
        check_runs,
        carried_review,
    } = decode_step(&raw)?;
    let Some(evidence) = carried_review else {
        return Ok(None);
    };
    if rebuild.base != candidate.base
        || rebuild.tree != candidate.tree
        || rebuild.commit != candidate.commit
        || (check_runs != candidate.check_runs
            && crate::tasks::recheck_review_on(conn, scope, candidate.workflow_rev)?.as_ref()
                != Some(&evidence.receipt))
        || check_runs.is_empty()
        || rebuild.original_patch.is_none()
        || rebuild.original_patch != rebuild.rebuilt_patch
        || evidence.subject.coordinates() != (scope.task.as_str(), scope.rev, scope.r#gen)
        || accepted_code_review_on(conn, &evidence.subject)?.as_ref() != Some(&evidence.receipt)
    {
        return Ok(None);
    }
    Ok(Some(evidence))
}

fn publication_after_rebuild_on(
    conn: &Connection,
    step_id: &str,
    repository: &str,
    ticket: i64,
) -> Result<Option<(String, TaskPublicationCandidate)>> {
    let mut statement = db!(conn.prepare_cached(&format!(
        "{} SELECT q.task_id,q.project_id,s.input,s.admissions,s.new_oid
             FROM queued_publications q JOIN integration_steps s ON s.task_id=q.task_id
             JOIN tasks t ON t.id=q.task_id AND t.rev=s.rev AND t.gen=s.gen
             WHERE s.id=?2 AND q.queue_ticket=?3 AND s.common_dir=q.common_dir
               AND s.kind='merge_test' AND s.state='done' AND s.outcome='rebased'
               AND s.admissions IS NOT NULL AND s.new_oid IS NOT NULL
               AND t.held_reason IS NULL AND t.pending_edit_id IS NULL
               AND json_type(t.pending)='array' AND json_array_length(t.pending)=0",
        publication_queue_heads!("AND p.repo_common_dir=?1")
    )));
    let proof = db!(statement
        .query_row(params![repository, step_id, ticket], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
            ))
        })
        .optional());
    let Some((task, project, original, proof, oid)) = proof else {
        return Ok(None);
    };
    let original: TaskPublicationCandidate = decode_step(&original)?;
    let receipt: RebuildAdmission = decode_step(&proof)?;
    let candidate = match current_candidate(conn, &task) {
        Ok(candidate) => candidate,
        Err(error) if matches!(error.code, ErrorCode::NotFound | ErrorCode::StaleSubject) => {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let mut author = original.author;
    author.op_id = step_id.to_owned();
    Ok((candidate.author == author
        && candidate.workflow_rev == original.workflow_rev
        && candidate.commit == oid
        && candidate.commit == receipt.rebuild.commit
        && candidate.base == receipt.rebuild.base
        && candidate.tree == receipt.rebuild.tree
        && candidate.check_runs == receipt.check_runs)
        .then_some((project, candidate)))
}

fn publication_ready_head_on(
    conn: &Connection,
    repository: &str,
    settled_step: Option<&str>,
) -> Result<Option<TaskPublicationWork>> {
    // Decode in start_publication, so a malformed current candidate takes
    // the same durable verdict path as a head found during discovery.
    let mut statement = db!(conn.prepare_cached(&format!(
            "{} SELECT q.task_id,q.project_id FROM queued_publications q
               JOIN tasks t ON t.id=q.task_id
               WHERE q.common_dir=?1 AND t.pending_edit_id IS NULL
                 AND t.held_reason IS NULL AND json_type(t.pending)='array' AND json_array_length(t.pending)=0
                 AND (?2 IS NULL OR EXISTS (
                   SELECT 1 FROM integration_steps s WHERE s.id=?2 AND s.common_dir=?1
                   AND s.sender_armed=0 AND s.sender_process IS NULL AND (
                     (s.kind IN ('push_branch','pr') AND s.state='failed' AND s.task_id<>q.task_id
                       AND s.outcome IN ('not_sent','lease_lost')) OR
                     (s.sender_started=0 AND (
                       (s.kind='push_main' AND s.state='planned' AND s.outcome='gate_wait')
                       OR (s.state='failed' AND (s.task_id<>q.task_id OR s.outcome='train_split'))
                       OR (s.kind='merge_test' AND s.state='done' AND s.outcome='rebased' AND s.task_id<>q.task_id)
                     )) OR (s.kind='push_main' AND s.state='done' AND (s.outcome='published' OR (
                       s.outcome='empty_squash' AND s.observed_oid=s.new_oid
                       AND CASE WHEN json_valid(s.input) THEN json_extract(s.input,'$.base') END=s.observed_oid
                     ))) OR (
                       s.kind='merge_test' AND s.state='cancelled' AND s.outcome='cancelled'
                       AND s.sender_started=0 AND s.task_id<>q.task_id AND EXISTS (
                         SELECT 1 FROM tasks prior WHERE prior.id=s.task_id
                           AND NOT (prior.status IN ('integrating','queued','review')
                                    AND COALESCE(prior.queue_ticket,0)>0)
                       )
                     )
                   )
                 ))",
            publication_queue_heads!("AND p.repo_common_dir=?1")
        )));
    statement
        .query_row(params![repository, settled_step], |row| {
            Ok(TaskPublicationWork::Candidate {
                task_id: row.get(0)?,
                project_id: row.get(1)?,
                common_dir: repository.to_owned(),
            })
        })
        .optional()
        .map_err(sql_error!())
}

pub(super) fn current_candidate(conn: &Connection, task: &str) -> Result<TaskPublicationCandidate> {
    let state = load_task_execution_state_on(conn, task)?;
    let publishing = matches!(state.status, TaskStatus::Queued | TaskStatus::Integrating)
        || (state.status == TaskStatus::Held && state.held_reason.as_deref() == Some(MERGE_HOLD));
    if !publishing {
        return Err(stale("Task has no drained queued Candidate"));
    }
    drained_result_on(conn, &state)
}

impl Store {
    /// Both automatic and Owner readmission use the same frozen evidence.
    pub(crate) fn publication_resume_target_on(
        conn: &Connection,
        state: &eliot_core::TaskExecutionState,
    ) -> Result<TaskStatus> {
        let evidence = drained_result_on(conn, state).and_then(|candidate| {
            let summary = task_summary(conn, &state.task_id)?;
            result_evidence_on(conn, &candidate, summary.review)
        });
        match evidence {
            Ok(_) => Ok(TaskStatus::Queued),
            Err(error)
                if matches!(
                    error.code,
                    ErrorCode::StaleSubject
                        | ErrorCode::NotFound
                        | ErrorCode::Unsupported
                        | ErrorCode::SourceIntegrity
                ) =>
            {
                Ok(TaskStatus::Ready)
            }
            Err(error) => Err(error),
        }
    }
}

fn drained_result_on(
    conn: &Connection,
    state: &eliot_core::TaskExecutionState,
) -> Result<TaskPublicationCandidate> {
    let task = state.task_id.as_str();
    if !state.current_attempt.as_ref().is_some_and(|attempt| {
        matches!(
            attempt.status,
            AttemptStatus::Parked | AttemptStatus::Stopped
        )
    }) {
        return Err(stale("Task has no drained queued Candidate"));
    }
    result_candidate(task, state.rev, state.r#gen, task_result_on(conn, task)?)
}

pub(super) fn result_candidate(
    task: &str,
    rev: i64,
    generation: i64,
    result: Option<TaskResult>,
) -> Result<TaskPublicationCandidate> {
    let Some(TaskResult::Change {
        scope,
        base,
        tree,
        commit,
        workflow_rev,
        check_run_ids: Some(check_runs),
        ..
    }) = result
    else {
        return Err(stale("Task has no frozen Candidate and required checks"));
    };
    if scope.task != task || scope.rev != rev || scope.r#gen != generation {
        return Err(stale("Task result has a stale revision or generation"));
    }
    Ok(TaskPublicationCandidate {
        author: scope,
        base,
        tree,
        commit,
        workflow_rev,
        check_runs,
        train: None,
    })
}

pub(super) fn squash_prose(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<(TaskDefinition, Option<String>)> {
    // Settlement freezes done_seq alongside the result. Rebuilds replace op_id,
    // but preserve the executor fence. Older Stores may have pruned the event.
    let (definition, done): (String, Option<String>) = db!(conn.query_row(
        "SELECT p.definition,json_extract(e.data,'$.request.text')
         FROM tasks t JOIN export_pending p ON p.task_id=t.id AND p.rev=t.rev
         LEFT JOIN events e ON e.seq=t.done_seq AND e.source='daemon' AND e.kind='task.done_submitted'
           AND json_extract(e.data,'$.scope.task')=t.id
           AND json_extract(e.data,'$.scope.rev')=t.rev
           AND json_extract(e.data,'$.scope.gen')=t.gen
           AND json_extract(e.data,'$.scope.attempt_id')=?4
         WHERE t.id=?1 AND t.rev=?2 AND t.gen=?3",
        params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    Ok((decode_step(&definition)?, done))
}

pub(super) fn read_step(conn: &Connection, id: &str) -> Result<TaskIntegrationStep> {
    let row = db!(conn.query_row(
        "SELECT kind,state,input,transport,new_oid,sender_boot,sender_armed,sender_process,sender_started,admissions,updated_at,
                COALESCE(outcome='remote_unreadable',0) AND state<>'unknown',
                COALESCE(outcome='access_unknown',0) AND state='unknown',task_id,rev,gen
         FROM integration_steps WHERE id=?1",
        [id], |row| Ok((
            row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
            row.get::<_, String>(3)?, row.get(4)?, row.get(5)?, row.get(6)?,
            row.get::<_, Option<String>>(7)?, row.get(8)?, row.get::<_, Option<String>>(9)?, row.get(10)?, row.get(11)?, row.get(12)?,
            row.get::<_,String>(13)?, row.get::<_,i64>(14)?, row.get::<_,i64>(15)?,
        )),
    ));
    let phase = match (row.0.as_str(), row.1.as_str()) {
        ("merge_test", "planned") => IntegrationPhase::MergeTestPlanned,
        ("merge_test", "sending") => IntegrationPhase::MergeTestSending,
        ("squash", "planned") => IntegrationPhase::SquashPlanned,
        ("squash", "sending") => IntegrationPhase::SquashSending,
        ("push_main", "planned") => IntegrationPhase::PushPlanned,
        ("push_main", "sending") => IntegrationPhase::PushSending,
        ("push_main", "unknown") => IntegrationPhase::PushUnknown,
        ("push_branch", "planned") => IntegrationPhase::BranchPlanned,
        ("push_branch", "sending") => IntegrationPhase::BranchSending,
        ("push_branch", "unknown") => IntegrationPhase::BranchUnknown,
        ("pr", "planned") => IntegrationPhase::PrPlanned,
        ("pr", "sending") => IntegrationPhase::PrSending,
        ("pr", "unknown") => IntegrationPhase::PrUnknown,
        _ => return Err(stale("Task IntegrationStep has already settled")),
    };
    let (rebuild, rebuild_checks) = match (phase, row.9.as_deref()) {
        (IntegrationPhase::MergeTestSending, Some(raw)) => {
            let admission: RebuildAdmission = decode_step(raw)?;
            (Some(admission.rebuild), admission.check_runs)
        }
        _ => (None, Vec::new()),
    };
    let (forge, pr_sender_leased) = match phase {
        IntegrationPhase::BranchSending
        | IntegrationPhase::BranchUnknown
        | IntegrationPhase::PrSending
        | IntegrationPhase::PrUnknown => {
            let admission: ForgeAdmission = decode_step(
                row.9
                    .as_deref()
                    .ok_or_else(|| stale("Forge publication is missing its committed intent"))?,
            )?;
            let leased = matches!(admission.forge, TaskForgeIntent::PullRequest { .. })
                && admission
                    .evidence
                    .get("sender_custody")
                    .and_then(Value::as_str)
                    == Some(PR_SENDER_CUSTODY);
            (Some(admission.forge), leased)
        }
        _ => (None, false),
    };
    let candidate: TaskPublicationCandidate = decode_step(&row.2)?;
    let author = &candidate.author;
    if row.13 != author.task || row.14 != author.rev || row.15 != author.r#gen {
        return Err(stale(
            "IntegrationStep does not match its frozen Task author",
        ));
    }
    Ok(TaskIntegrationStep {
        id: id.to_owned(),
        phase,
        candidate,
        transport: decode_step(&row.3)?,
        new_oid: row.4,
        rebuild,
        rebuild_checks,
        sender_boot: row.5,
        sender_armed: row.6,
        sender_process: row.7.as_deref().map(decode_step).transpose()?,
        sender_started: row.8,
        pr_sender_leased,
        updated_at: row.10,
        origin_wait_expired: row.11,
        access_unknown: row.12,
        forge,
    })
}

#[cfg(test)]
mod rebuild_fifo_tests {
    use super::*;

    #[test]
    fn publication_registration_absence_is_not_missing_policy() {
        crate::store_regression_tests::register_test_harness_metadata();
        let root = std::env::temp_dir().join(format!(
            "swarm-publication-registration-{}",
            ulid::Ulid::generate()
        ));
        std::fs::create_dir(&root).unwrap();
        let store = Store::open(&root.join("eliot.db")).unwrap();
        let transport = FrozenGitFetch {
            repository: "project".into(),
            registration_revision: 1,
            canonical_checkout: "checkout".into(),
            common_dir: "common".into(),
            remote: "origin".into(),
            endpoint: "unused".into(),
            source_ref: "refs/heads/main".into(),
            advertised_oid: "0".repeat(40),
            tracking_ref: "refs/remotes/origin/main".into(),
            expected_old_oid: None,
            legacy_timeout_ms: (),
            credential_helper: None,
            hardened: None,
        };
        let conn = &store.connection;
        assert!(publication_target_if_registered(conn, "project", &transport)
            .unwrap()
            .is_none());
        let error = verify_publication_target(conn, "project", &transport).unwrap_err();
        assert_eq!(error.message, publication_registration_unavailable().message);
        conn.execute(
            "INSERT INTO project_registrations(revision,id,checkout,repo_common_dir,profiles,actions)
             VALUES (1,'project','checkout','common','[]','[]')",
            [],
        )
        .unwrap();
        let error = publication_target_if_registered(conn, "project", &transport).unwrap_err();
        assert_eq!(error.code, ErrorCode::StaleSubject);
        assert_ne!(error.message, publication_registration_unavailable().message);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn continuation_requires_original_fifo_head_and_exact_rebuilt_candidate() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE project_registrations(id TEXT, repo_common_dir TEXT);
             INSERT INTO project_registrations VALUES ('project','repo');
             CREATE TABLE tasks(id TEXT, project_id TEXT, rev INTEGER, gen INTEGER, status TEXT,
                 queue_ticket INTEGER, result TEXT, counters TEXT, current_attempt_id TEXT,
                 held_reason TEXT, pending_edit_id TEXT, pending TEXT);
             CREATE TABLE task_attempts(task_id TEXT, attempt_id TEXT, gen INTEGER,
                 authorized_rev INTEGER, role TEXT, n INTEGER, status TEXT, budget_charge TEXT,
                 native_work TEXT, deadline_ms INTEGER, route_binding_json TEXT, independence TEXT);
             CREATE TABLE integration_steps(id TEXT, task_id TEXT, rev INTEGER, gen INTEGER,
                 common_dir TEXT, kind TEXT, state TEXT, outcome TEXT, input TEXT, admissions TEXT,
                 new_oid TEXT);",
        )
        .unwrap();

        let author = CommandScope {
            op_id: "original-op".into(),
            task: "task".into(),
            rev: 1,
            r#gen: 1,
            attempt_id: "attempt".into(),
        };
        let original = TaskPublicationCandidate {
            author: author.clone(),
            base: "old-base".into(),
            tree: "old-tree".into(),
            commit: "old-commit".into(),
            workflow_rev: 1,
            check_runs: vec![],
            train: None,
        };
        let admission = RebuildAdmission {
            rebuild: IntegrationRebuildInput {
                base: "rebuilt-base".into(),
                tree: "rebuilt-tree".into(),
                commit: "rebuilt".into(),
                original_patch: None,
                rebuilt_patch: None,
            },
            check_runs: vec!["check".into()],
            carried_review: None,
        };
        let mut author = author;
        author.op_id = "step".into();
        let outcome = TaskResult::Change {
            scope: author.clone(),
            base: admission.rebuild.base.clone(),
            tree: admission.rebuild.tree.clone(),
            commit: admission.rebuild.commit.clone(),
            workflow_rev: 1,
            check_run_ids: Some(admission.check_runs.clone()),
            check_run_id: None,
            secret_scan: None,
        };
        db.execute(
            "INSERT INTO tasks VALUES ('task','project',1,1,'queued',7,?1,
                 '{\"launch_failures\":0,\"false_done\":0}', 'attempt',NULL,NULL,'[]')",
            [encode_json(&outcome).unwrap()],
        )
        .unwrap();
        db.execute(
            "INSERT INTO task_attempts VALUES
             ('task','attempt',1,1,'executor',1,'parked','spent','observed',0,?1,NULL)",
            [json!({"route_id":"route","routes_rev":1,"harness":"fixture","verified_version":"1",
                "model":"model","account_id":"account","process_profile_id":"profile",
                "process_profile_rev":"revision"}).to_string()],
        ).unwrap();
        db.execute(
            "INSERT INTO integration_steps VALUES
             ('step','task',1,1,'repo','merge_test','done','rebased',?1,?2,'rebuilt')",
            params![
                encode_json(&original).unwrap(),
                encode_json(&admission).unwrap()
            ],
        )
        .unwrap();

        let select =
            |step, repo, ticket| publication_after_rebuild_on(&db, step, repo, ticket).unwrap();
        let (project, rebuilt) = select("step", "repo", 7).unwrap();
        assert_eq!(project, "project");
        assert_eq!(rebuilt.author, author);
        assert_eq!(rebuilt.commit, "rebuilt");
        assert!(select("step", "repo", 8).is_none());
        assert!(select("step", "other-repo", 7).is_none());
        assert!(select("other-step", "repo", 7).is_none());

        db.execute_batch(
            "INSERT INTO tasks VALUES ('earlier','project',1,1,'review',6,
                 '{\"kind\":\"change\"}','{}',NULL,NULL,NULL,'[]');",
        )
        .unwrap();
        assert!(select("step", "repo", 7).is_some());
        db.execute_batch(
            "DELETE FROM tasks WHERE id='earlier';
             UPDATE tasks SET pending_edit_id='pending-edit';",
        )
        .unwrap();
        assert!(select("step", "repo", 7).is_none());
        db.execute_batch(
            "UPDATE tasks SET pending_edit_id=NULL;
             UPDATE integration_steps SET new_oid='another-commit';",
        )
        .unwrap();
        assert!(select("step", "repo", 7).is_none());
        db.execute_batch(
            "UPDATE integration_steps SET new_oid='rebuilt';
             INSERT INTO integration_steps VALUES
                ('open','other',1,1,'repo','push_main','unknown',NULL,NULL,NULL,NULL);",
        )
        .unwrap();
        assert!(select("step", "repo", 7).is_none());
    }
}
