use super::*;

impl Store {
    pub fn external_ci_work(&mut self, id: &str, now: i64) -> Result<TaskExternalCiWork> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            let probe = match external_ci_policy_on(tx, &step) {
                Ok(Some(probe)) => probe,
                Ok(None) => return Ok(TaskExternalCiWork::NotRequired),
                Err(error) => {
                    return settle_ci_policy_error_tx(tx, &step, error, now)
                        .map(TaskExternalCiWork::Settled);
                }
            };
            verify_admission(tx, &step.candidate, &step.transport)?;
            let progress = prepare_external_ci_tx(
                tx,
                &step.candidate.author,
                &probe.scope,
                &probe.requirements,
                i64::MAX,
                now,
            )?;
            if progress.terminal(now) {
                return settle_ci_verdict(tx, &step, &progress, now)
                    .map(TaskExternalCiWork::Settled);
            }
            if progress.state != ExternalCiState::Passed {
                sync_external_ci_wait(tx, &step, &progress, now)?;
            }
            if now < progress.next_probe_at {
                return Ok(TaskExternalCiWork::Waiting);
            }
            Ok(TaskExternalCiWork::Probe(Box::new(probe)))
        })
    }

    pub fn record_external_ci(
        &mut self,
        id: &str,
        probe: &TaskExternalCiProbe,
        repository_id: Option<u64>,
        observations: &BTreeMap<String, ExternalCiObservation>,
        now: i64,
    ) -> Result<(Option<i64>, Vec<Event>)> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            let current = match external_ci_policy_on(tx, &step) {
                Ok(Some(current)) => current,
                Ok(None) => return Ok((None, Vec::new())),
                Err(error) => return Ok((None, settle_ci_policy_error_tx(tx, &step, error, now)?)),
            };
            if current.scope != probe.scope
                || current.github != probe.github
                || current.requirements != probe.requirements
                || integration_control_pending(tx, &step.candidate.author.task)?
            {
                return Ok((None, Vec::new()));
            }
            if let Some(events) = discard_changed_train_tx(tx, &step, now)? {
                return Ok((None, events));
            }
            let progress = settle_external_ci_tx(
                tx,
                &step.candidate.author,
                &current.scope,
                &current.requirements,
                (repository_id, observations),
                current.recovery_ms,
                now,
            )?;
            if progress.terminal(now) {
                return Ok((None, settle_ci_verdict(tx, &step, &progress, now)?));
            }
            if progress.state == ExternalCiState::Passed {
                let task = &step.candidate.author.task;
                let owner_wait = task_gate_on(tx, task)?
                    .is_some_and(|gate| gate.state == core::api::TaskGateState::Open);
                sync_task_wait_tx(
                    tx,
                    task,
                    Some(if owner_wait {
                        MERGE_HOLD
                    } else {
                        "integration_preparing"
                    }),
                    now,
                )?;
                return Ok((Some(now), Vec::new()));
            }
            sync_external_ci_wait(tx, &step, &progress, now)?;
            Ok((None, Vec::new()))
        })
    }

    pub fn integration_pr_config(&self, id: &str) -> Result<ProjectGitHubCliView> {
        self.ensure_committed_reads()?;
        pr_config(&self.connection, &read_step(&self.connection, id)?)
    }

    pub fn integration_pr_plan(
        &self,
        id: &str,
        repository_id: u64,
        text: TaskPublicationText,
    ) -> Result<TaskPrIntent> {
        self.ensure_committed_reads()?;
        let step = read_step(&self.connection, id)?;
        let github = pr_config(&self.connection, &step)?;
        pr_plan(&self.connection, &step, &github, repository_id, text)
    }

    pub fn integration_squash_text_inputs(
        &self,
        id: &str,
    ) -> Result<(TaskDefinition, Option<String>, Vec<String>)> {
        self.ensure_committed_reads()?;
        let step = read_step(&self.connection, id)?;
        if !matches!(
            step.phase,
            IntegrationPhase::SquashPlanned | IntegrationPhase::SquashSending
        ) {
            return Err(stale(
                "Task publication text requires the exact squash phase",
            ));
        }
        verify_admission(&self.connection, &step.candidate, &step.transport)?;
        let required = self.required_task_checks_for_workflow(step.candidate.workflow_rev)?;
        let check_names = required.into_iter().map(|(name, _)| name).collect();
        let (definition, done) = squash_prose(&self.connection, &step.candidate.author)?;
        Ok((definition, done, check_names))
    }

    pub fn begin_integration_forge(
        &mut self,
        id: &str,
        intent: &TaskForgeIntent,
        observed_main: &str,
        scan: &SecretScanKey,
        sender_boot: &str,
        now: i64,
    ) -> Result<()> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let step = read_step(tx, id)?;
            let task = &step.candidate.author.task;
            if step.candidate.base != observed_main || step.new_oid.as_deref() != Some(&scan.tip)
                || step.candidate.base != scan.base || step.candidate.tree != scan.tree
            {
                return Err(stale("Forge publication does not match its frozen outgoing range"));
            }
            match intent {
                TaskForgeIntent::Branch { head_ref, old_oid } => {
                    verify_branch_lease(tx, &step, head_ref, old_oid.as_deref())?;
                }
                TaskForgeIntent::PullRequest { github, intent } => {
                    let Some(text) = intent.text.clone() else {
                        return Err(stale(
                            "New PR publication requires frozen title and description",
                        ));
                    };
                    if pr_config(tx, &step)? != *github
                        || pr_plan(tx, &step, github, intent.repository_id, text)? != **intent
                    {
                        return Err(stale(
                            "The recorded GitHub repository or PR changed before sending",
                        ));
                    }
                }
            }
            let mut evidence = verify_admission(tx, &step.candidate, &step.transport)?;
            let policy = evidence.as_object_mut().ok_or_else(|| stale("Invalid publication policy evidence"))?;
            policy.remove("merge_gate");
            if let TaskForgeIntent::PullRequest { intent, .. } = intent {
                let action = if intent.previous.is_some() { PrAction::Update } else { PrAction::Create };
                policy.insert("pr_action".into(), json!(action));
            }
            policy.insert("forge_gate".into(), json!({
                "id": id, "mode": "auto", "candidate_digest": candidate_digest(&step.candidate)?,
                "registration_revision":step.transport.registration_revision,"observed_main":observed_main,
            }));
            policy.insert("secret_scan".into(), json!({
                "key": scan, "receipt": clean_secret_scan_receipt_on(tx, scan)?
                    .ok_or_else(|| stale("Forge publication has no exact clean scan receipt"))?,
            }));
            let queue_ticket = db!(tx.query_row("SELECT queue_ticket FROM tasks WHERE id=?1", [task], |row| row.get(0)));
            let admission = ForgeAdmission { forge: intent.clone(), queue_ticket, pr_receipt: None, evidence: std::mem::take(policy) };
            advance(tx, StepFrom::ForgePlanned, "sending", "admissions=?2,sender_boot=?3,updated_at=?4",
                params![id, encode_json(&admission)?, sender_boot, now])?;
            record_forge_resource_tx(tx, &step, intent, "planned", None)?;
            sync_task_wait_tx(tx, task, Some("integration_forge_readback"), now)
        })
    }

    pub fn settle_integration_forge(
        &mut self,
        id: &str,
        outcome: TaskForgeOutcome,
        now: i64,
    ) -> Result<(Vec<Event>, Option<String>)> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| settle_forge(tx, &read_step(tx, id)?, outcome, now))
    }
}

fn record_forge_resource_tx(
    tx: &Connection,
    step: &TaskIntegrationStep,
    intent: &TaskForgeIntent,
    state: &str,
    pr_number: Option<u64>,
) -> Result<()> {
    let (kind, head, pr) = match intent {
        TaskForgeIntent::Branch { head_ref, .. } => ("remote_branch", head_ref.clone(), None),
        TaskForgeIntent::PullRequest { intent, .. } => (
            "pull_request",
            format!("refs/heads/{}", intent.head_ref),
            pr_number.or_else(|| intent.previous.as_ref().map(|receipt| receipt.number)),
        ),
    };
    let id = format!("git:{kind}:{}", step.id);
    let owner = if head == format!("refs/heads/{}", owned_head(&step.candidate.author)?)
        || head == format!("refs/heads/swarm/{}", step.candidate.author.task)
    {
        &step.candidate.author
    } else {
        &step.branch_source()?.author
    };
    let repository_id = match intent {
        TaskForgeIntent::PullRequest { intent, .. } => Some(intent.repository_id),
        _ => None,
    };
    let body = json!({
        "kind": kind,
        "state": state,
        "op_id": step.id,
        "task": owner.task,
        "gen": owner.r#gen,
        "reference": head,
        "repository_id": repository_id,
        "repo": step.transport.canonical_checkout,
        "common": step.transport.common_dir,
        "oid": outgoing_on(step)?,
        "pr": pr,
    });
    crate::cleanup::record_git_tx(tx, &id, &id, body)
}

pub(super) fn publication_policy(
    conn: &Connection,
    step: &TaskIntegrationStep,
) -> Result<ProjectGitPublicationView> {
    let task = task_summary(conn, &step.candidate.author.task)?;
    verify_publication_target(conn, &task.project_id, &step.transport)
}

impl TaskIntegrationStep {
    // The FIFO leader owns the journal. Only the last squash owns the checked tip.
    pub fn branch_source(&self) -> Result<&TaskPublicationCandidate> {
        let Some(train) = &self.candidate.train else {
            return Ok(&self.candidate);
        };
        train
            .members
            .last()
            .filter(|member| self.new_oid.as_ref() == Some(&member.squash.commit))
            .map(|member| &member.candidate)
            .ok_or_else(|| stale("Branch publication does not match the train tip"))
    }
}

fn owned_head(scope: &CommandScope) -> Result<String> {
    ulid::Ulid::from_string(&scope.task)
        .map_err(|_| stale("The Task does not identify an owned publication branch"))?;
    Ok(scope.workspace_branch(core::AttemptRole::Executor))
}

fn candidate_digest(candidate: &TaskPublicationCandidate) -> Result<String> {
    let scope = &candidate.author;
    let snapshot = json!({
        "task_id":scope.task,"rev":scope.rev,"gen":scope.r#gen,
        "base":candidate.base,"tree":candidate.tree,"commit":candidate.commit,
    });
    Ok(core::task_revision_digest(
        encode_json(&snapshot)?.as_bytes(),
    ))
}

pub(super) fn outgoing_on(step: &TaskIntegrationStep) -> Result<&str> {
    step.new_oid
        .as_deref()
        .filter(|oid| core::api::is_git_oid(oid))
        .ok_or_else(|| stale("Forge step has no frozen outgoing object"))
}

fn verify_branch_lease(
    conn: &Connection,
    step: &TaskIntegrationStep,
    head: &str,
    observed: Option<&str>,
) -> Result<()> {
    let source = step.branch_source()?;
    let owner = &source.author;
    if step.phase != IntegrationPhase::BranchPlanned
        || publication_policy(conn, step)?.task_publication == TaskPublicationMode::Main
        || head != format!("refs/heads/{}", owned_head(owner)?)
    {
        return Err(stale("Task has no approved owned branch step"));
    }
    // Absence authorizes only creation. Never adopt a foreign tip merely
    // because ls-remote returned it. A rebuild can leave the executor's
    // original Candidate on origin, without any prior forge receipt.
    let Some(old) = observed else { return Ok(()) };
    if old == outgoing_on(step)? || old == source.commit {
        return Ok(());
    }
    let last: Option<String> = db!(conn
        .query_row(
            "SELECT new_oid FROM integration_steps WHERE common_dir=?1 AND kind='push_branch'
         AND state='done' AND outcome='published' AND json_extract(admissions,'$.forge.head_ref')=?2
         AND json_extract(transport,'$.endpoint')=?3
         ORDER BY updated_at DESC,id DESC LIMIT 1",
            params![step.transport.common_dir, head, step.transport.endpoint],
            |row| row.get(0),
        )
        .optional());
    if last.as_deref() == Some(old)
        || checkpoint_owns_old_tip(conn, owner, &step.transport, head, old)?
        || db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM integration_steps WHERE task_id=?1 AND gen=?2
           AND kind='merge_test' AND common_dir=?3 AND json_extract(transport,'$.endpoint')=?4
           AND json_extract(input,'$.author.attempt_id')=?5 AND json_extract(input,'$.commit')=?6)",
            params![
                owner.task,
                owner.r#gen,
                step.transport.common_dir,
                step.transport.endpoint,
                owner.attempt_id,
                old
            ],
            |row| row.get::<_, bool>(0),
        ))
    {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::Conflict,
        "Origin branch has an unrecognized tip",
    ))
}

fn pr_config(conn: &Connection, step: &TaskIntegrationStep) -> Result<ProjectGitHubCliView> {
    let policy = publication_policy(conn, step)?;
    if step.phase != IntegrationPhase::PrPlanned
        || policy.task_publication != TaskPublicationMode::PullRequest
    {
        return Err(stale("Task has no approved GitHub pull request step"));
    }
    policy.github_cli.ok_or_else(|| {
        stale("GitHub pull request publication is unconfigured")
            .with_where("publication.target.registration")
    })
}

// A pending close must be read back before another generation can create
// its own PR. Deletion can finish later.
fn verify_prior_pr_closed(conn: &Connection, scope: &CommandScope) -> Result<()> {
    if db!(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM artifacts WHERE agent IS NULL AND json_valid(body) AND generation<?2
           AND json_extract(body,'$.task')=?1 AND json_extract(body,'$.kind')='pull_request'
           AND cleanup_state IN ('live','removing','retained'))",
        params![scope.task, scope.r#gen],
        |row| row.get::<_, bool>(0)
    )) {
        return Err(Error::new(
            ErrorCode::Busy,
            "Waiting for the prior generation's PR readback",
        ));
    }
    Ok(())
}

fn pr_plan(
    conn: &Connection,
    step: &TaskIntegrationStep,
    github: &ProjectGitHubCliView,
    repository_id: u64,
    text: TaskPublicationText,
) -> Result<TaskPrIntent> {
    let outgoing = outgoing_on(step)?;
    // A retained push may have used the FIFO leader or a pre-generation ref.
    // Follow that exact receipt, including its owner's cleanup fence.
    // Pre-upgrade transports differ only by the retired timeout key.
    let published: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(admissions,'$.forge.head_ref') FROM integration_steps
         WHERE task_id=?1 AND kind='push_branch' AND state='done' AND outcome='published'
           AND input=?2 AND json_remove(transport, '$.timeout_ms')=?3 AND new_oid=?4 ORDER BY updated_at DESC,id DESC LIMIT 1",
            params![
                step.candidate.author.task,
                encode_json(&step.candidate)?,
                encode_json(&step.transport)?,
                outgoing
            ],
            |row| row.get(0),
        )
        .optional());
    let head = published
        .as_deref()
        .and_then(|s| s.strip_prefix("refs/heads/"))
        .ok_or_else(|| stale("The PR has no matching owned branch publication"))?;
    let owner = &step.branch_source()?.author;
    let leader = &step.candidate.author;
    if head == owned_head(owner)? {
        verify_prior_pr_closed(conn, owner)?;
    } else if head == owned_head(leader)? || head == format!("swarm/{}", leader.task) {
        verify_prior_pr_closed(conn, leader)?;
    } else {
        return Err(stale("The PR branch does not belong to this publication"));
    }
    if repository_id == 0
        || step
            .transport
            .hardened
            .as_ref()
            .is_some_and(|binding| binding.policy.repository_id != repository_id)
    {
        return Err(stale(
            "GitHub pull request requires the published owned head for this OID",
        ));
    }
    let sql_repository_id = i64::try_from(repository_id)
        .map_err(|_| stale("GitHub repository id does not fit the publication journal"))?;
    let previous: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(admissions,'$.pr_receipt') FROM integration_steps
         WHERE common_dir=?1 AND kind='pr' AND state='done' AND outcome='published'
           AND json_extract(admissions,'$.pr_receipt.repository_id')=?2
           AND json_extract(admissions,'$.pr_receipt.head_ref')=?3
           AND json_extract(admissions,'$.pr_receipt.base_ref')=?4
           AND json_extract(transport,'$.endpoint')=?5
         ORDER BY updated_at DESC,id DESC LIMIT 1",
            params![
                step.transport.common_dir,
                sql_repository_id,
                head,
                github.base_ref,
                step.transport.endpoint
            ],
            |row| row.get(0),
        )
        .optional());
    Ok(TaskPrIntent {
        repository_id,
        head_ref: head.to_owned(),
        head_oid: outgoing.to_owned(),
        base_ref: github.base_ref.clone(),
        operation_marker: step.id.clone(),
        candidate_digest: candidate_digest(&step.candidate)?,
        text: Some(text),
        previous: previous.as_deref().map(decode_step).transpose()?,
    })
}

pub(super) fn verify_forge_predecessor(
    conn: &Connection,
    step: &TaskIntegrationStep,
) -> Result<Option<String>> {
    let policy = publication_policy(conn, step)?;
    let kind = match policy.task_publication {
        TaskPublicationMode::Main => return Ok(None),
        TaskPublicationMode::Branch => "push_branch",
        TaskPublicationMode::PullRequest => "pr",
    };
    let predecessor: Option<String> = db!(conn
        .query_row(
            "SELECT id FROM integration_steps WHERE task_id=?1 AND kind=?2 AND state='done'
            AND outcome='published' AND input=?3 AND json_remove(transport, '$.timeout_ms')=?4 AND new_oid=?5
            ORDER BY id DESC LIMIT 1",
            params![
                step.candidate.author.task,
                kind,
                encode_json(&step.candidate)?,
                encode_json(&step.transport)?,
                outgoing_on(step)?
            ],
            |row| row.get(0),
        )
        .optional());
    predecessor
        .map(Some)
        .ok_or_else(|| stale("Main publication has no matching configured forge receipt"))
}

#[derive(PartialEq, Eq)]
pub(super) struct FrozenCi {
    requirements: BTreeMap<String, ExternalCiCheck>,
    recovery_ms: i64,
}

/// The candidate owns the checks. The target and its
/// authority are still read from the live registration at each effect.
/// External CI waits until it reports; polling uses a fixed interval.
pub(super) fn frozen_ci_on(
    conn: &Connection,
    repository: &str,
    workflow_rev: i64,
) -> Result<Option<FrozenCi>> {
    let mut workflow = crate::definitions::workflow_at_revision(conn, workflow_rev)?
        .ok_or_else(|| stale("Candidate workflow revision is missing"))?;
    Ok(workflow
        .external_ci
        .remove(repository)
        .filter(|checks| !checks.is_empty())
        .map(|requirements| FrozenCi {
            requirements,
            recovery_ms: 60_000,
        }))
}

pub(super) fn external_ci_policy_on(
    conn: &Connection,
    step: &TaskIntegrationStep,
) -> Result<Option<TaskExternalCiProbe>> {
    if step.phase != IntegrationPhase::PushPlanned {
        return Err(ci_stale("External CI requires the planned main step"));
    }
    let workflow_rev = step.candidate.workflow_rev;
    let Some(FrozenCi {
        requirements,
        recovery_ms,
    }) = frozen_ci_on(conn, &step.transport.repository, workflow_rev)?
    else {
        return Ok(None);
    };
    let publication = publication_policy(conn, step)?;
    if publication.hardened.is_some() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "The hardened publication route does not authorize external CI readback",
        )
        .with_where("publication.admission.ci_hardened"));
    }
    let github = publication
        .github_cli
        .filter(|_| publication.task_publication != TaskPublicationMode::Main)
        .ok_or_else(|| {
            stale("External CI requires an approved GitHub repository and a published owned branch")
                .with_where("publication.admission.ci_configuration")
        })?;
    verify_forge_predecessor(conn, step)?;
    let expected_repository_id = if publication.task_publication == TaskPublicationMode::PullRequest
    {
        let raw: String = db!(conn.query_row(
            "SELECT json_extract(admissions,'$.pr_receipt') FROM integration_steps
             WHERE task_id=?1 AND kind='pr' AND state='done' AND outcome='published' AND input=?2 AND json_remove(transport, '$.timeout_ms')=?3
               AND new_oid=?4 AND json_type(admissions,'$.pr_receipt')='object'
             ORDER BY updated_at DESC,id DESC LIMIT 1",
            params![step.candidate.author.task,encode_json(&step.candidate)?,encode_json(&step.transport)?,outgoing_on(step)?],
            |row| row.get(0),
        ));
        Some(decode_step::<TaskPrReceipt>(&raw)?.repository_id)
    } else {
        None
    };
    let scope = ExternalCiScope {
        step_id: step.id.clone(),
        workflow_rev,
        transport_digest: core::task_revision_digest(encode_json(&step.transport)?.as_bytes()),
        github_repository: format!("{}/{}", github.host, github.repository),
        expected_repository_id,
        base: step.candidate.base.clone(),
        tree: step.candidate.tree.clone(),
        outgoing_oid: outgoing_on(step)?.to_owned(),
    };
    Ok(Some(TaskExternalCiProbe {
        github,
        requirements,
        expected_repository_id,
        scope,
        recovery_ms,
    }))
}

fn sync_external_ci_wait(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    progress: &ExternalCiProgress,
    now: i64,
) -> Result<()> {
    let reason = match progress.state {
        ExternalCiState::Failed => "integration_ci_failed",
        ExternalCiState::WrongProducer => "integration_ci_producer",
        ExternalCiState::Unreadable => "integration_ci_unreadable",
        ExternalCiState::Missing => "integration_ci_missing",
        ExternalCiState::Pending | ExternalCiState::Passed => "integration_ci_pending",
    };
    let mut wait = task_owner_wait_on(tx, &step.candidate.author.task, reason)?;
    wait.next_at_ms = Some(progress.next_probe_at);
    crate::tasks::sync_task_notice_tx(
        tx,
        &format!("task:{}", step.candidate.author.task),
        Some(&wait),
        now,
    )
}

/// Policy can change during a probe. Close the same planned Step and its
/// queued CI intents before returning either preflight or readback work.
fn settle_ci_policy_error_tx(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    error: Error,
    now: i64,
) -> Result<Vec<Event>> {
    let reason = match error.failure_where.as_deref() {
        Some("publication.admission.ci_hardened") => "integration_ci_hardened",
        Some("publication.admission.ci_configuration") => "integration_ci_configuration",
        _ => return Err(error),
    };
    hold_publication_tx(tx, step, reason, &error, now)
}

fn settle_ci_verdict(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    progress: &ExternalCiProgress,
    now: i64,
) -> Result<Vec<Event>> {
    let combined = step
        .candidate
        .train
        .as_ref()
        .is_some_and(|t| t.members.len() > 1);
    crate::check_runs::close_external_ci_tx(tx, &step.candidate.author.task, &step.id, now, false)?;
    // CI identifies the outgoing tip, never an individual member of a stack.
    // Close its runs before releasing either half back to the FIFO.
    if combined {
        return release_train_tx(tx, step, true, progress.finding.as_deref(), now);
    }
    settle_integration_tx(
        tx,
        &step.id,
        IntegrationOutcome::Red,
        Some(&step.candidate.base),
        progress.finding.as_deref(),
        now,
    )
}

fn pr_receipt_matches(receipt: &TaskPrReceipt, intent: &TaskPrIntent, adopting: bool) -> bool {
    receipt.id > 0
        && receipt.number > 0
        && receipt.repository_id == intent.repository_id
        && receipt.head_ref == intent.head_ref
        && receipt.head_oid == intent.head_oid
        && receipt.base_ref == intent.base_ref
        && (adopting
            || (receipt.operation_marker == intent.operation_marker
                && receipt.candidate_digest == intent.candidate_digest))
        && intent.text.as_ref().is_none_or(|_| {
            receipt
                .text_digest
                .as_deref()
                .is_some_and(valid_text_digest)
        })
        && intent
            .previous
            .as_ref()
            .is_none_or(|previous| receipt.id == previous.id && receipt.number == previous.number)
}

fn valid_text_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn settle_forge(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    outcome: TaskForgeOutcome,
    now: i64,
) -> Result<(Vec<Event>, Option<String>)> {
    use IntegrationPhase::*;
    use TaskForgeOutcome::*;
    let kind = match step.phase {
        BranchPlanned | BranchSending | BranchUnknown => "push_branch",
        PrPlanned | PrSending | PrUnknown => "pr",
        _ => return Err(stale("Outcome is not for a branch or pull request step")),
    };
    let task = &step.candidate.author.task;
    let state = load_task_execution_state_on(tx, task)?;
    if state.rev != step.candidate.author.rev || state.r#gen != step.candidate.author.r#gen {
        return Err(stale(
            "Forge outcome no longer matches the Task revision and generation",
        ));
    }
    let unknown_reason = match outcome {
        Conflict if !step.phase.effect_pending() => {
            return Ok((
                hold_publication_tx(
                    tx,
                    step,
                    "integration_forge_conflict",
                    &Error::new(
                        ErrorCode::Conflict,
                        "The observed forge state conflicts with the frozen publication intent",
                    ),
                    now,
                )?,
                None,
            ));
        }
        Conflict => Some("integration_forge_readback"),
        Unreadable => Some("integration_forge_unreadable"),
        Unknown => Some("integration_forge_readback"),
        _ => None,
    };
    if let Some(reason) = unknown_reason {
        if !step.phase.effect_pending() {
            if let Some(events) = cancel_preparation_tx(tx, step, now)? {
                return Ok((events, None));
            }
            sync_task_wait_tx(tx, task, Some(reason), now)?;
            return Ok((Vec::new(), None));
        }
        if matches!(step.phase, BranchSending | PrSending) {
            advance(
                tx,
                StepFrom::ForgePending,
                "unknown",
                "outcome=?2,updated_at=?3",
                params![step.id, reason, now],
            )?;
            apply_task_execution_state_tx(
                tx,
                &reduce_task_execution(
                    &state,
                    &TaskExecutionEvent::IntegrationSettled {
                        outcome: IntegrationTaskOutcome::Unknown,
                    },
                )?
                .state,
                now,
            )?;
            sync_task_wait_tx(tx, task, Some(reason), now)?;
            return Ok((
                vec![integration_event(
                    tx,
                    task,
                    &step.id,
                    "task.step_unknown",
                    now,
                )?],
                None,
            ));
        }
        refresh_forge_tx(tx, params![step.id, reason, now])?;
        sync_task_wait_tx(tx, task, Some(reason), now)?;
        return Ok((Vec::new(), None));
    }

    let mut admission: Option<ForgeAdmission> = db!(tx.query_row(
        "SELECT admissions FROM integration_steps WHERE id=?1",
        [&step.id],
        |r| r.get::<_, Option<String>>(0)
    ))
    .as_deref()
    .map(decode_step)
    .transpose()?;
    let adopting = matches!(outcome, PrAdopted(_));
    let (journal_state, name, observed, event_kind) = match (&outcome, step.forge.as_ref()) {
        (BranchPublished(oid), Some(TaskForgeIntent::Branch { .. }))
            if core::api::is_git_oid(oid) =>
        {
            (
                "done",
                "published",
                Some(oid.as_str()),
                "task.branch_published",
            )
        }
        (
            PrPublished(receipt) | PrAdopted(receipt),
            Some(TaskForgeIntent::PullRequest { intent, .. }),
        ) if (!step.sender_started || (!adopting && step.pr_sender_leased))
            && !step.sender_armed
            && step.sender_process.is_none()
            && pr_receipt_matches(receipt, intent, adopting) =>
        {
            if let Some(admission) = admission.as_mut() {
                if adopting {
                    admission
                        .evidence
                        .insert("pr_action".into(), json!(PrAction::Adopt));
                }
                admission.pr_receipt = Some(receipt.clone());
            }
            (
                "done",
                "published",
                Some(receipt.head_oid.as_str()),
                "task.pr_published",
            )
        }
        (NotSent, Some(_)) if kind == "push_branch" || !step.sender_started => {
            ("failed", "not_sent", None, "task.forge_not_sent")
        }
        (LeaseLost, _) if kind == "push_branch" => {
            ("failed", "lease_lost", None, "task.branch_lease_lost")
        }
        _ => {
            return Err(stale(
                "Forge readback does not match the committed outgoing intent",
            ));
        }
    };
    let first_rejection = if matches!(name, "not_sent" | "lease_lost") {
        !db!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM integration_steps WHERE id<>?1 AND task_id=?2 AND kind=?3
             AND input=?4 AND new_oid=?5 AND state='failed' AND outcome=?6
             AND (?6<>'lease_lost' OR (transport=?7 AND json_extract(admissions,'$.forge.old_oid')
                 IS (SELECT json_extract(admissions,'$.forge.old_oid') FROM integration_steps WHERE id=?1))))",
            params![
                step.id,
                task,
                kind,
                encode_json(&step.candidate)?,
                outgoing_on(step)?,
                name,
                encode_json(&step.transport)?
            ],
            |r| r.get::<_, bool>(0),
        ))
    } else {
        false
    };
    let from = if step.phase.effect_pending() {
        StepFrom::ForgePending
    } else {
        StepFrom::Unsent
    };
    advance(
        tx,
        from,
        journal_state,
        "outcome=?2,observed_oid=?3,admissions=?4,updated_at=?5",
        params![
            step.id,
            name,
            observed,
            admission.as_ref().map(encode_json).transpose()?,
            now
        ],
    )?;
    if let Some(intent) = step.forge.as_ref() {
        let (resource_state, pr_number) = match (&outcome, name) {
            (PrPublished(receipt) | PrAdopted(receipt), _) => ("live", Some(receipt.number)),
            (_, "published") => ("live", None),
            _ => ("removed", None),
        };
        record_forge_resource_tx(tx, step, intent, resource_state, pr_number)?;
    }
    let mut state = state;
    if state.status == TaskStatus::Held {
        state = reduce_task_execution(
            &state,
            &TaskExecutionEvent::IntegrationSettled {
                outcome: IntegrationTaskOutcome::ReconciledStep,
            },
        )?
        .state;
        apply_task_execution_state_tx(tx, &state, now)?;
        let ticket = admission
            .as_ref()
            .ok_or_else(|| stale("Reconciled step has no queue ticket"))?
            .queue_ticket;
        set_publication_result_tx(tx, task, ticket, None, now)?;
    }
    let mut events = vec![integration_event(tx, task, &step.id, event_kind, now)?];
    let mut successor = None;
    if integration_control_pending(tx, task)? {
        events.extend(finish_cancelled_preparation(tx, step, now)?);
    } else if name == "published" || first_rejection || name == "lease_lost" {
        let next = if name != "published" {
            kind
        } else {
            match publication_policy(tx, step) {
                Ok(policy)
                    if kind == "push_branch"
                        && policy.task_publication == TaskPublicationMode::PullRequest =>
                {
                    "pr"
                }
                Ok(_) => "push_main",
                Err(error)
                    if error.failure_where.as_deref()
                        == Some("publication.admission.registration") =>
                {
                    // Readback has settled this effect. Keep its receipt and
                    // qualify the next publication against the new authority.
                    settlement::apply_publication_outcome_tx(
                        tx,
                        &state,
                        IntegrationTaskOutcome::Rebased { review: false },
                        now,
                    )?;
                    events.push(integration_event(
                        tx,
                        task,
                        &step.id,
                        "task.integration_requalification_required",
                        now,
                    )?);
                    return Ok((events, None));
                }
                Err(error)
                    if error.failure_where.as_deref()
                        == Some("publication.target.registration") =>
                {
                    events.push(block_task_tx(
                        tx,
                        task,
                        Some(&step.id),
                        "integration_target_configuration",
                        &error,
                        now,
                    )?);
                    return Ok((events, None));
                }
                Err(error) => return Err(error),
            }
        };
        let next_id = ulid::Ulid::generate().to_string();
        insert_step(
            tx,
            &next_id,
            next,
            &step.candidate,
            &step.transport,
            step.new_oid.as_deref(),
            now,
        )?;
        // Re-read a moved lease immediately once. The same rejection leaves
        // a fresh planned Step for the controller, with no infrastructure hold.
        if (name == "published" || (name == "lease_lost" && first_rejection))
            && !step.sender_armed
            && step.sender_process.is_none()
            && (kind != "pr" || step.pr_sender_leased || adopting)
        {
            successor = Some(next_id.clone());
        }
        if name == "lease_lost" && !first_rejection {
            // A new operation id bypasses the dispatcher's completed-id cache.
            // Persist the delay so a wake or restart cannot race the retry.
            refresh_forge_tx(tx, params![next_id, name, now])?;
        }
        sync_task_wait_tx(tx, task, Some("integration_preparing"), now)?;
    } else {
        settlement::apply_publication_outcome_tx(
            tx,
            &state,
            IntegrationTaskOutcome::RetryExhausted,
            now,
        )?;
    }
    Ok((events, successor))
}
