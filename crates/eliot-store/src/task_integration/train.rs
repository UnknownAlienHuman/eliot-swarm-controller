//! The open IntegrationStep is still the sole repository lease. Until main
//! admission, followers retain their tickets and can withdraw independently.
use super::*;
use crate::check_runs::required_result_checks;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Train {
    pub(super) merge_test: String,
    pub(super) members: Vec<Member>,
    pub(super) checked: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Member {
    pub(super) ticket: i64,
    pub(super) candidate: TaskPublicationCandidate,
    pub(super) squash: IntegrationRebuildInput,
}

impl TaskPublicationCandidate {
    pub(super) fn source_checks(
        &self,
        conn: &Connection,
        review_required: bool,
    ) -> Result<Vec<(String, core::api::ProjectPolicyCheck)>> {
        crate::check_runs::initial_checks(
            conn,
            &self.author.task,
            self.workflow_rev,
            review_required,
            Some(&self.check_runs),
        )
    }

    pub fn train_len(&self) -> Option<usize> {
        self.train.as_ref().map(|train| train.members.len())
    }

    pub fn train_members(&self) -> impl Iterator<Item = (&Self, &IntegrationRebuildInput)> {
        self.train
            .iter()
            .flat_map(|train| &train.members)
            .map(|m| (&m.candidate, &m.squash))
    }
}

pub(super) fn ticket_on(conn: &Connection, task: &str) -> Result<i64> {
    Ok(db!(conn.query_row(
        "SELECT queue_ticket FROM tasks WHERE id=?1",
        [task],
        |r| r.get(0)
    )))
}

impl Store {
    /// Freeze the Git range and encode it on a committed reader. Only this
    /// Store can construct a prepared input. It never authorizes a send.
    pub fn prepare_integration_rebuild(
        &self,
        id: &str,
        rebuild: IntegrationRebuildInput,
        members: Vec<(i64, TaskPublicationCandidate, IntegrationRebuildInput)>,
    ) -> Result<Option<PreparedIntegrationRebuild>> {
        let _snapshot = self.begin_projection()?;
        let mut step = read_step(&self.connection, id)?;
        if step.phase != IntegrationPhase::MergeTestSending
            || step.rebuild.is_some()
            || (members.is_empty() && rebuild.base == step.candidate.base)
            || [&rebuild.base, &rebuild.tree, &rebuild.commit]
                .into_iter()
                .any(|oid| !core::api::is_git_oid(oid))
            || [&rebuild.original_patch, &rebuild.rebuilt_patch]
                .into_iter()
                .flatten()
                .any(|id| !core::api::is_git_oid(id))
        {
            return Err(stale("Merge test has no matching prepared tree"));
        }
        if !members.is_empty() {
            let train = Train {
                merge_test: step.id.clone(),
                checked: None,
                members: members
                    .into_iter()
                    .map(|(ticket, candidate, squash)| Member {
                        ticket,
                        candidate,
                        squash,
                    })
                    .collect(),
            };
            let head = &train.members[0];
            let tip = &train.members.last().expect("nonempty train").squash;
            if head.candidate != step.candidate
                || head.squash.base != rebuild.base
                || tip.tree != rebuild.tree
                || tip.commit != rebuild.commit
            {
                return Err(stale(
                    "Prepared stack differs from the FIFO head or check range",
                ));
            }
            if !train.current(&self.connection)? {
                return Ok(None);
            }
            train.verify_members(&self.connection, &step.candidate, &step.transport)?;
            step.candidate.train = Some(train);
        }
        let input = encode_json(&step.candidate)?;
        Ok(Some(PreparedIntegrationRebuild {
            id: step.id,
            transport: step.transport,
            head: step.candidate,
            input,
            rebuild,
        }))
    }
}

impl Train {
    pub(super) fn current(&self, conn: &Connection) -> Result<bool> {
        let Some(head) = self.members.first() else {
            return Ok(false);
        };
        if ticket_on(conn, &head.candidate.author.task)? != head.ticket || head.ticket <= 0 {
            return Ok(false);
        }
        // Check the actual ordered prefix again inside the admission transaction.
        // Match selection's drained FIFO. Pending controls invalidate the
        // prefix instead of letting a later follower take the same position.
        let mut stmt = db!(conn.prepare_cached(
            "SELECT t.id,t.queue_ticket,t.rev,t.gen,t.result,
                    t.pending_edit_id IS NULL AND json_array_length(t.pending)=0
             FROM tasks t
             JOIN project_registrations p ON p.id=t.project_id
             JOIN task_attempts a ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
             WHERE t.queue_ticket<=?3 AND p.repo_common_dir=(SELECT p.repo_common_dir FROM project_registrations p
                JOIN tasks h ON h.project_id=p.id WHERE h.id=?1)
               AND t.status='queued' AND t.queue_ticket>0
               AND a.status IN ('parked','stopped')
               AND json_extract(t.result,'$.kind')='change'
             ORDER BY t.queue_ticket LIMIT ?2"
        ));
        let mut rows = db!(stmt.query(params![
            head.candidate.author.task,
            self.members.len() as i64 - 1,
            self.members.last().expect("nonempty train").ticket
        ]));
        for member in self.members.iter().skip(1) {
            let Some(row) = db!(rows.next()) else {
                return Ok(false);
            };
            let task = &member.candidate.author.task;
            if db!(row.get::<_, String>(0)) != *task
                || db!(row.get::<_, i64>(1)) != member.ticket
                || db!(row.get::<_, i64>(2)) != member.candidate.author.rev
                || db!(row.get::<_, i64>(3)) != member.candidate.author.r#gen
                || !db!(row.get::<_, bool>(5))
                || result_candidate(
                    task,
                    member.candidate.author.rev,
                    member.candidate.author.r#gen,
                    Some(decode_step(&db!(row.get::<_, String>(4)))?),
                )? != member.candidate
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn verify(
        &self,
        conn: &Connection,
        stack: &TaskPublicationCandidate,
        transport: &FrozenGitFetch,
    ) -> Result<Value> {
        let head = self
            .members
            .first()
            .ok_or_else(|| stale("Empty publication train"))?;
        if head.candidate.author != stack.author
            || head.candidate.workflow_rev != stack.workflow_rev
            || !self.current(conn)?
        {
            return Err(stale("FIFO train changed before admission")
                .with_where("publication.admission.workflow"));
        }
        self.verify_members(conn, stack, transport)
    }

    // Both callers have checked FIFO membership and the head in this transaction.
    fn verify_members(
        &self,
        conn: &Connection,
        stack: &TaskPublicationCandidate,
        transport: &FrozenGitFetch,
    ) -> Result<Value> {
        let head = &self.members[0];
        let mut evidence = Vec::with_capacity(self.members.len());
        let mut parent = &head.squash.base;
        let checks = required_result_checks(conn, &stack.author.task, stack.workflow_rev)?;
        for member in &self.members {
            let source = &member.candidate;
            // Retained trains may still mix revisions. Rebuild their prefix
            // before admitting any member under the head's workflow.
            if source.workflow_rev != stack.workflow_rev {
                return Err(stale("Train members have different workflow revisions")
                    .with_where("publication.admission.workflow"));
            }
            let squash = &member.squash;
            if source.train.is_some()
                || &squash.base != parent
                || ![&squash.base, &squash.tree, &squash.commit]
                    .into_iter()
                    .all(|oid| core::api::is_git_oid(oid))
                || (source.base != squash.base && (!squash.same_patch() || checks.is_empty()))
                || (source.base == squash.base && source.tree != squash.tree)
                || required_result_checks(conn, &source.author.task, source.workflow_rev)? != checks
            {
                return Err(stale(
                    "Stack does not preserve the reviewed changes and required checks",
                ));
            }
            // The Gate and Verdict authorize this source, not the stack.
            // Patch equivalence above and the checked tip below cover its squash.
            evidence.push(verify_source_admission(conn, source, transport)?);
            parent = &squash.commit;
        }
        let mut admission = evidence[0].clone();
        admission["members"] = Value::Array(evidence);
        if let Some(ids) = &self.checked {
            let last = self.members.last().expect("nonempty train");
            if stack.base != head.squash.base
                || stack.tree != last.squash.tree
                || stack.commit != *parent
                || transport.advertised_oid != stack.base
                || !db!(conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM integration_steps
                     WHERE id=?1 AND kind='merge_test' AND state='done' AND outcome='train_checked'
                       AND observed_oid=?2 AND new_oid=?3 AND json_extract(admissions,'$.rebuild.tree')=?4
                       AND json_extract(admissions,'$.check_runs')=json(?5))",
                    params![self.merge_test, stack.base, stack.commit, stack.tree, encode_json(ids)?],
                    |row| row.get::<_, bool>(0)
                ))
            {
                return Err(stale("Checked train differs from the outgoing range"));
            }
            let scope = CommandScope {
                op_id: self.merge_test.clone(),
                ..stack.author.clone()
            };
            admission["train_checks"] = json!(publication_check_receipts_on(
                conn,
                &scope,
                stack.workflow_rev,
                ids
            )?);
        }
        Ok(admission)
    }
}

impl Store {
    /// A failed interval contributes two boundaries. The minimum enclosing
    /// half also bounds a later right sibling after the left one publishes.
    pub fn integration_train(
        &self,
        step: &TaskIntegrationStep,
        base: &str,
    ) -> Result<(TaskPublicationMode, Vec<(i64, TaskPublicationCandidate)>)> {
        self.ensure_committed_reads()?;
        let conn = &self.connection;
        let mode = publication_policy(conn, step)?.task_publication;
        let head = &step.candidate;
        let ticket = ticket_on(conn, &head.author.task)?;
        let end: Option<i64> = db!(conn.query_row(
            "SELECT MIN(CASE WHEN ?2<=json_extract(admissions,'$.left_end')
                         THEN json_extract(admissions,'$.left_end') ELSE json_extract(admissions,'$.right_end') END)
             FROM integration_steps WHERE common_dir=?1 AND outcome='train_split'
             AND ?2 BETWEEN json_extract(admissions,'$.first_ticket') AND json_extract(admissions,'$.right_end')",
            params![step.transport.common_dir,ticket], |r| r.get(0)));
        verify_admission(conn, head, &step.transport)?;
        let mut members = vec![(ticket, head.clone())];
        let mut statement = db!(conn.prepare_cached(
            "SELECT t.id,t.queue_ticket,t.project_id FROM tasks t
             JOIN project_registrations p ON p.id=t.project_id
             JOIN task_attempts a ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
             WHERE p.repo_common_dir=?1 AND t.queue_ticket>?2 AND (?3 IS NULL OR t.queue_ticket<=?3)
               AND a.status IN ('parked','stopped')
               AND t.status='queued' AND json_extract(t.result,'$.kind')='change'
             ORDER BY t.queue_ticket"
        ));
        let mut rows = db!(statement.query(params![step.transport.common_dir, ticket, end]));
        let checks = required_result_checks(conn, &head.author.task, head.workflow_rev)?;
        if checks.is_empty() {
            return Ok((mode, Vec::new()));
        }
        while let Some(row) = db!(rows.next()) {
            let task: String = db!(row.get(0));
            if db!(row.get::<_, String>(2)) != step.transport.repository {
                break;
            }
            let candidate = match current_candidate(conn, &task) {
                Ok(candidate) => candidate,
                Err(e) if e.code == ErrorCode::StaleSubject => break,
                Err(e) => return Err(e),
            };
            match verify_admission(conn, &candidate, &step.transport) {
                Ok(_) => {}
                Err(e)
                    if matches!(
                        e.code,
                        ErrorCode::StaleSubject | ErrorCode::Unsupported | ErrorCode::NotAllowed
                    ) =>
                {
                    break;
                }
                Err(e) => return Err(e),
            };
            if required_result_checks(conn, &task, candidate.workflow_rev)? != checks {
                break;
            }
            members.push((db!(row.get(1)), candidate));
        }
        if members.len() == 1
            && head.base == base
            && head.check_runs.len() == checks.len()
            && end.is_none()
        {
            members.clear();
        }
        Ok((mode, members))
    }

    /// Read-only lookahead past the frozen stack. The repository's open
    /// Step still excludes every new publication, including this candidate.
    pub fn integration_lookahead(&self, id: &str) -> Result<Option<TaskPublicationCandidate>> {
        let step = self.integration_step(id)?;
        if !matches!(
            step.phase,
            IntegrationPhase::MergeTestSending | IntegrationPhase::PushPlanned
        ) || step.new_oid.is_none()
            || step.origin_wait_expired
        {
            return Ok(None);
        }
        let conn = &self.connection;
        let last = match &step.candidate.train {
            Some(train) => {
                train
                    .members
                    .last()
                    .ok_or_else(|| stale("Empty train"))?
                    .ticket
            }
            None if step.phase == IntegrationPhase::PushPlanned => {
                ticket_on(conn, &step.candidate.author.task)?
            }
            // An ordinary rebuild still has to be squashed. Its temporary
            // commit cannot be the next Task's expected parent.
            None => return Ok(None),
        };
        let task: Option<String> = db!(conn
            .query_row(
                "SELECT t.id FROM tasks t JOIN project_registrations p ON p.id=t.project_id
             JOIN task_attempts a ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
             WHERE p.repo_common_dir=?1 AND t.queue_ticket>?2 AND t.status='queued'
               AND a.status IN ('parked','stopped')
               AND json_extract(t.result,'$.kind')='change'
             ORDER BY t.queue_ticket LIMIT 1",
                params![step.transport.common_dir, last],
                |row| row.get(0)
            )
            .optional());
        let Some(task) = task else { return Ok(None) };
        let candidate = current_candidate(conn, &task)?;
        verify_admission(conn, &candidate, &step.transport)?;
        Ok(Some(candidate))
    }

    pub fn train_squash_inputs(
        &self,
        candidate: &TaskPublicationCandidate,
    ) -> Result<(TaskDefinition, Option<String>, Vec<String>)> {
        self.ensure_committed_reads()?;
        let (definition, done) = squash_prose(&self.connection, &candidate.author)?;
        let checks = required_result_checks(
            &self.connection,
            &candidate.author.task,
            candidate.workflow_rev,
        )?;
        Ok((
            definition,
            done,
            checks.into_iter().map(|(name, _)| name).collect(),
        ))
    }
}

/// Share the sender's proof, never its Task identity. The transaction also
/// closes pending controls individually and gives each member its own OID.
pub(super) fn settle_train_tx(
    tx: &Transaction<'_>,
    step: &TaskIntegrationStep,
    train: &Train,
    outcome: IntegrationTaskOutcome,
    event_kind: &str,
    now: i64,
) -> Result<Vec<Event>> {
    use IntegrationTaskOutcome::*;
    let mut events = Vec::new();
    for member in &train.members {
        let scope = &member.candidate.author;
        let task = &scope.task;
        let state = load_task_execution_state_on(tx, task)?;
        if state.rev != scope.rev || state.r#gen != scope.r#gen {
            return Err(stale("Train member changed during main readback"));
        }
        if !matches!(outcome, Published | Unknown) && integration_control_pending(tx, task)? {
            events.push(integration_event(
                tx,
                task,
                &step.id,
                "task.step_cancelled",
                now,
            )?);
            events.extend(settle_deferred_integration_controls_tx(
                tx, task, false, now,
            )?);
            continue;
        }
        let published = outcome == Published;
        let receipt = if published {
            train_receipt_tx(tx, step, member, now)?
        } else {
            step.id.clone()
        };
        let event = integration_event(tx, task, &receipt, event_kind, now)?;
        let status = apply_publication_outcome_tx(tx, &state, outcome, now)?.status;
        let ticket = if status == TaskStatus::Queued {
            event.seq
        } else {
            0
        };
        set_publication_result_tx(
            tx,
            task,
            ticket,
            published.then_some(&member.squash.commit),
            now,
        )?;
        events.push(event);
        if published {
            events.extend(settle_deferred_integration_controls_tx(
                tx, task, true, now,
            )?);
        }
    }
    Ok(events)
}
