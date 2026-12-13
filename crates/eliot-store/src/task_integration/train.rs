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
    pub fn train_pr_text(&self) -> Option<TaskPublicationText> {
        let count = self.train.as_ref()?.members.len();
        Some(TaskPublicationText {
            title: format!("Integrate {count} Tasks"),
            description: format!(
                "This FIFO batch contains {count} squashed changes through {}. Each commit identifies its Task and generation.",
                self.commit
            ),
        })
    }

    pub fn has_checks(&self) -> bool {
        !self.check_runs.is_empty()
    }

    pub fn train_members(&self) -> impl Iterator<Item = (&Self, &IntegrationRebuildInput)> {
        self.train
            .iter()
            .flat_map(|train| &train.members)
            .map(|m| (&m.candidate, &m.squash))
    }
}

fn ticket_on(conn: &Connection, task: &str) -> Result<i64> {
    Ok(db!(conn.query_row(
        "SELECT queue_ticket FROM tasks WHERE id=?1",
        [task],
        |r| r.get(0)
    )))
}

impl Train {
    pub(super) fn current(&self, conn: &Connection) -> Result<bool> {
        if workflow_asks_owner(conn)?.1 {
            return Ok(false);
        }
        let Some(head) = self.members.first() else {
            return Ok(false);
        };
        if ticket_on(conn, &head.candidate.author.task)? != head.ticket || head.ticket <= 0 {
            return Ok(false);
        }
        // Check the actual ordered prefix again inside the admission transaction.
        // A review reservation or a re-queued follower must never be skipped.
        let mut stmt = db!(conn.prepare_cached(
            "SELECT t.id,t.queue_ticket,t.status FROM tasks t
             JOIN project_registrations p ON p.id=t.project_id
             WHERE p.repo_common_dir=(SELECT p.repo_common_dir FROM project_registrations p
                JOIN tasks h ON h.project_id=p.id WHERE h.id=?1)
               AND t.status IN ('queued','review') AND t.queue_ticket>0
               AND json_extract(t.result,'$.kind')='change'
             ORDER BY t.queue_ticket"
        ));
        let mut rows = db!(stmt.query([&head.candidate.author.task]));
        for member in self.members.iter().skip(1) {
            let Some(row) = db!(rows.next()) else {
                return Ok(false);
            };
            let task = &member.candidate.author.task;
            if db!(row.get::<_, String>(0)) != *task
                || db!(row.get::<_, i64>(1)) != member.ticket
                || db!(row.get::<_, String>(2)) != "queued"
                || integration_control_pending(conn, task)?
                || current_candidate(conn, task)? != member.candidate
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
        if head.candidate.author != stack.author || !self.current(conn)? {
            return Err(stale("FIFO train changed before admission")
                .with_where("publication.admission.workflow"));
        }
        let mut evidence = Vec::new();
        let mut parent = &head.squash.base;
        let checks = required_result_checks(conn, &stack.author.task, stack.workflow_rev)?;
        for member in &self.members {
            let source = &member.candidate;
            let squash = &member.squash;
            if source.train.is_some()
                || &squash.base != parent
                || ![&squash.base, &squash.tree, &squash.commit]
                    .into_iter()
                    .all(|oid| core::api::is_git_oid(oid))
                || (source.base != squash.base
                    && (squash.original_patch.is_none()
                        || squash.original_patch != squash.rebuilt_patch
                        || source.check_runs.is_empty()))
                || (source.base == squash.base && source.tree != squash.tree)
                || required_result_checks(conn, &source.author.task, source.workflow_rev)? != checks
            {
                return Err(stale(
                    "Stack does not preserve the reviewed changes and required checks",
                ));
            }
            evidence.push(verify_admission(conn, source, transport)?);
            parent = &squash.commit;
        }
        let mut admission = evidence[0].clone();
        admission["members"] = json!(evidence);
        if let Some(ids) = &self.checked {
            let last = self.members.last().expect("nonempty train");
            if stack.base != head.squash.base
                || stack.tree != last.squash.tree
                || stack.commit != *parent
                || transport.advertised_oid != stack.base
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
    ) -> Result<Vec<(i64, TaskPublicationCandidate)>> {
        self.ensure_committed_reads()?;
        let conn = &self.connection;
        if workflow_asks_owner(conn)?.1 {
            return Ok(Vec::new());
        }
        let head = &step.candidate;
        let ticket = ticket_on(conn, &head.author.task)?;
        let end: Option<i64> = db!(conn.query_row(
            "SELECT MIN(CASE WHEN ?2<=json_extract(admissions,'$.left_end')
                         THEN json_extract(admissions,'$.left_end') ELSE json_extract(admissions,'$.right_end') END)
             FROM integration_steps WHERE common_dir=?1 AND outcome='train_split'
             AND ?2 BETWEEN json_extract(admissions,'$.first_ticket') AND json_extract(admissions,'$.right_end')",
            params![step.transport.common_dir,ticket], |r| r.get(0)));
        let mut members = vec![(ticket, head.clone())];
        let mut statement = db!(conn.prepare_cached(
            "SELECT t.id,t.queue_ticket,t.project_id,t.status,a.status FROM tasks t
             JOIN project_registrations p ON p.id=t.project_id
             LEFT JOIN task_attempts a ON a.task_id=t.id AND a.attempt_id=t.current_attempt_id
             WHERE p.repo_common_dir=?1 AND t.queue_ticket>?2 AND (?3 IS NULL OR t.queue_ticket<=?3)
               AND t.status IN ('queued','review') AND json_extract(t.result,'$.kind')='change'
             ORDER BY t.queue_ticket"
        ));
        let mut rows = db!(statement.query(params![step.transport.common_dir, ticket, end]));
        let checks = required_result_checks(conn, &head.author.task, head.workflow_rev)?;
        while let Some(row) = db!(rows.next()) {
            let task: String = db!(row.get(0));
            if db!(row.get::<_, String>(2)) != step.transport.repository
                || db!(row.get::<_, String>(3)) != "queued"
                || !matches!(
                    db!(row.get::<_, Option<String>>(4)).as_deref(),
                    Some("parked" | "stopped")
                )
            {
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
            }
            if required_result_checks(conn, &task, candidate.workflow_rev)? != checks {
                break;
            }
            members.push((db!(row.get(1)), candidate));
        }
        if end.is_none() && members.len() == 1 {
            members.clear();
        }
        Ok(members)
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
    let mut retry = false;
    for (i, member) in train.members.iter().enumerate() {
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
        // A proven unsent retry re-admits the original exact stack. Return
        // followers to their tickets until that new sender is committed.
        let result = if outcome == NotSent && i > 0 && state.status == TaskStatus::Integrating {
            Rebased { review: false }
        } else {
            outcome
        };
        let transition = reduce_task_execution(
            &state,
            &TaskExecutionEvent::IntegrationSettled { outcome: result },
        )?;
        apply_task_execution_state_tx(tx, &transition.state, now)?;
        retry |= transition.state.status == TaskStatus::Integrating && result == NotSent;
        let ticket = match transition.state.status {
            TaskStatus::Queued if matches!(result, Rebased { .. }) => member.ticket,
            TaskStatus::Queued => event.seq,
            TaskStatus::Integrating => member.ticket,
            _ => 0,
        };
        set_publication_result_tx(tx, task, ticket, published.then_some(&member.squash.commit))?;
        events.push(event);
        if published {
            events.extend(settle_deferred_integration_controls_tx(
                tx, task, true, now,
            )?);
        }
    }
    if retry {
        insert_step(
            tx,
            &ulid::Ulid::generate().to_string(),
            "push_main",
            &step.candidate,
            &step.transport,
            step.new_oid.as_deref(),
            now,
        )?;
    }
    Ok(events)
}
