use super::*;

impl Store {
    /// Read back only the exact committed plan after its admission revoked business authority.
    pub fn task_plan_replay_scope(
        &self,
        credential_digest: &str,
        request: &TaskPlanRequest,
    ) -> Result<Option<CommandScope>> {
        self.ensure_committed_reads()?;
        request.validate()?;
        task_plan_replay_scope_on(&self.connection, credential_digest, request)
    }

    pub fn submit_task_plan(
        &mut self,
        scope: &CommandScope,
        credential_digest: &str,
        request: &TaskPlanRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskPlanResponse>> {
        request.validate()?;
        if request.task_id != scope.task
            || request.rev != scope.rev
            || request.r#gen != scope.r#gen
            || request.attempt_id != scope.attempt_id
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Task plan scope does not match its credential",
            ));
        }
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Internal, "Task plan could not be encoded"))?;
        if secrets.contains_payload_secret(&payload) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task plan contains a credential",
            ));
        }
        let digest = canonical::digest(&payload)?;
        let principal = format!("attempt:{}", scope.attempt_id);
        self.ensure_committed_reads()?;
        if let Some(previous) = super::tasks::replay::<TaskPlanAdmission>(
            &self.connection,
            &request.id,
            &principal,
            "task.plan",
            &digest,
        )? {
            if task_plan_replay_scope_on(&self.connection, credential_digest, request)?.as_ref()
                != Some(scope)
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Task plan receipt belongs to another credential",
                ));
            }
            // Replay evidence is optional. A failure to record it cannot undo the
            // committed reply, and the Store's SQLite diagnostics report the failure.
            let events = self
                .record_task_plan_replay(&scope.task, &previous.receipt, now)
                .unwrap_or_default()
                .into_iter()
                .collect();
            return Ok(Change {
                value: previous.receipt,
                events,
            });
        }
        self.task_write(|tx| {
            if Self::task_credential_scope_on(tx, credential_digest)? != *scope {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Task manager credential changed before submission",
                ));
            }
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let transition = reduce_task_execution(
                &state,
                &TaskExecutionEvent::ManagerPlan {
                    scope: scope.clone(),
                    stop_op_id: request.id.clone(),
                },
            )?;
            require_task_manager_authority(tx, &scope.task, &scope.attempt_id)?;
            if let Some(agent) = task_agent_on(tx, &scope.attempt_id)?
                && let Some(stop) = detector::document_stop_tx(tx, scope, &agent, AttemptRole::Manager, None, now)?
            {
                let reason = match stop.value {
                    core::TaskStopCallbackResponse::Block { reason } =>
                        format!("{reason} Resubmit task.plan with a new id."),
                    core::TaskStopCallbackResponse::Continue =>
                        format!("Task sent for independent analysis. Unread: {}", stop.events[0].data["unread"]),
                };
                let value = record_task_plan_tx(tx, request, &principal, None, Some(reason), now)?;
                return Ok(Change { value, events: stop.events });
            }
            let receipt = record_task_plan_tx(tx, request, &principal, None, None, now)?;
            let mut events = persist_task_execution_transition_tx(tx, &transition, now)?;
            events.push(insert_task_event(
                tx, now, "task.plan_pending", &scope.task, json!({"task_id":scope.task,"scope":scope,"plan_pending_id":receipt.plan_pending_id}),
            )?);
            Ok(Change {
                value: receipt,
                events,
            })
        })
    }

    fn record_task_plan_replay(
        &mut self,
        task_id: &str,
        receipt: &TaskPlanResponse,
        now: i64,
    ) -> Result<Option<Event>> {
        // The accepted-pending reply and the single immutable terminal reply are
        // the only possible responses for one proposal, so status identifies the reply.
        let status = enum_text(receipt.status)?;
        let seen: bool = db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE kind='task.plan_replayed'
               AND json_extract(data,'$.receipt.plan_pending_id')=?1
               AND json_extract(data,'$.receipt.status')=?2)",
            params![receipt.plan_pending_id, status],
            |row| row.get(0),
        ));
        if seen {
            return Ok(None);
        }
        self.task_write(|tx| {
            insert_task_event(
                tx,
                now,
                "task.plan_replayed",
                task_id,
                json!({"task_id":task_id,"receipt":receipt}),
            )
        })
        .map(Some)
    }

    /// Read retained plan replies without exposing the proposal body or its credential binding.
    pub fn task_plan_receipts(&self, task_id: &str, section: TaskPlanSection<'_>) -> Result<Value> {
        const PAGE: usize = 32;
        const QUERY_LIMIT: i64 = PAGE as i64 + 1;
        self.ensure_committed_reads()?;
        match section {
            TaskPlanSection::Proposals { after } => {
                let mut query = db!(self.connection.prepare_cached(
                    "SELECT id, json_extract(receipt,'$.receipt') FROM task_admissions
                     WHERE method='task.plan' AND task_id=?1 AND id>?2 ORDER BY id LIMIT ?3"
                ));
                let rows = db!(query.query_map(
                    params![task_id, after.unwrap_or(""), QUERY_LIMIT],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                ));
                let mut proposals = Vec::new();
                let mut last_id = None;
                for row in rows {
                    let (id, raw) = db!(row);
                    if proposals.len() == PAGE {
                        return Ok(json!({"proposals":proposals,"next_after":last_id}));
                    }
                    proposals.push(decode_task_plan_reply(&raw, &id)?);
                    last_id = Some(id);
                }
                Ok(json!({"proposals":proposals,"next_after":null}))
            }
            TaskPlanSection::Proposal { id, after } => {
                // An admitted manager plan stops its author with the proposal ID.
                let proposal: Option<(String, i64, bool)> =
                    db!(self.connection.query_row(
                    "SELECT p.receipt->'receipt', p.created_at, a.attempt_id IS NULL OR a.stop_op_id IS p.id
                     FROM task_admissions p LEFT JOIN task_attempts a
                       ON a.attempt_id=p.receipt->'request'->>'attempt_id' AND a.role='manager'
                     WHERE p.id=?1 AND p.method='task.plan' AND p.task_id=?2",
                    params![id, task_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                ).optional());
                let (raw, created_at, admitted) = proposal.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "Task plan proposal not found")
                })?;
                let current = decode_task_plan_reply(&raw, id)?;
                let initial = if !admitted && current.status == TaskPlanStatus::Rejected {
                    current.clone()
                } else {
                    accepted_task_plan_reply(id)
                };
                let mut query = db!(self.connection.prepare_cached(
                    "SELECT seq,ts,json_extract(data,'$.receipt') FROM events
                     WHERE kind='task.plan_replayed' AND seq>?1
                       AND json_extract(data,'$.task_id')=?2
                       AND json_extract(data,'$.receipt.plan_pending_id')=?3
                     ORDER BY seq"
                ));
                let rows = db!(query.query_map(params![after, task_id, id], |row| Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?
                ))));
                let mut replays = Vec::new();
                for row in rows {
                    let (seq, at_ms, raw) = db!(row);
                    replays.push(
                        json!({"seq":seq,"at_ms":at_ms,"receipt":decode_task_plan_reply(&raw,id)?}),
                    );
                }
                Ok(json!({
                    "proposal_id":id, "created_at_ms":created_at,
                    "initial":initial, "current":current, "replays":replays, "next_after":null
                }))
            }
        }
    }

    /// Return ready direct Tasks, including historical rows with a blank
    /// project binding so they receive a durable Definition blocker.
    pub fn ready_direct_task(&self, task_id: &str) -> Result<Option<TaskClaimCandidate>> {
        self.ensure_committed_reads()?;
        self.connection
            .prepare_cached(
                "SELECT id,project_id,rev FROM tasks
                 WHERE id=?1 AND mode='direct' AND (status='ready' OR held_reason='gate:claim')",
            )
            .map_err(sql_error!())?
            .query_row([task_id], |row| {
                Ok(TaskClaimCandidate {
                    task_id: row.get(0)?,
                    project_id: row.get(1)?,
                    rev: row.get(2)?,
                })
            })
            .optional()
            .map_err(sql_error!())
    }

    pub fn ready_task_manager(
        &self,
        task_id: &str,
        principal: Option<&str>,
    ) -> Result<Option<(TaskClaimCandidate, bool)>> {
        self.ensure_committed_reads()?;
        let Some(candidate) = manager_candidate_on(&self.connection, task_id, principal.is_some())?
        else {
            return Ok(None);
        };
        let (revision, workflow) = manager_workflow_on(&self.connection)?;
        let authority = match self.remote_fence() {
            Some(fence) => TaskManagerAuthority::remote(&fence),
            None => task_manager_authority_on(
                &self.connection,
                principal.unwrap_or(TASK_MANAGER_CONTROLLER),
                &candidate.project_id,
                revision,
            )?,
        };
        let needs_owner = manager_claim_needs_owner(&workflow, &authority);
        Ok(Some((candidate, needs_owner)))
    }

    pub fn task_manager_start_receipt(
        &mut self,
        principal: &str,
        request: &TaskManagerStartRequest,
    ) -> Result<Option<TaskManagerStartResponse>> {
        self.ensure_committed_reads()?;
        request.validate()?;
        let digest = canonical::digest_serializable(request)?;
        let Some(fence) = self.remote_fence() else {
            return Ok(super::tasks::replay::<TaskManagerAdmission>(
                &self.connection,
                &request.id,
                principal,
                "task.manager.start",
                &digest,
            )?
            .map(|record| record.response));
        };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Internal, "Manager assignment encoding failed"))?;
        fence.verify_tx(
            &tx,
            "task.manager.start",
            super::tasks::RemoteScope::Task(&payload),
        )?;
        let result = fence
            .replay::<TaskManagerAdmission>(&tx, &request.id, "task.manager.start", &digest)?
            .map(|record| record.response);
        tx.commit().map_err(sql_error!())?;
        Ok(result)
    }

    pub fn admit_task_manager(
        &mut self,
        caller: Option<&str>,
        request: &TaskManagerStartRequest,
        input: &TaskClaimInput,
        now: i64,
    ) -> Result<Change<TaskManagerStartResponse>> {
        request.validate()?;
        validate_ulid(&input.op_id)?;
        let digest = canonical::digest_serializable(request)?;
        let explicit = caller.is_some();
        let principal = caller.unwrap_or(TASK_MANAGER_CONTROLLER);
        super::tasks::RemoteFence::refuse_unfenced(principal)?;
        let remote = self.remote_fence();
        self.task_write(|tx| {
            let payload = serde_json::to_value(request)
                .map_err(|_| Error::new(ErrorCode::Internal, "Manager assignment encoding failed"))?;
            let remote_project = remote
                .as_ref()
                .map(|fence| {
                    fence.verify_tx(
                        tx,
                        "task.manager.start",
                        super::tasks::RemoteScope::Task(&payload),
                    )
                })
                .transpose()?;
            let replayed = if let Some(fence) = &remote {
                fence.replay::<TaskManagerAdmission>(
                    tx,
                    &request.id,
                    "task.manager.start",
                    &digest,
                )?
            } else {
                super::tasks::replay::<TaskManagerAdmission>(
                    tx,
                    &request.id,
                    principal,
                    "task.manager.start",
                    &digest,
                )?
            };
            if let Some(record) = replayed {
                return Ok(Change::without_events(record.response));
            }
            if let Some(verified) = &remote_project {
                verified.require_fresh_tx(tx)?;
            }
            validate_id_age(&request.id, now)?;
            let receipt_principal = remote
                .as_ref()
                .map_or_else(|| principal.to_owned(), |fence| fence.receipt_principal());
            let remote = remote.zip(remote_project.map(|verified| verified.primary_project));
            if super::command_binding(tx, &request.id)?.is_some() || super::write_exists(tx, &request.id)? {
                return Err(Error::new(ErrorCode::IdConflict, "Manager assignment id is already bound"));
            }
            let state = load_task_execution_state_on(tx, &request.task_id)?;
            if state.rev != request.expected_rev {
                return Err(Error::new(ErrorCode::StaleRevision, "Task revision changed before manager admission"));
            }
            let candidate = manager_candidate_on(tx, &request.task_id, explicit)?.ok_or_else(|| {
                Error::new(ErrorCode::Conflict, "Task already has a manager or pending plan, or cannot start planning")
            })?;
            let (workflow_rev, workflow) = manager_workflow_on(tx)?;
            let authority = match &remote {
                Some((fence, _)) => TaskManagerAuthority::remote(fence),
                None => task_manager_authority_on(tx, principal, &candidate.project_id, workflow_rev)?,
            };
            let mut blocker = input.external_blockers.iter()
                .min_by_key(|b| b.reason == ClaimBlockerReason::Definition).cloned();
            let mut events = Vec::new();
            let mut attempt = None;
            let needs_owner = manager_claim_needs_owner(&workflow, &authority);
            if needs_owner {
                blocker = Some(manager_blocker(ClaimBlockerReason::Definition, &candidate.task_id,
                    "The claim Gate requires an explicit Owner manager assignment"));
            } else if let Some(route) = input.route_binding.as_ref() {
                blocker = role_route_admission_blocker_on(tx, &candidate.project_id, route, None)?;
                if blocker.is_none() && !Store::manager_routes_on(tx, &candidate.task_id, &candidate.project_id)?
                    .iter().any(|(_, allowed)| allowed.id == route.route_id)
                {
                    blocker = Some(manager_blocker(ClaimBlockerReason::Definition,
                        &route.route_id, "The selected manager route is no longer permitted"));
                }
                if blocker.is_none() {
                    let ordinal: i64 = db!(tx.query_row(
                        "SELECT COALESCE(MAX(n),0) FROM task_attempts WHERE task_id=?1 AND role='manager'",
                        [&candidate.task_id], |row| row.get(0),
                    ));
                    let admitted = TaskAttempt {
                        id: request.id.clone(), task: candidate.task_id.clone(), role: AttemptRole::Manager,
                        n: ordinal.checked_add(1).ok_or_else(|| Error::new(ErrorCode::Unavailable, "Manager Attempt number exhausted"))?,
                        r#gen: state.r#gen, authorized_rev: state.rev,
                        route_binding: route.clone(), status: AttemptStatus::Starting, native_work: NativeWorkEvidence::NotObserved,
                        deadline_ms: i64::MAX,
                        independence: None,
                    };
                    events.extend(admit_auxiliary_attempt_tx(tx, &state, admitted.clone(), &input.op_id, now)?);
                    super::tasks::clear_task_plan_readiness_tx(tx, &candidate.task_id)?;
                    events.push(insert_task_event(tx, now, "task.manager_admitted", &candidate.task_id, json!({"task_id":candidate.task_id,"rev":state.rev,"gen":state.r#gen,"attempt_id":admitted.id}))?);
                    attempt = Some(admitted);
                }
            } else if blocker.is_none() {
                blocker = Some(manager_blocker(ClaimBlockerReason::Definition, &candidate.project_id,
                    "The Task Project needs a manager route"));
            }
            sync_manager_admission_wait(tx, &candidate.task_id, needs_owner, blocker.as_ref(), now)?;
            let response = TaskManagerStartResponse {
                id: request.id.clone(), task_id: candidate.task_id, rev: state.rev, attempt, claim_blocker: blocker,
            };
            if explicit {
                // A caller's ID is reserved for every write path.
                super::insert_write_tx(
                    tx, &request.id, &receipt_principal, "task.manager.start", &digest, "null", now
                )?;
            }
            if explicit || response.attempt.is_some() {
                super::tasks::insert_task_admission_tx(
                    tx, &request.id, &receipt_principal, "task.manager.start", &digest, &response.task_id,
                    &TaskManagerAdmission { response: response.clone(), authority }, now,
                )?;
            }
            if let Some((fence, project)) = &remote {
                let outcome = json!({"task_id": &response.task_id, "attempt_id": response.attempt.as_ref().map(|attempt| &attempt.id), "claim_blocked": response.claim_blocker.is_some()});
                events.push(fence.audit_tx(tx, now, &request.id, "task.manager.start", project, outcome)?);
            }
            Ok(Change { value: response, events })
        })
    }
}
