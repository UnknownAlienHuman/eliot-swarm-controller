use super::*;

impl Store {
    /// Replay an identical Task adoption or refuse a native session already
    /// retained by a Swarm Agent or Task Attempt. The write path repeats this
    /// check under its transaction before creating any Task state.
    pub fn task_adoption_receipt(
        &self,
        principal: &str,
        request: &TaskAdoptRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Option<TaskAdoptResponse>> {
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Only the Owner can adopt an external Task session",
            ));
        }
        request.validate()?;
        self.ensure_committed_reads()?;
        let digest = canonical::digest_serializable(request)?;
        if let Some(receipt) =
            Self::external_adoption_receipt_on(&self.connection, &request.id, &digest)?
        {
            return Ok(Some(receipt));
        }
        let admission =
            TaskAdmission::prepare(principal, &request.id, "task.adopt", request, secrets, now)?;
        if let Some(mut receipt) = admission.replay_on(&self.connection)? {
            Self::resolve_adoption_cancellation(&self.connection, &mut receipt)?;
            return Ok(Some(receipt));
        }
        Self::require_external_session_unmanaged(
            &self.connection,
            &request.native.native_scope,
            &request.native.native_ref,
        )?;
        Ok(None)
    }

    /// Fence adopted Task admission against Project registration changes both
    /// before Workspace preparation and at the Store's final start checks.
    pub fn require_task_adoption_project(&self, scope: &CommandScope) -> Result<()> {
        scope.validate()?;
        self.ensure_committed_reads()?;
        Self::require_task_adoption_project_on(&self.connection, scope)
    }

    /// Atomically creates a direct Task, claims its first Attempt, binds the
    /// exact observed native session and writes the idempotent adoption receipt.
    #[expect(
        clippy::too_many_arguments,
        reason = "Task adoption binds the exact external session, accepted Project and claim admission"
    )]
    pub fn adopt_external_task(
        &mut self,
        principal: &str,
        request: &TaskAdoptRequest,
        claim: &TaskClaimInput,
        accepted_project: &ProjectRegistrationView,
        scope_admission: Result<()>,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskAdoptResponse>> {
        self.adopt_external_task_inner(
            principal,
            request,
            claim,
            accepted_project,
            scope_admission,
            secrets,
            now,
            None,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Task adoption replay shares the exact admission transaction and fences"
    )]
    fn adopt_external_task_inner(
        &mut self,
        principal: &str,
        request: &TaskAdoptRequest,
        claim: &TaskClaimInput,
        accepted_project: &ProjectRegistrationView,
        scope_admission: Result<()>,
        secrets: &core::SecretPolicy,
        now: i64,
        replay_adopt_outcome: Option<&str>,
    ) -> Result<Change<TaskAdoptResponse>> {
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Only the Owner can adopt an external Task session",
            ));
        }
        request.validate()?;
        validate_ulid(&claim.op_id)?;
        validate_ulid(&claim.attempt_id)?;
        if claim.task_id != request.id
            || claim.expected_rev != 1
            || claim.op_id == request.id
            || claim
                .route_binding
                .as_ref()
                .is_none_or(|binding| binding.route_id != request.route_id)
            || accepted_project.id != request.definition.project_id
        {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task adoption claim, route or accepted Project does not match the request",
            ));
        }
        self.ensure_committed_reads()?;
        let admission =
            TaskAdmission::prepare(principal, &request.id, "task.adopt", request, secrets, now)?;
        let admission = match replay_adopt_outcome {
            Some(outcome) => admission.with_replay_adopt_outcome(outcome),
            None => admission,
        };
        let request_digest = canonical::digest_serializable(request)?;
        let claim_digest = canonical::digest_serializable(claim)?;
        self.task_write(|tx| {
            let mut change = if let Some(receipt) =
                Self::external_adoption_receipt_on(tx, &request.id, &request_digest)?
            {
                Change::without_events(receipt)
            } else {
                admission.commit_with(tx, |tx, _payload| {
                Self::require_external_session_unmanaged(
                    tx,
                    &request.native.native_scope,
                    &request.native.native_ref,
                )?;
                let current_project = super::projects::project_registration_tx(
                    tx,
                    &request.definition.project_id,
                )?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task Project is not registered"))?;
                if !Self::same_adoption_project(&current_project, accepted_project) {
                    return Err(Error::new(
                        ErrorCode::StaleRevision,
                        "Task Project registration changed after adoption preflight",
                    ));
                }
                let (workflow_rev, workflow) = super::tasks::accepted_task_workflow(tx)?;
                let create = TaskCreateRequest {
                    id: request.id.clone(),
                    definition: request.definition.clone(),
                };
                let created = super::tasks::create_task_definition_tx(
                    tx,
                    &create,
                    Ok(super::definitions::AcceptedWorkflowPolicy {
                        workflow_rev,
                        review: workflow.review,
                    }),
                    scope_admission,
                    now,
                )?;
                let candidates = admission_gate::selected_routes_for_task_on(tx, &request.id, &request.definition.project_id)?;
                let (routes_rev, route) = if replay_adopt_outcome.is_some() {
                    candidates.into_iter().find(|(_, route)| route.id == request.route_id)
                } else {
                    admission_gate::first_available_executor_on(tx, candidates, &[])?
                }.ok_or_else(|| Error::new(ErrorCode::ProfileError, "No Task executor route is selected"))?;
                let binding = claim.route_binding.as_ref().ok_or_else(|| {
                    Error::new(ErrorCode::ScopeMismatch, "Task adoption requires a bound route")
                })?;
                if routes_rev != binding.routes_rev
                    || route.id != binding.route_id
                    || route.qualification_profile() != binding.process_profile_id
                    || !route.has_task_model()
                {
                    return Err(Error::new(
                        ErrorCode::StaleRevision,
                        "The selected Task route changed after adoption preflight",
                    ));
                }
                let claim_change = Self::claim_task_tx(tx, claim, now, &claim_digest)?;
                let Some(attempt) = claim_change.value.attempt.as_ref() else {
                    // The claim opened an Owner gate instead of admitting an
                    // Attempt: keep the Task, gate and session binding and
                    // wait for approval. Anything else without an Attempt is
                    // still a conflict.
                    if Self::claim_task_gate_on(tx, &request.id)?.is_none() {
                        let detail = claim_change
                            .value
                            .claim_blocker
                            .as_ref()
                            .and_then(|blocker| blocker.detail.as_deref())
                            .unwrap_or(
                                "Task claim admission is waiting for an Owner gate or blocker",
                            );
                        return Err(Error::new(ErrorCode::Conflict, detail));
                    }
                    let response = TaskAdoptResponse {
                        id: request.id.clone(),
                        task_id: request.id.clone(),
                        attempt_id: None,
                        start_id: None,
                        state: TaskAdoptionState::Pending,
                    };
                    tx.execute(
                        "INSERT INTO task_adoption_pending(
                            adoption_id,task_id,request_digest,native_scope,native_ref,
                            project_id,project_revision,project_checkout,project_common_dir,
                            claim_input_json,created_at,updated_at
                         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?11)",
                        params![
                            request.id,
                            request.id,
                            request_digest,
                            request.native.native_scope,
                            request.native.native_ref,
                            accepted_project.id,
                            accepted_project.revision,
                            accepted_project.checkout,
                            accepted_project.repo_common_dir,
                            encode_json(claim)?,
                            now,
                        ],
                    )
                    .map_err(sql_error!())?;
                    return Ok(TaskAdmissionOutcome {
                        task_id: created.task_id.clone(),
                        receipt: super::tasks::admission_response(&response)?,
                        response,
                        event_kind: "task.adoption_pending",
                        events: claim_change.events,
                        requeue: false,
                    });
                };
                if &attempt.route_binding != binding
                    || attempt.task != request.id
                    || attempt.r#gen != 1
                    || claim_change.value.task.task_id != request.id
                    || claim_change.value.task.status != TaskStatus::Claimed
                {
                    return Err(Error::new(
                        ErrorCode::ScopeMismatch,
                        "Task claim did not admit the selected route and Attempt",
                    ));
                }
                let response = TaskAdoptResponse {
                    id: request.id.clone(),
                    task_id: request.id.clone(),
                    attempt_id: Some(attempt.id.clone()),
                    start_id: Some(claim.op_id.clone()),
                    state: TaskAdoptionState::Admitted,
                };
                tx.execute(
                    "INSERT INTO task_adoption_receipts(
                        task_id,gen,attempt_id,adoption_id,start_op_id,request_digest,native_scope,native_ref,
                        project_id,project_revision,project_checkout,project_common_dir,
                        claim_input_json,state,created_at,updated_at
                     ) VALUES (?1,?2,?3,?1,?4,?5,?6,?7,?8,?9,?10,?11,?12,'admitted',?13,?13)",
                    params![
                        response.task_id,
                        attempt.r#gen,
                        attempt.id,
                        claim.op_id,
                        request_digest,
                        request.native.native_scope,
                        request.native.native_ref,
                        accepted_project.id,
                        accepted_project.revision,
                        accepted_project.checkout,
                        accepted_project.repo_common_dir,
                        encode_json(claim)?,
                        now,
                    ],
                )
                .map_err(sql_error!())?;
                Ok(TaskAdmissionOutcome {
                    task_id: created.task_id,
                    receipt: super::tasks::admission_response(&response)?,
                    response,
                    event_kind: "task.adopted",
                    events: claim_change.events,
                    requeue: false,
                })
                })?
            };
            if replay_adopt_outcome.is_some() && change.value.state != TaskAdoptionState::Pending {
                let (Some(start_id), Some(attempt_id)) =
                    (change.value.start_id.as_deref(), change.value.attempt_id.as_deref())
                else {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Restored Task adoption has no bound start intent",
                    ));
                };
                intents::retain_adopted_start_tx(tx, start_id, request, attempt_id, now)?;
            }
            if replay_adopt_outcome.is_none() {
                Self::resolve_adoption_cancellation(tx, &mut change.value)?;
            }
            Ok(change)
        })
    }

    /// Resolve the live outcome of a cancelled pre-claim adoption after its
    /// reservation was released. The historical admission stays as recorded.
    fn resolve_adoption_cancellation(
        connection: &Connection,
        receipt: &mut TaskAdoptResponse,
    ) -> Result<()> {
        if receipt.state == TaskAdoptionState::Pending
            && db!(connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?1 AND status='cancelled')",
                [&receipt.task_id],
                |row| row.get::<_, bool>(0),
            ))
        {
            receipt.state = TaskAdoptionState::Cancelled;
        }
        Ok(())
    }

    /// Reapply a Task adoption control frame without starting another process.
    /// The original Attempt, session receipt and event transition are restored;
    /// its start intent is reset to unknown for exact-op readback after boot.
    pub(crate) fn restore_external_task_adoption(
        &mut self,
        request: &TaskAdoptRequest,
        claim: &TaskClaimInput,
        secrets: &core::SecretPolicy,
        now: i64,
        replay_adopt_outcome: &str,
    ) -> Result<()> {
        request.validate()?;
        self.ensure_committed_reads()?;
        let project = super::projects::project_registration_tx(
            &self.connection,
            &request.definition.project_id,
        )?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task Project is not registered"))?;
        self.adopt_external_task_inner(
            "owner",
            request,
            claim,
            &project,
            Ok(()),
            secrets,
            now,
            Some(replay_adopt_outcome),
        )?;
        Ok(())
    }

    pub(crate) fn adoption_control_claim_on(
        connection: &Connection,
        id: &str,
    ) -> Result<TaskClaimInput> {
        let bound: Option<(String, i64, String, String, String)> = connection
            .query_row(
                "SELECT task_id,gen,attempt_id,start_op_id,claim_input_json
                 FROM task_adoption_receipts WHERE adoption_id=?1",
                [id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some((task_id, generation, attempt_id, start_op_id, raw)) = bound {
            let claim: TaskClaimInput = serde_json::from_str(&raw).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored Task adoption claim input is invalid",
                )
            })?;
            validate_ulid(&claim.op_id)?;
            validate_ulid(&claim.attempt_id)?;
            if claim.task_id != task_id
                || claim.task_id != id
                || claim.expected_rev != 1
                || generation != 1
                || claim.attempt_id != attempt_id
                || claim.op_id != start_op_id
                || claim.op_id == id
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored Task adoption claim input has an invalid start binding",
                ));
            }
            return Ok(claim);
        }
        let pending: Option<(String, String)> = connection
            .query_row(
                "SELECT task_id,claim_input_json FROM task_adoption_pending WHERE adoption_id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((task_id, raw)) = pending else {
            return Err(Error::new(
                ErrorCode::NotFound,
                "Task adoption claim input is missing",
            ));
        };
        let claim: TaskClaimInput = serde_json::from_str(&raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Stored Task adoption claim input is invalid",
            )
        })?;
        validate_ulid(&claim.op_id)?;
        validate_ulid(&claim.attempt_id)?;
        if claim.task_id != task_id
            || claim.task_id != id
            || claim.expected_rev != 1
            || claim.op_id == id
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Stored Task adoption claim input has an invalid start binding",
            ));
        }
        Ok(claim)
    }

    fn external_adoption_receipt_on(
        connection: &Connection,
        id: &str,
        digest: &[u8],
    ) -> Result<Option<TaskAdoptResponse>> {
        let row = connection
            .query_row(
                "SELECT request_digest,task_id,attempt_id,start_op_id,state
             FROM task_adoption_receipts WHERE adoption_id=?1",
                [id],
                |row| {
                    let state: String = row.get(4)?;
                    let state = match state.as_str() {
                        "refused" => TaskAdoptionState::Refused,
                        _ => TaskAdoptionState::Admitted,
                    };
                    Ok((
                        row.get::<_, Vec<u8>>(0)?,
                        TaskAdoptResponse {
                            id: id.to_owned(),
                            task_id: row.get(1)?,
                            attempt_id: row.get(2)?,
                            start_id: row.get(3)?,
                            state,
                        },
                    ))
                },
            )
            .optional()
            .map_err(sql_error!())?;
        match row {
            Some((prior, receipt)) if prior == digest => return Ok(Some(receipt)),
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task adoption ID is already bound to another request",
                ));
            }
            None => {}
        }
        let pending: Option<(Vec<u8>, String)> = connection
            .query_row(
                "SELECT request_digest,task_id FROM task_adoption_pending WHERE adoption_id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        match pending {
            Some((prior, task_id)) if prior == digest => Ok(Some(TaskAdoptResponse {
                id: id.to_owned(),
                task_id,
                attempt_id: None,
                start_id: None,
                state: TaskAdoptionState::Pending,
            })),
            Some(_) => Err(Error::new(
                ErrorCode::IdConflict,
                "Task adoption ID is already bound to another request",
            )),
            None => Ok(None),
        }
    }

    /// Retained adoption claim for a gate-waiting Task, if any.
    pub(super) fn pending_adoption_claim_on(
        tx: &Transaction<'_>,
        task: &str,
    ) -> Result<Option<TaskClaimInput>> {
        let raw: Option<String> = tx
            .query_row(
                "SELECT claim_input_json FROM task_adoption_pending WHERE task_id=?1",
                [task],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        raw.map(|raw| {
            serde_json::from_str(&raw).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Stored Task adoption claim input is invalid",
                )
            })
        })
        .transpose()
    }

    /// True when a retained adoption claim names a session owned by a
    /// different harness or account than the given binding. Routine route
    /// drift (model, verified version, profile revision, route id) keeps the
    /// same session owner and still binds. Missing bindings never match:
    /// binding a session adopted for one harness to another is refused, and
    /// cancel plus re-adopt is the only way out of a true cross-harness
    /// mismatch. No re-bind exists because the session itself cannot move.
    pub(super) fn adoption_route_mismatch(
        claim: &TaskClaimInput,
        binding: &AcceptedRouteBinding,
    ) -> bool {
        let Some(retained) = claim.route_binding.as_ref() else {
            return true;
        };
        !retained.same_session_owner(binding)
    }

    /// Bind a gate-waiting adoption when its approval-time claim admits an
    /// Attempt: move the pending row into the admitted receipts with the
    /// real Attempt and start ids. No pending row means no adoption waits.
    /// Claim admission has already checked the retained session owner in
    /// this transaction.
    pub(super) fn admit_pending_task_adoption_tx(
        tx: &Transaction<'_>,
        input: &TaskClaimInput,
        r#gen: i64,
        now: i64,
    ) -> Result<()> {
        let moved = tx
            .execute(
                "INSERT INTO task_adoption_receipts(
                    task_id,gen,attempt_id,adoption_id,start_op_id,request_digest,native_scope,native_ref,
                    project_id,project_revision,project_checkout,project_common_dir,
                    claim_input_json,state,created_at,updated_at
                 ) SELECT ?1,?2,?3,?1,?4,request_digest,native_scope,native_ref,
                         project_id,project_revision,project_checkout,project_common_dir,
                         ?5,'admitted',?6,?6
                   FROM task_adoption_pending WHERE task_id=?1",
                params![
                    input.task_id,
                    r#gen,
                    input.attempt_id,
                    input.op_id,
                    encode_json(input)?,
                    now,
                ],
            )
            .map_err(sql_error!())?;
        if moved == 0 {
            return Ok(());
        }
        remove_pending_adoption_tx(tx, &input.task_id)
    }

    fn require_external_session_unmanaged(
        connection: &Connection,
        native_scope: &str,
        native_ref: &str,
    ) -> Result<()> {
        crate::cleanup::require_native_cleanup_unreserved(connection, native_scope, native_ref)?;
        let managed: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM agents WHERE native_scope=?1 AND native_ref=?2)
                OR EXISTS(SELECT 1 FROM task_attempt_custody WHERE native_scope=?1 AND native_ref=?2)
                OR EXISTS(SELECT 1 FROM task_adoption_receipts WHERE native_scope=?1 AND native_ref=?2)
                OR EXISTS(SELECT 1 FROM task_adoption_pending p JOIN tasks t ON t.id=p.task_id
                          WHERE p.native_scope=?1 AND p.native_ref=?2
                            AND t.status NOT IN ('done','cancelled'))",
            params![native_scope, native_ref],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
        if managed {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "The selected native session is already bound to a Swarm Agent or Task Attempt",
            ));
        }
        Ok(())
    }

    fn same_adoption_project(
        current: &ProjectRegistrationView,
        accepted: &ProjectRegistrationView,
    ) -> bool {
        current.id == accepted.id
            && current.revision == accepted.revision
            && current.checkout == accepted.checkout
            && current.repo_common_dir == accepted.repo_common_dir
    }

    pub(super) fn require_task_adoption_project_on(
        connection: &Connection,
        scope: &CommandScope,
    ) -> Result<()> {
        let accepted: Option<(String, i64, String, String)> = connection
            .query_row(
                "SELECT project_id,project_revision,project_checkout,project_common_dir
             FROM task_adoption_receipts WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                params![scope.task, scope.r#gen, scope.attempt_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((id, revision, checkout, common_dir)) = accepted else {
            return Ok(());
        };
        let current =
            super::projects::project_registration_tx(connection, &id)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "Adopted Task Project registration was removed",
                )
                .with_where(TASK_ADOPTION_PROJECT_DRIFT)
            })?;
        if current.revision != revision
            || current.checkout != checkout
            || current.repo_common_dir != common_dir
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Adopted Task Project registration changed before Workspace or runtime start",
            )
            .with_where(TASK_ADOPTION_PROJECT_DRIFT));
        }
        Ok(())
    }
}
pub(super) fn refuse_adoption_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    now: i64,
) -> Result<()> {
    tx.execute(
        "UPDATE task_adoption_receipts SET state='refused',updated_at=?2
                     WHERE task_id=?1 AND gen=?3 AND attempt_id=?4
                       AND start_op_id=?5 AND state='admitted'",
        params![scope.task, now, scope.r#gen, scope.attempt_id, scope.op_id],
    )
    .map_err(sql_error!())?;
    Ok(())
}

pub(super) fn remove_pending_adoption_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    tx.execute("DELETE FROM task_adoption_pending WHERE task_id=?1", [task])
        .map_err(sql_error!())?;
    Ok(())
}
