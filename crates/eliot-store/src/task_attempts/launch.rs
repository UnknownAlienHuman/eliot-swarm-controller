use super::*;

impl Store {
    pub fn task_configure_effort(
        &self,
        scope: &CommandScope,
        request: &core::api::CommandSubmitRequest,
    ) -> Result<String> {
        self.ensure_committed_reads()?;
        let route = task_configure_route(&self.connection, scope)?;
        let (requested, _, _) = super::config_overlay::task_configure_values(request, &route)?;
        requested["effort"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Validated Task configure has no requested effort",
                )
            })
    }

    pub fn apply_task_config(
        &mut self,
        scope: &CommandScope,
        request: &core::api::CommandSubmitRequest,
        qualified_effort: &str,
        now: i64,
    ) -> Result<Change<core::api::CommandSubmitResponse>> {
        if request.task_configure_scope()?.as_ref() != Some(scope) {
            return Err(Error::new(
                ErrorCode::ScopeMismatch,
                "Task configure scope changed before admission",
            ));
        }
        let digest = canonical::digest(&request.args)?;
        self.task_write(|tx| {
            if let Some(value) = replay(
                tx,
                &request.id,
                "owner",
                super::config_overlay::TASK_CONFIGURE_METHOD,
                &digest,
            )? {
                return Ok(Change::without_events(value));
            }
            let route = task_configure_route(tx, scope)?;
            super::config_overlay::apply_task_config_tx(
                tx,
                scope,
                request,
                &route,
                qualified_effort,
                now,
            )
        })
    }
}

fn task_configure_route(conn: &Connection, scope: &CommandScope) -> Result<AcceptedRouteBinding> {
    let state = load_task_execution_state_on(conn, &scope.task)?;
    let attempt = state
        .current_attempt
        .filter(|attempt| {
            scope.validate_for(attempt).is_ok()
                && scope.rev == state.rev
                && !state.pending_cancel
                && attempt.status == AttemptStatus::Running
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ScopeMismatch,
                "Task configure requires the current running Attempt",
            )
        })?;
    Ok(attempt.route_binding)
}

impl Store {
    pub fn settle_task_launch_refused(
        &mut self,
        scope: &CommandScope,
        refusal: TaskLaunchRefusal<'_>,
        pre_native_exit: Option<(&ProcessIdentity, i64, bool)>,
        native_work: NativeWorkEvidence,
        stop_op_id: &str,
        now: i64,
    ) -> Result<Change<bool>> {
        scope.validate()?;
        require_nonempty(stop_op_id, "Task stop operation ID")?;
        self.task_write(|tx| {
            let auth_required = pre_native_exit.is_some() && refusal == TaskLaunchRefusal::Provider(core::ProviderRestrictionKind::Auth);
            let provider_failure = match refusal {
                TaskLaunchRefusal::Provider(kind) => Some(kind),
                TaskLaunchRefusal::Harness(_) => Some(core::ProviderRestrictionKind::Outage),
                _ => None,
            };
            let restored = refusal == TaskLaunchRefusal::RestoredAdoption;
            let unspawned = refusal == TaskLaunchRefusal::UnspawnedStart;
            let permanent = restored || refusal == TaskLaunchRefusal::AdoptionProject;
            use CommandState::{Accepted, Applied, Cancelled, Dispatched, Unknown};
            if unspawned && native_work != NativeWorkEvidence::ConfirmedAbsent {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "An unspawned Task start must prove its native work absent",
                ));
            }
            let allowed_states: &[CommandState] = if restored {
                &[Unknown]
            } else if unspawned {
                // The sender has ended, so an uncertain send is as final as a
                // dispatched one. The caller proved no Runtime Job or journal.
                &[Dispatched, Unknown]
            } else if native_work == NativeWorkEvidence::ConfirmedAbsent {
                &[Accepted, Dispatched, Cancelled]
            } else if matches!(refusal, TaskLaunchRefusal::Provider(_)) {
                &[Dispatched, Unknown, Applied]
            } else {
                &[Dispatched, Unknown]
            };
            NativeOperation::task(tx, scope, TaskIntentKind::Start)?.require(allowed_states)?;
            let intent = load_task_runtime_intent_on(tx, scope)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, "Task start intent was not found")
            })?;
            let current_start_absent = native_work == NativeWorkEvidence::ConfirmedAbsent;
            if restored && (!current_start_absent || !intent.is_unbound_restored_adoption_start()) {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Restored Task start no longer matches the unbound adoption",
                ));
            }
            if intent.dispatch_state == TaskDispatchState::Superseded {
                return Ok(Change::without_events(false));
            }
            if let Some((identity, observed_at_ms, drained)) = pre_native_exit {
                validate_process_identity(identity)?;
                if intent.process_identity.as_ref() != Some(identity)
                    || intent.dispatch_state != TaskDispatchState::Sending
                    || !current_start_absent
                {
                    return Err(Error::new(
                        ErrorCode::ProcessCustodyUnproven,
                        "Native start refusal does not match the active Task start",
                    ));
                }
                let encoded_identity = encode_runtime_json(
                    intent
                        .process_identity
                        .as_ref()
                        .expect("matched retained Task process identity"),
                )?;
                let absent_proof = encode_runtime_json(&TaskStopProof::ConfirmedAbsent {
                    observed_at_ms,
                })?;
                if drained {
                    intents::record_drained_task_instance_tx(tx, scope, scope)?;
                }
                transitions::clear_refused_process_tx(tx, scope, &absent_proof, &encoded_identity, now)?;
            }
            if pre_native_exit.is_none()
                && current_start_absent
                && intent.process_identity.is_none()
            {
                // A refused start that never recorded a process holds no
                // native evidence to drain. Retire its bound instance with
                // the Task instead of orphaning the directory. Without a
                // binding or custody this is a no-op.
                intents::record_drained_task_instance_tx(tx, scope, scope)?;
            }
            if current_start_absent
                && intent.process_identity.is_none()
                && intent.initial_turn_state.is_none()
                && !matches!(refusal, TaskLaunchRefusal::LocalRoute(_))
                && let Some(hold) = provider_holds::task_probe_scope_on(tx, &scope.op_id)?
            {
                let state = load_task_execution_state_on(tx, &scope.task)?;
                if state.status == TaskStatus::Running {
                    let parked = reduce_task_execution(
                        &state,
                        &TaskExecutionEvent::ProviderTrialRefused { scope: scope.clone() },
                    )?;
                    super::super::tasks::set_provider_wait_tx(tx, &scope.task, Some(&hold))?;
                    let mut events = persist_task_execution_transition_tx(tx, &parked, now)?;
                    transitions::record_stop_proof_tx(tx, scope,
                        &encode_runtime_json(&TaskStopProof::ConfirmedAbsent { observed_at_ms: now })?, now)?;
                    NativeOperation::task(tx, scope, TaskIntentKind::Start)?
                        .transition(tx, CommandState::Rejected, now)?;
                    events.push(provider_holds::settle_absent_task_probe_tx(tx, &hold, scope, now)?);
                    return Ok(Change { value: true, events });
                }
            }
            let mut native_work = native_work;
            if current_start_absent && intent.native_ref.is_some() {
                native_work = match intent.attempt.native_work {
                    NativeWorkEvidence::Observed => NativeWorkEvidence::Observed,
                    _ => NativeWorkEvidence::Unknown,
                };
            }
            if current_start_absent {
                let unresolved: bool = tx.query_row(
                    "SELECT c.process_identity_json IS NOT NULL
                       OR (c.workspace_process_json IS NOT NULL AND c.workspace_state NOT IN ('ready','removed'))
                       OR (
                           NOT ?4
                           AND (c.native_scope IS NOT NULL OR c.native_ref IS NOT NULL OR c.turn_start_op_id IS NOT NULL)
                           AND NOT (c.native_scope IS NOT NULL AND c.native_ref IS NOT NULL AND EXISTS (
                             SELECT 1 FROM task_runtime_intents r WHERE r.attempt_id=c.attempt_id
                             AND r.kind='readback' AND r.state='confirmed_absent'))
                           AND NOT (?5=1 AND ?6=1 AND ?7 IS NOT NULL AND ?8 IS NOT NULL
                             AND c.native_ref=?7 AND c.native_scope=?8)
                       )
                     FROM task_custody_with_workspace c WHERE c.task_id=?1 AND c.gen=?2 AND c.attempt_id=?3",
                    params![scope.task,scope.r#gen,scope.attempt_id,intent.retained_resume,
                        auth_required, intent.attempt.native_work == NativeWorkEvidence::Observed,
                        intent.native_ref, intent.native_scope],
                    |row| row.get(0),
                ).optional().map_err(sql_error!())?.ok_or_else(|| Error::new(
                    ErrorCode::SourceIntegrity, "Task Attempt custody is missing"))?;
                if unresolved {
                    return Err(Error::new(ErrorCode::ProcessCustodyUnproven,
                        "Task launch refusal cannot claim absence after custody was recorded"));
                }
            }
            let state = load_task_execution_state_on(tx, &scope.task)?;
            let edited_start = scope.rev < intent.attempt.authorized_rev;
            let initial_local_route = match refusal {
                TaskLaunchRefusal::LocalRoute(wait)
                    if state.status == TaskStatus::Claimed
                        && intent.attempt.role == AttemptRole::Executor
                        && intent.attempt.status == AttemptStatus::Starting
                        && intent.dispatch_state == TaskDispatchState::Planned
                        && native_work == NativeWorkEvidence::ConfirmedAbsent
                        && intent.initial_turn_state.is_none()
                        && !edited_start => Some(wait),
                _ => None,
            };
            let adoption_wait = initial_local_route.filter(|_| intent.external_adoption.is_some());
            let mut events = if current_start_absent && edited_start {
                if matches!(state.status, TaskStatus::Claimed | TaskStatus::Running)
                    && intent.attempt.status == AttemptStatus::Starting
                    && state.current_attempt.as_ref().is_some_and(|attempt| attempt.id == scope.attempt_id)
                {
                    let replacement = CommandScope {
                        op_id: Ulid::generate().to_string(),
                        rev: intent.attempt.authorized_rev,
                        ..scope.clone()
                    };
                    insert_task_intent_tx(tx, &replacement, TaskIntentKind::Start, None, now)?;
                }
                Vec::new()
            } else if current_start_absent
                && matches!(intent.attempt.status, AttemptStatus::Stopping | AttemptStatus::Lost)
            {
                // A committed Cancel already owns the stop path. Settle
                // only this unspawned start so that stop can prove its absence.
                Vec::new()
            } else if let TaskLaunchRefusal::LocalRoute(wait) = refusal
                && current_start_absent
                && intent.dispatch_state == TaskDispatchState::Planned
                && intent.retained_resume
                && intent.attempt.role == AttemptRole::Executor
                && intent.attempt.native_work == NativeWorkEvidence::Observed
                && intent.initial_turn_state.is_none()
                && state.status == TaskStatus::Running
            {
                let transition = reduce_task_execution(&state, &TaskExecutionEvent::RetainedRouteBlocked {
                    scope: scope.clone(),
                    wait,
                })?;
                if let Some(hold) = provider_holds::task_probe_scope_on(tx, &scope.op_id)? {
                    provider_holds::release_unsent_task_probe_tx(tx, &hold, &scope.op_id, now)?;
                }
                super::super::tasks::set_provider_wait_tx(tx, &scope.task, None)?;
                transitions::record_stop_proof_tx(tx, scope,
                    &encode_runtime_json(&TaskStopProof::ConfirmedAbsent { observed_at_ms: now })?, now)?;
                persist_task_execution_transition_tx(tx, &transition, now)?
            } else {
                let mut gate_events = Vec::new();
                let gate_superseded = if !permanent
                    && state.status == TaskStatus::Claimed && intent.attempt.role == AttemptRole::Executor
                    && intent.dispatch_state == TaskDispatchState::Planned && current_start_absent
                    && adoption_wait.is_none() {
                    super::admission_gate::supersede_unsent_start_tx(tx, &intent, now, &mut gate_events)?
                } else { None };
                let initial_route_wait = initial_local_route.is_some() && gate_superseded.is_none();
                let event = if initial_route_wait {
                    TaskExecutionEvent::InitialRouteRefused { scope: scope.clone(), adoption_wait }
                } else {
                    TaskExecutionEvent::LaunchRefused {
                        scope: scope.clone(),
                        route_failure: provider_failure.is_some(),
                        auth_required,
                        native_work,
                        stop_op_id: stop_op_id.to_owned(),
                        gate_superseded,
                    }
                };
                let transition = reduce_task_execution(&state, &event)?;
                let mut events = Vec::new();
                if gate_superseded.is_none()
                    && let Some(kind) = provider_failure
                {
                    let hold = provider_holds::record_task_launch_hold_tx(
                        tx,
                        &scope.task,
                        &intent.attempt.route_binding,
                        kind,
                        matches!(refusal, TaskLaunchRefusal::Harness(_)),
                        now,
                    )?;
                    if kind == core::ProviderRestrictionKind::Auth {
                        crate::auth_login::bind_task_auth_holds_tx(
                            tx, &intent.attempt.route_binding.harness, Some(&hold.value),
                        )?;
                    }
                    if transition.state.held_reason.as_deref() == Some("provider") {
                        super::super::tasks::set_provider_wait_tx(tx, &scope.task, Some(&hold.value))?;
                    }
                    events.extend(hold.events);
                }
                let failure = match refusal {
                    TaskLaunchRefusal::Permanent(reason)
                        if current_start_absent && native_work == NativeWorkEvidence::ConfirmedAbsent => Some(reason),
                    _ => None,
                };
                let kind = match transition.state.held_reason.as_deref() {
                    Some("infra") => Some(tasks::InfraRetryKind::Launch),
                    Some("analysis") if intent.attempt.role == AttemptRole::Analyst => Some(tasks::InfraRetryKind::Analysis),
                    Some("children") if intent.attempt.role == AttemptRole::Manager => Some(tasks::InfraRetryKind::Children),
                    _ => None,
                };
                if let (Some(kind), Some(reason)) = (kind, failure) {
                    tasks::write_task_infra_retry_tx(tx, &scope.task, Some(&tasks::InfraRetry {
                        rev: scope.rev, kind, failures: 0, next_at: None,
                        failed_profile: Some((intent.attempt.route_binding.route_id.clone(), reason.to_owned())),
                    }))?;
                } else if kind == Some(tasks::InfraRetryKind::Launch) {
                    if permanent {
                        tasks::write_task_infra_retry_tx(tx, &scope.task, None)?;
                    } else {
                        super::infra::retain_infra_failure_tx(tx, &scope.task, scope.rev, tasks::InfraRetryKind::Launch, now)?;
                    }
                }
                events.extend(persist_task_execution_transition_tx(tx, &transition, now)?);
                events.extend(gate_events);
                if let TaskLaunchRefusal::Harness(reason) = refusal && gate_superseded.is_none() {
                    events.push(insert_task_event(tx, now, "x.user.notify", &scope.task, json!({
                        "title": "Task launch failed", "message": format!("{}: {reason}", intent.attempt.route_binding.route_id),
                        "task_id": scope.task, "attempt_id": scope.attempt_id, "operation_id": scope.op_id,
                    }))?);
                }
                let message = match refusal {
                    TaskLaunchRefusal::RestoredAdoption => Some("The restored adoption had no dispatched Runtime. Review the original adoption receipt and its native session."),
                    TaskLaunchRefusal::AdoptionProject => Some("The Project registration changed after Task adoption. Review the accepted Project before restarting this Task."),
                    _ => None,
                };
                if let Some(message) = message {
                    events.push(insert_task_event(tx, now, "x.user.notify", &scope.task, json!({
                        "title": "Task launch failed", "message": message, "task_id": scope.task,
                        "attempt_id": scope.attempt_id, "operation_id": scope.op_id,
                    }))?);
                }
                events
            };
            // A first-input refusal cannot undo a confirmed native start.
            if NativeOperation::task(tx, scope, TaskIntentKind::Start)?
                .transition(tx, CommandState::Rejected, now)? && current_start_absent {
                intents::clear_refused_budget_tx(tx, scope)?;
                // Stop owns its proof and timestamp. Resolve only the sender's
                // Unknown evidence when Stop bypassed the LaunchRefused reducer.
                if matches!(intent.attempt.status, AttemptStatus::Stopping | AttemptStatus::Lost)
                    && intent.attempt.native_work == NativeWorkEvidence::Unknown
                    && native_work == NativeWorkEvidence::ConfirmedAbsent
                    && stop::start_absent_on(tx, scope, Some(&scope.op_id))?
                {
                    events.extend(transitions::record_start_native_work_tx(tx, scope, native_work, now)?);
                }
            }
            if current_start_absent && intent.external_adoption.is_some() && adoption_wait.is_none() {
                adoption::refuse_adoption_tx(tx, scope, now)?;
            }
            Ok(Change {
                value: current_start_absent,
                events,
            })
        })
    }
}
