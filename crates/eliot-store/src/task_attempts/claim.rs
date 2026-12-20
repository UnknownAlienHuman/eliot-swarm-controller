use super::*;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskClaimInput {
    pub task_id: String,
    pub expected_rev: i64,
    /// Fresh scheduler operation ULID; never reuse a retained refusal ID.
    pub op_id: String,
    pub attempt_id: String,
    pub route_binding: Option<AcceptedRouteBinding>,
    pub qualification_binding: Option<RouteQualificationBinding>,
    pub external_blockers: Vec<ClaimBlocker>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskClaimOutcome {
    pub task: TaskMutationResponse,
    pub attempt: Option<TaskAttempt>,
    pub claim_blocker: Option<ClaimBlocker>,
    #[serde(default)]
    pub claim_blockers: Vec<ClaimBlocker>,
    /// Current persisted blocker transition; stays stable for repeated equal blockers.
    pub blocker_transition: Option<TaskClaimBlockerTransition>,
    /// Present only when this claim changed the blocker and created a new notice.
    pub new_blocker_notice: Option<TaskClaimBlockerTransition>,
    pub facts: Vec<TaskExecutionFact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) gate_authority: Option<admission_gate::ClaimAuthority>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskClaimCandidate {
    pub task_id: String,
    pub project_id: String,
    pub rev: i64,
}

impl Store {
    pub(crate) fn replay_task_claim_on(
        conn: &Connection,
        input: &TaskClaimInput,
        digest: &[u8],
    ) -> Result<Option<TaskClaimOutcome>> {
        super::tasks::replay_with(
            conn,
            &input.op_id,
            "task-scheduler",
            "task.claim",
            digest,
            decode_legacy_task_claim_value,
        )
    }

    pub(crate) fn claim_task_tx(
        tx: &Transaction<'_>,
        input: &TaskClaimInput,
        now: i64,
        digest: &[u8],
    ) -> Result<Change<TaskClaimOutcome>> {
        if let Some(value) = Self::replay_task_claim_on(tx, input, digest)? {
            return Ok(Change::without_events(value));
        }
        validate_id_age(&input.op_id, now)?;
        let current = load_task_execution_state_on(tx, &input.task_id)?;
        if current.rev != input.expected_rev
            || !(current.status == TaskStatus::Ready
                || current.status == TaskStatus::Held
                    && current.held_reason.as_deref() == Some(admission_gate::CLAIM_WAIT))
        {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task changed before claim admission",
            ));
        }
        let mut state = current.clone();
        state.status = TaskStatus::Ready;
        state.held_reason = None;
        let summary = super::tasks::task_summary(tx, &input.task_id)?;
        let mut gate_events = Vec::new();
        let replacement = admission_gate::refresh_replacement_for_claim_tx(
            tx,
            &summary,
            input,
            now,
            &mut gate_events,
        )?;
        if !gate_events.is_empty() && replacement.is_none() {
            return finish_waiting_claim(tx, input, gate_events);
        }
        let released_prior = replacement
            .as_ref()
            .map(|replacement| replacement.prior_attempt_id());
        let definition_json: String = tx
            .query_row(
                "SELECT definition FROM export_pending WHERE task_id=?1 AND rev=?2",
                params![input.task_id, input.expected_rev],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task definition revision is missing",
                )
            })?;
        let definition: TaskDefinition = serde_json::from_str(&definition_json).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "stored Task definition is invalid",
            )
        })?;
        let mismatched_adoption_route = if let Some(binding) = input.route_binding.as_ref() {
            Self::pending_adoption_claim_on(tx, &input.task_id)?
                .filter(|retained| Self::adoption_route_mismatch(retained, binding))
                .map(|_| &binding.route_id)
        } else {
            None
        };
        let mut blockers = Vec::new();
        let launch = super::tasks::task_launch_binding_on(tx, &input.task_id)?;
        if let Some(launch) = &launch {
            let project = super::projects::project_registration_tx(tx, &definition.project_id)?;
            if project
                .as_ref()
                .is_none_or(|project| !launch.matches_project(project))
            {
                push_blocker(
                    &mut blockers,
                    ClaimBlockerReason::Definition,
                    vec![definition.project_id.clone()],
                    "The Project checkout differs from the Task launch binding.",
                    None,
                );
            }
        }
        if let Some(route) = mismatched_adoption_route {
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::RouteQualification,
                vec![route.clone()],
                "The adopted session belongs to a different harness or account than the selected route.",
                None,
            );
        }
        blockers.extend(
            input
                .external_blockers
                .iter()
                .filter(|blocker| {
                    blocker.reason != ClaimBlockerReason::RouteQualification
                        || input
                            .route_binding
                            .as_ref()
                            .is_none_or(|route| blocker.blocking_ids.contains(&route.route_id))
                })
                .cloned(),
        );
        let adoption_not_owned: bool = tx
            .query_row(
                "SELECT EXISTS(
         SELECT 1 FROM task_adoption_receipts ar
         WHERE ar.task_id=?1 AND (
             ar.state='refused'
             OR NOT EXISTS (
                 SELECT 1 FROM task_attempt_custody c
                 WHERE c.task_id=ar.task_id AND c.gen=ar.gen AND c.attempt_id=ar.attempt_id
                   AND c.native_scope=ar.native_scope AND c.native_ref=ar.native_ref
             )
         )
     )",
                [&input.task_id],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if adoption_not_owned {
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::Definition,
                vec![input.task_id.clone()],
                "The adopted native session has no settled Swarm-owned binding; the Owner must reconcile the original start/readback or cancel this Task",
                None,
            );
        }
        if definition.mode != TaskMode::Direct {
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::Definition,
                vec![input.task_id.clone()],
                "Automatic executor claim requires a direct Task",
                None,
            );
        }
        // Replay already returned above. For a new executor, recheck the
        // current Project in the same transaction that commits the first claim.
        let first_change = state.r#gen == 0 && definition.kind == core::api::TaskKind::Change;
        let project = if first_change {
            super::tasks::require_task_definition_project_on(tx, &definition)
        } else {
            super::tasks::require_registered_task_project(tx, &definition.project_id)
        };
        if let Err(error) = project {
            let (id, detail) = if error.failure_where.as_deref() == Some("missing_publish_target") {
                (&definition.project_id, error.message.as_str())
            } else if first_change
                && !matches!(error.code, ErrorCode::Invalid | ErrorCode::NotFound)
            {
                return Err(error);
            } else {
                (
                    &input.task_id,
                    "Task Project is unbound or no longer registered",
                )
            };
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::Definition,
                vec![id.clone()],
                detail,
                None,
            );
        }
        if state.current_attempt.as_ref().is_some_and(|attempt| {
            !matches!(attempt.status, AttemptStatus::Stopped)
                && !(attempt.status == AttemptStatus::Lost
                    && attempt.native_work == NativeWorkEvidence::ConfirmedAbsent)
                && !(matches!(attempt.status, AttemptStatus::Lost | AttemptStatus::Parked)
                    && released_prior == Some(attempt.id.as_str()))
        }) {
            let attempt_id = state
                .current_attempt
                .as_ref()
                .map(|attempt| attempt.id.clone())
                .unwrap_or_default();
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::PriorCustody,
                vec![attempt_id],
                "Prior Task Attempt custody is still active or unknown",
                None,
            );
        }
        for dependency in &definition.depends {
            let status: Option<String> = tx
                .query_row(
                    "SELECT status FROM tasks WHERE id=?1",
                    [dependency],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if status.as_deref() != Some("done") {
                push_blocker(
                    &mut blockers,
                    ClaimBlockerReason::Dependencies,
                    vec![dependency.clone()],
                    "Task dependency must finish before this Task can start",
                    None,
                );
            }
        }
        let route_ok = match (&input.route_binding, &input.qualification_binding) {
            (Some(route), Some(qualification)) => {
                launch
                    .as_ref()
                    .filter(|_| state.r#gen == 0)
                    .map_or(Ok(true), |launch| launch.matches_route(route))?
                    && admission_gate::qualified_binding_matches(tx, route, qualification)?
            }
            _ => false,
        };
        if !route_ok && input.route_binding.is_none() && input.qualification_binding.is_none() {
            if input.external_blockers.is_empty() {
                push_blocker(
                    &mut blockers,
                    ClaimBlockerReason::Definition,
                    vec![definition.project_id.clone()],
                    "No selected executor route is available for this Task Project",
                    None,
                );
            }
        } else if !route_ok {
            let refusal = if let Some(binding) = input.qualification_binding.as_ref() {
                definitions::latest_qualification(tx, &binding.target.route_id)?
                    .filter(|qualification| qualification.binding == *binding)
                    .and_then(|qualification| qualification.refusal)
            } else {
                None
            };
            let detail = refusal
                .and_then(|refusal| serde_json::to_value(refusal).ok())
                .and_then(|value| {
                    value
                        .get("reason")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .map(|reason| format!("Route qualification refused: {reason}"))
                .unwrap_or_else(|| "Selected executor route is stale or unqualified".into());
            let ids = input
                .qualification_binding
                .as_ref()
                .map(|binding| vec![binding.target.route_id.clone()])
                .unwrap_or_default();
            blockers.retain(|blocker| {
                blocker.reason != ClaimBlockerReason::RouteQualification
                    || blocker.blocking_ids != ids
            });
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::RouteQualification,
                ids,
                &detail,
                None,
            );
        }
        if route_ok && let Some(route) = input.route_binding.as_ref() {
            if let Some(blocker) = task_account_blocker_on(tx, route, None)? {
                blockers.push(blocker);
            } else if !admission_gate::executor_choice_current_on(
                tx,
                &input.task_id,
                &definition.project_id,
                input,
                route,
            )? {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "Executor choice changed before claim",
                ));
            }
        }
        blockers.sort_by(|left, right| {
            (left.reason as u8, &left.blocking_ids).cmp(&(right.reason as u8, &right.blocking_ids))
        });
        blockers.dedup_by(|left, right| {
            left.reason == right.reason && left.blocking_ids == right.blocking_ids
        });
        let (workflow_rev, workflow) = match definitions::workflow_head(tx) {
            Ok((rev, workflow)) => (Some(rev), workflow),
            Err(error) if definitions::is_definition_decode_failure(&error) => (None, None),
            Err(error) => return Err(error),
        };
        if workflow.is_none() {
            push_blocker(
                &mut blockers,
                ClaimBlockerReason::Definition,
                vec![input.task_id.clone()],
                "Accepted workflow policy is unavailable",
                None,
            );
        }
        let owner_gate = workflow
            .as_ref()
            .is_some_and(|workflow| workflow.gate.claim == "owner");
        let gate = admission_gate::refresh_claim_gate_tx(
            tx,
            &summary,
            workflow_rev.unwrap_or_default(),
            owner_gate,
            input,
            now,
            &mut gate_events,
        )?;
        if owner_gate
            && blockers.is_empty()
            && !gate
                .as_ref()
                .map(|gate| admission_gate::approved_claim_matches(gate, input))
                .transpose()?
                .unwrap_or(false)
        {
            if gate.is_none() {
                gate_events.push(admission_gate::open_claim_gate_tx(
                    tx,
                    &summary,
                    input,
                    workflow_rev.unwrap_or_default(),
                    now,
                )?);
            }
            return finish_waiting_claim(tx, input, gate_events);
        }
        let claim_deadline_ms = i64::MAX;
        let facts = ClaimFacts {
            task_id: input.task_id.clone(),
            expected_rev: input.expected_rev,
            next_gen: state.r#gen.saturating_add(1),
            attempt_id: input.attempt_id.clone(),
            op_id: input.op_id.clone(),
            now_ms: now,
            claim_deadline_ms,
            route_binding: input.route_binding.clone(),
            released_prior_attempt_id: released_prior.map(str::to_owned),
            blockers: blockers.clone(),
        };
        let mut transition = reduce_task_execution(&state, &TaskExecutionEvent::Claim(facts))?;
        if gate.is_some() {
            if transition.state.status == TaskStatus::Claimed {
                admission_gate::write_claim_gate_tx(tx, &input.task_id, None)?;
            } else {
                transition.state = current.clone();
            }
        }
        if replacement.is_some() && transition.state.status == TaskStatus::Claimed {
            admission_gate::consume_replacement_gate_tx(tx, &input.task_id)?;
        }
        let primary = transition.facts.iter().find_map(|fact| match fact {
            TaskExecutionFact::ClaimRefused { blockers } => blockers.first().cloned(),
            _ => None,
        });
        let prior = latest_claim_blocker(tx, &transition.state)?;
        let changed_blocker = primary
            .as_ref()
            .is_some_and(|blocker| !same_blocker(prior.as_ref(), blocker));
        let blocker_transition = if let Some(blocker) = primary.as_ref() {
            Some(TaskClaimBlockerTransition {
                task_id: input.task_id.clone(),
                project_id: summary.project_id.clone(),
                transition_key: if changed_blocker {
                    input.op_id.clone()
                } else {
                    prior
                        .as_ref()
                        .map(|v| v.transition_key.clone())
                        .unwrap_or_else(|| input.op_id.clone())
                },
                reason: blocker.reason,
                blocking_ids: blocker.blocking_ids.clone(),
                detail: blocker.detail.clone(),
                retry_at_ms: blocker.retry_at_ms,
                changed_at_ms: if changed_blocker {
                    now
                } else {
                    prior.as_ref().map(|v| v.changed_at_ms).unwrap_or(now)
                },
                next_step: if mismatched_adoption_route.is_some() {
                    "Swarm needs a route that can resume the adopted session before claiming."
                        .into()
                } else {
                    blocker_next_step(blocker)
                },
                owner_action: if mismatched_adoption_route.is_some() {
                    Some("Restore a route for the original harness and account, or cancel the Task and adopt again.".into())
                } else {
                    blocker_owner_action(blocker.reason)
                },
            })
        } else {
            None
        };
        let gate_authority = (transition.state.status == TaskStatus::Claimed)
            .then(|| {
                admission_gate::claim_authority(
                    tx,
                    &summary,
                    workflow_rev.unwrap_or_default(),
                    input,
                    gate.as_ref(),
                    replacement,
                )
            })
            .transpose()?;
        let value = TaskClaimOutcome {
            task: TaskMutationResponse {
                id: input.op_id.clone(),
                task_id: input.task_id.clone(),
                rev: transition.state.rev,
                status: transition.state.status,
                held_reason: transition.state.held_reason.clone(),
                plan_ready: summary.plan_ready,
                edit_disposition: None,
            },
            attempt: transition.state.current_attempt.clone(),
            claim_blocker: primary,
            claim_blockers: blockers,
            new_blocker_notice: blocker_transition
                .as_ref()
                .filter(|wait| {
                    changed_blocker && wait.owner_action.is_some() && wait.retry_at_ms.is_none()
                })
                .cloned(),
            blocker_transition,
            facts: transition.facts.clone(),
            gate_authority,
        };
        let mut events = if transition.state != current {
            if let Some(workflow_rev) = workflow_rev {
                super::tasks::pin_task_workflow_tx(tx, &input.task_id, workflow_rev)?;
            }
            persist_task_execution_transition_tx(
                tx,
                &transition,
                input.qualification_binding.as_ref(),
                now,
            )?
        } else {
            Vec::new()
        };
        if transition.state.status == TaskStatus::Claimed
            && let Some(attempt) = transition.state.current_attempt.as_ref()
        {
            Self::admit_pending_task_adoption_tx(tx, input, attempt.r#gen, now)?;
        }
        super::tasks::insert_task_admission_tx(
            tx,
            &input.op_id,
            "task-scheduler",
            "task.claim",
            digest,
            &input.task_id,
            &value,
            now,
        )?;
        if let Some(blocker) = value.claim_blocker.as_ref() {
            events.clear();
            // The refusal replaces the automatic-claim wait after Gate approval.
            let key = if gate
                .as_ref()
                .is_some_and(|gate| gate.view.state == core::api::TaskGateState::Approved)
            {
                format!("task:{}", input.task_id)
            } else {
                format!("task-claim:{}", input.task_id)
            };
            if changed_blocker {
                events.push(insert_task_event(
                    tx,
                    now,
                    "task.claim_blocked",
                    &input.task_id,
                    json!(blocker),
                )?);
                crate::tasks::sync_task_notice_tx(tx, &key, None, now)?;
            }
            let transition = value.blocker_transition.as_ref().ok_or_else(|| {
                Error::new(
                    ErrorCode::Internal,
                    "Task blocker transition was not persisted",
                )
            })?;
            let wait = core::api::OwnerWait {
                reason: format!("task_claim_blocked_{}", enum_text(blocker.reason)?),
                next_step: transition.next_step.clone(),
                next_at_ms: transition.retry_at_ms,
                owner_action: transition.owner_action.clone(),
            };
            crate::tasks::sync_task_notice_tx(tx, &key, Some(&wait), now)?;
        }
        events.splice(0..0, gate_events);
        Ok(Change { value, events })
    }
}
