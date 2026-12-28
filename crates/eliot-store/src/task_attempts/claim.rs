use super::*;

// Stored adoption claims can include extra metadata from older releases.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskClaimInput {
    pub task_id: String,
    pub expected_rev: i64,
    /// Fresh scheduler operation ULID; never reuse a retained refusal ID.
    pub op_id: String,
    pub attempt_id: String,
    pub route_binding: Option<AcceptedRouteBinding>,
    /// Resolved earlier choices for transaction-local Hold and capacity rechecks.
    #[serde(skip)]
    pub prior_routes: Vec<AcceptedRouteBinding>,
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
        let selected = input.route_binding.as_ref();
        let mismatched_adoption_route = if let Some(route) = selected {
            Self::pending_adoption_claim_on(tx, &input.task_id)?
                .filter(|retained| Self::adoption_route_mismatch(retained, route))
                .map(|_| &route.route_id)
        } else {
            None
        };
        let blocker = |reason, id: &str, detail: &str| ClaimBlocker {
            reason,
            blocking_ids: vec![id.to_owned()],
            retry_at_ms: None,
            detail: Some(detail.to_owned()),
        };
        let mut blockers = Vec::new();
        let launch = super::tasks::task_launch_binding_on(tx, &input.task_id)?;
        if let Some(launch) = &launch {
            let project = super::projects::project_registration_tx(tx, &definition.project_id)?;
            if project
                .as_ref()
                .is_none_or(|project| !launch.matches_project(project))
            {
                blockers.push(blocker(
                    ClaimBlockerReason::Definition,
                    &definition.project_id,
                    "The Project checkout differs from the Task launch binding.",
                ));
            }
        }
        if let Some(route) = mismatched_adoption_route {
            blockers.push(blocker(
                ClaimBlockerReason::Definition,
                route,
                "The adopted session belongs to a different harness or account than the selected route.",
            ));
        }
        blockers.extend(
            input
                .external_blockers
                .iter()
                .filter(|blocker| {
                    blocker.reason != ClaimBlockerReason::Definition
                        || selected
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
            blockers.push(blocker(
                ClaimBlockerReason::Definition,
                &input.task_id,
                "The adopted native session has no settled Swarm-owned binding; the Owner must reconcile the original start/readback or cancel this Task",
            ));
        }
        if definition.mode != TaskMode::Direct {
            blockers.push(blocker(
                ClaimBlockerReason::Definition,
                &input.task_id,
                "Automatic executor claim requires a direct Task",
            ));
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
            blockers.push(blocker(ClaimBlockerReason::Definition, id, detail));
        }
        if let Some(attempt) = state.claim_blocking_attempt(released_prior) {
            blockers.push(blocker(
                ClaimBlockerReason::PriorCustody,
                &attempt.id,
                "Prior Task Attempt custody is still active or unknown",
            ));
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
                blockers.push(blocker(
                    ClaimBlockerReason::Dependencies,
                    dependency,
                    "Task dependency must finish before this Task can start",
                ));
            }
        }
        if let Some(route) = selected {
            let matches_launch = launch
                .as_ref()
                .filter(|_| state.r#gen == 0)
                .map_or(Ok(true), |launch| launch.matches_route(route))?;
            if !matches_launch || !definitions::route_current(tx, route)? {
                let changed = blocker(
                    ClaimBlockerReason::Definition,
                    &route.route_id,
                    "Selected executor route changed before claim",
                );
                blockers.retain(|other| {
                    other.reason != changed.reason || other.blocking_ids != changed.blocking_ids
                });
                blockers.push(changed);
            } else if let Some(blocker) = task_account_blocker_on(tx, route, None)? {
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
        } else if input.external_blockers.is_empty() {
            blockers.push(blocker(
                ClaimBlockerReason::Definition,
                &definition.project_id,
                "No selected executor route is available for this Task Project",
            ));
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
            blockers.push(blocker(
                ClaimBlockerReason::Definition,
                &input.task_id,
                "Accepted workflow policy is unavailable",
            ));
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
        let facts = ClaimFacts {
            task_id: input.task_id.clone(),
            expected_rev: input.expected_rev,
            next_gen: state.r#gen.saturating_add(1),
            attempt_id: input.attempt_id.clone(),
            op_id: input.op_id.clone(),
            now_ms: now,
            claim_deadline_ms: i64::MAX,
            route_binding: input.route_binding.clone(),
            released_prior_attempt_id: released_prior.map(str::to_owned),
            blockers: blockers.clone(),
        };
        let mut transition = reduce_task_execution(&state, &TaskExecutionEvent::Claim(facts))?;
        if transition.state.status == TaskStatus::Claimed {
            if gate.is_some() {
                admission_gate::write_claim_gate_tx(tx, &input.task_id, None)?;
            }
            if replacement.is_some() {
                admission_gate::consume_replacement_gate_tx(tx, &input.task_id)?;
            }
        } else if gate.is_some() {
            transition.state = current.clone();
        }
        let primary = blockers.first();
        let prior = latest_claim_blocker(tx, &transition.state)?
            .filter(|previous| primary.is_some_and(|blocker| same_blocker(previous, blocker)));
        let blocker_transition = primary.map(|blocker| {
            let (next_step, owner_action) = if mismatched_adoption_route.is_some() {
                (
                    "Swarm needs a route that can resume the adopted session before claiming.".into(),
                    Some("Restore a route for the original harness and account, or cancel the Task and adopt again.".into()),
                )
            } else {
                (blocker_next_step(blocker), blocker_owner_action(blocker.reason))
            };
            TaskClaimBlockerTransition {
                task_id: input.task_id.clone(),
                project_id: summary.project_id.clone(),
                transition_key: prior.as_ref().map_or(&input.op_id, |v| &v.transition_key).clone(),
                reason: blocker.reason,
                blocking_ids: blocker.blocking_ids.clone(),
                detail: blocker.detail.clone(),
                retry_at_ms: blocker.retry_at_ms,
                changed_at_ms: prior.as_ref().map_or(now, |v| v.changed_at_ms),
                next_step,
                owner_action,
            }
        });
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
        let mut events = if transition.state != current {
            if let Some(workflow_rev) = workflow_rev {
                super::tasks::pin_task_workflow_tx(tx, &input.task_id, workflow_rev)?;
            }
            persist_task_execution_transition_tx(tx, &transition, now)?
        } else {
            Vec::new()
        };
        if transition.state.status == TaskStatus::Claimed
            && let Some(attempt) = transition.state.current_attempt.as_ref()
        {
            Self::admit_pending_task_adoption_tx(tx, input, attempt.r#gen, now)?;
            // A successful fallback has no claim blocker to carry the skipped route's reason.
            if let Some(skipped) = input
                .external_blockers
                .iter()
                .find(|blocker| blocker.reason == ClaimBlockerReason::Definition)
                && let (Some(id), Some(detail)) = (skipped.blocking_ids.first(), &skipped.detail)
            {
                events.push(insert_task_event(
                    tx,
                    now,
                    "x.user.notify",
                    &input.task_id,
                    json!({
                        "title": "Task route skipped",
                        "message": format!("{id}: {detail}. Using {}", attempt.route_binding.route_id),
                        "task_id": input.task_id, "attempt_id": attempt.id, "operation_id": input.op_id,
                    }),
                )?);
            }
        }
        let value = TaskClaimOutcome {
            task: TaskMutationResponse {
                id: input.op_id.clone(),
                task_id: input.task_id.clone(),
                rev: transition.state.rev,
                status: transition.state.status,
                held_reason: transition.state.held_reason,
                plan_ready: summary.plan_ready,
                edit_disposition: None,
            },
            attempt: transition.state.current_attempt,
            claim_blocker: primary.cloned(),
            claim_blockers: blockers,
            new_blocker_notice: blocker_transition
                .as_ref()
                .filter(|wait| {
                    prior.is_none() && wait.owner_action.is_some() && wait.retry_at_ms.is_none()
                })
                .cloned(),
            blocker_transition,
            facts: transition.facts,
            gate_authority,
        };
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
        if let Some(transition) = &value.blocker_transition {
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
            if prior.is_none() {
                events.push(insert_task_event(
                    tx,
                    now,
                    "task.claim_blocked",
                    &input.task_id,
                    json!(value.claim_blocker),
                )?);
                crate::tasks::sync_task_notice_tx(tx, &key, None, now)?;
            }
            let wait = core::api::OwnerWait {
                reason: format!("task_claim_blocked_{}", enum_text(transition.reason)?),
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
