//! Owner authority for executor admission, before a new Attempt exists.

use super::*;
use crate::tasks::{
    TASK_GATE_DECIDE, TASK_REPLACEMENT_DISK_WAIT, TaskAdmissionOutcome, admission_response,
    dependency_task_gate_on, open_task_gate_on, require_open_task_gate,
    set_executor_replacement_authority_tx, set_task_gate_wait_tx, stale_task_gate, task_gate_event,
    task_gate_policy_revision,
};
use eliot_core::api::{
    RouteDefinition, TaskGateDecisionRequest, TaskGateGetRequest, TaskGateGetResponse,
    TaskGateState, TaskGateSubject, TaskGateView,
};

mod replacement;

use replacement::{
    approved_replacement_on, decide_replacement_gate_tx, replacement_context_on,
    replacement_current_on, replacement_has_decision_wait, replacement_route_can_approve_on,
};
pub(super) use replacement::{
    consume_replacement_gate_tx, refresh_replacement_for_claim_tx, supersede_provider_gate_tx,
};

impl Store {
    pub fn task_gate(&self, request: &TaskGateGetRequest) -> Result<TaskGateGetResponse> {
        self.ensure_committed_reads()?;
        let task = &request.task_id;
        let summary = task_summary(&self.connection, task)?;
        let gate = if matches!(summary.status, TaskStatus::Done | TaskStatus::Cancelled) {
            Self::cleanup_task_gate_on(&self.connection, task, request.workspace_id.as_deref())?
        } else if request.workspace_id.is_none() {
            current_task_gate_on(&self.connection, task)?
        } else {
            None
        };
        Ok(TaskGateGetResponse { gate })
    }

    pub fn decide_task_gate(
        &mut self,
        principal: &str,
        request: &TaskGateDecisionRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<TaskMutationResponse>> {
        request.validate()?;
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Gate decisions require Owner authority",
            ));
        }
        // A delegated manager decides review, analysis and dependency Gates.
        // Claim binds an Owner route; merge publishes main; cleanup deletes.
        let fence = self.delegated_task_fence();
        let delegated = fence.is_some();
        let admission = self.task_admission(
            principal,
            &request.id,
            TASK_GATE_DECIDE,
            request,
            secrets,
            now,
        )?;
        self.ensure_committed_reads()?;
        if let Some(value) = admission.replay_on(&self.connection)? {
            return Ok(Change::without_events(value));
        }
        self.task_write(|tx| {
            admission.commit_with(tx, |tx, _| {
                let mut events = Vec::new();
                let cleanup = !delegated && Self::decide_cleanup_task_gate_tx(tx, request, now)?;
                if !cleanup
                    && !decide_verdict_gate_tx(tx, request, now, &mut events)?
                    && !decide_dependency_gate_tx(tx, request, fence.as_ref(), now, &mut events)?
                    && (delegated
                        || !Self::decide_claim_task_gate_tx(tx, request, now, &mut events)?
                            && !Self::decide_merge_task_gate_tx(tx, request, now)?)
                {
                    return Err(if delegated {
                        Error::new(
                            ErrorCode::NotAllowed,
                            if matches!(fence, Some(super::super::tasks::DelegatedTaskFence::Project { .. })) {
                                "A Project manager decides only current review, analysis and dependency Gates"
                            } else {
                                "A remote manager decides only current review, analysis and dependency Gates"
                            },
                        )
                    } else {
                        stale_task_gate()
                    });
                }
                let response = gate_decision_response(tx, request)?;
                Ok(TaskAdmissionOutcome {
                    task_id: response.task_id.clone(),
                    receipt: admission_response(&response)?,
                    requeue: response.status == TaskStatus::Queued,
                    response,
                    event_kind: match (cleanup, request.reject.is_some()) {
                        (true, true) => "task.workspace_cleanup_rejected",
                        (true, false) => "task.workspace_cleanup_approved",
                        (false, true) => "task.gate_rejected",
                        (false, false) => "task.gate_approved",
                    },
                    events,
                })
            })
        })
        .map_err(|mut error| {
            if error.code == ErrorCode::StaleSubject {
                error.code = ErrorCode::Conflict;
                if error.failure_where.is_none() {
                    return error.with_where("task.gate.basis");
                }
            }
            error
        })
    }
}

fn current_task_gate_on(conn: &Connection, task: &str) -> Result<Option<TaskGateView>> {
    if let Some(gate) = Store::merge_task_gate_on(conn, task)? {
        return Ok(Some(gate));
    }
    if let Some(gate) = verdict_task_gate_on(conn, task)? {
        return Ok(Some(gate));
    }
    if let Some(gate) = dependency_task_gate_on(conn, task)? {
        return Ok(Some(gate));
    }
    Store::claim_task_gate_on(conn, task)
}

fn gate_decision_response(
    conn: &Connection,
    request: &TaskGateDecisionRequest,
) -> Result<TaskMutationResponse> {
    let summary = task_summary(conn, &request.task_id)?;
    Ok(TaskMutationResponse {
        id: request.id.clone(),
        task_id: request.task_id.clone(),
        rev: summary.rev,
        status: summary.status,
        held_reason: summary.held_reason,
        plan_ready: summary.plan_ready,
        edit_disposition: None,
    })
}

pub(super) const CLAIM_WAIT: &str = "gate:claim";
pub(super) const REPLACE_WAIT: &str = "gate:replace_executor";

/// An Owner move and a refused binding both retire the old admission.
/// Only the replacement Gate can release the previous writer for claim.
pub(super) fn retire_executor_admission_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let mut events = Vec::new();
    if let Some(gate) = read_executor_gate_on(tx, task)? {
        events.push(task_gate_event(
            tx,
            &gate.view,
            "task.gate_superseded",
            now,
        )?);
        write_claim_gate_tx(tx, task, None)?;
        set_task_gate_wait_tx(tx, task, "replace_executor", None, None)?;
    }
    consume_replacement_gate_tx(tx, task)?;
    tasks::set_provider_wait_tx(tx, task, None)?;
    Ok(events)
}

#[derive(Serialize, Deserialize)]
pub(super) struct ExecutorGate {
    #[serde(flatten)]
    pub(super) view: TaskGateView,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replacement: Option<ReplacementAuthority>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replacement_gate_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) retained_start_scope: Option<CommandScope>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct ReplacementAuthority {
    view: TaskGateView,
    proposal: ReplacementProposal,
    decision_id: Option<String>,
    pub(super) quarantined: bool,
}

impl ReplacementAuthority {
    pub(super) fn prior_attempt_id(&self) -> &str {
        &self.proposal.prior_attempt_id
    }

    pub(super) fn reason(&self) -> &ReplacementReason {
        &self.proposal.reason
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ReplacementProposal {
    prior_attempt_id: String,
    reason: ReplacementReason,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub(super) enum ReplacementReason {
    RouteChanged,
    OwnerMove {
        id: String,
        route_id: Option<String>,
    },
    Provider {
        hold_scope: String,
    },
    Analysis {
        verdict_id: String,
    },
    /// One hop after the exact recorded executor cyber-policy refusal.
    CyberPolicy {
        refusal_seq: i64,
    },
}

impl ReplacementReason {
    /// Replacements after a refusal require the provider recovery path.
    fn uses_fallback(&self) -> bool {
        matches!(self, Self::Provider { .. } | Self::CyberPolicy { .. })
    }
}

pub(super) fn claimed_replacement_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<ReplacementAuthority>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(r.receipt,'$.replacement') FROM task_assignment_history i
         JOIN task_admissions r ON r.id=i.op_id AND r.task_id=i.task_id AND r.method='task.claim'
         WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3 AND i.kind='start'
           AND i.rev<=?4 AND json_extract(r.receipt,'$.attempt.id')=?3
           AND json_extract(r.receipt,'$.attempt.authorized_rev')=i.rev ORDER BY i.rev,i.created_at LIMIT 1",
            params![scope.task, scope.r#gen, scope.attempt_id, scope.rev],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional())
    .flatten();
    raw.as_deref().map(tasks::decode).transpose()
}

impl Store {
    /// Resolve an explicit launch route to one currently accepted
    /// Task executor route. Callers must preserve the returned accepted
    /// binding; falling back to the default route would widen launch authority.
    pub fn select_bound_task_executor_route(
        &self,
        project: &str,
        harness: Option<&str>,
        model: Option<&str>,
        profile: Option<&str>,
    ) -> Result<Option<(i64, RouteDefinition)>> {
        self.ensure_committed_reads()?;
        let Some(project) =
            super::super::projects::project_registration_tx(&self.connection, project)?
        else {
            return Ok(None);
        };
        let accepted = definitions::routes(&self.connection)?;
        let Some(routes) = accepted.definition else {
            return Ok(None);
        };
        let mut matching = routes.route.into_iter().filter(|route| {
            eligible_executor_route(route, &project.profiles)
                && harness.is_none_or(|value| route.harness == value)
                && model.is_none_or(|value| route.model == value)
                && profile
                    .is_none_or(|value| route.process_profile_id() == value || route.id == value)
        });
        let Some(route) = matching.next() else {
            return Ok(None);
        };
        if matching.next().is_some() {
            return Ok(None);
        }
        Ok(Some((accepted.routes_rev, route)))
    }

    pub fn select_initial_task_executor_route(
        &self,
        definition: &TaskDefinition,
    ) -> Result<Option<(i64, RouteDefinition)>> {
        self.ensure_committed_reads()?;
        first_available_executor_on(
            &self.connection,
            class_routes_on(
                &self.connection,
                &definition.project_id,
                definition.class.unwrap_or_default(),
                None,
            )?,
        )
    }

    pub fn select_task_executor_routes(
        &self,
        task: &str,
        project: &str,
    ) -> Result<Vec<(i64, RouteDefinition)>> {
        self.ensure_committed_reads()?;
        selected_routes_for_task_on(&self.connection, task, project)
    }

    pub fn select_task_review_routes(&self, project: &str) -> Result<Vec<(i64, RouteDefinition)>> {
        self.ensure_committed_reads()?;
        let conn = &self.connection;
        if let Some(profiles) = crate::settings::task_profiles_on(conn, "review", None)? {
            return profile_routes_on(conn, project, &profiles);
        }
        let (rev, mut routes) = project_task_routes_on(conn, project)?;
        routes.sort_by(|a, b| b.priority.cmp(&a.priority).then_with(|| a.id.cmp(&b.id)));
        Ok(routes.into_iter().map(|route| (rev, route)).collect())
    }

    pub fn select_task_manager_routes(
        &self,
        task: &str,
        project: &str,
    ) -> Result<Vec<(i64, RouteDefinition)>> {
        self.ensure_committed_reads()?;
        Self::manager_routes_on(&self.connection, task, project)
    }

    pub(super) fn manager_routes_on(
        conn: &Connection,
        task: &str,
        project: &str,
    ) -> Result<Vec<(i64, RouteDefinition)>> {
        if let Some(profiles) = crate::settings::task_profiles_on(conn, "manager", None)? {
            return profile_routes_on(conn, project, &profiles);
        }
        let prior: Option<(String, String)> = conn
            .query_row(
                "SELECT a.attempt_id,a.route_binding_json FROM tasks t JOIN task_attempts a
               ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND a.role='manager'",
                [task],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some((attempt, raw)) = prior {
            let binding: AcceptedRouteBinding = tasks::decode(&raw)?;
            if provider_holds::task_route_hold_on(conn, &binding)?.is_none() {
                return initial_manager_routes_on(conn, project);
            }
            let mut choices = provider_fallback_routes_on(conn, project, &attempt, "manager")?;
            // Keep the actual limiter and deadline visible when there is no fallback.
            if choices.is_empty() {
                choices.extend(project_route_on(conn, project, &binding.route_id)?);
            }
            return Ok(choices);
        }
        initial_manager_routes_on(conn, project)
    }

    pub(crate) fn claim_task_gate_on(
        conn: &Connection,
        task: &str,
    ) -> Result<Option<TaskGateView>> {
        let Some(gate) = read_executor_gate_on(conn, task)? else {
            return Ok(None);
        };
        let (rev, workflow) = super::super::tasks::accepted_task_workflow(conn)?;
        let summary = super::super::tasks::task_summary(conn, task)?;
        let current = match &gate.view.subject {
            TaskGateSubject::Claim { .. } => {
                workflow.gate.claim == "owner" && gate_current_on(conn, &summary, rev, &gate)?
            }
            TaskGateSubject::ReplaceExecutor { .. } => {
                workflow.gate.replace_executor == "owner"
                    && gate
                        .replacement
                        .as_ref()
                        .filter(|replacement| replacement_has_decision_wait(&summary, replacement))
                        .map(|replacement| replacement_current_on(conn, &summary, rev, replacement))
                        .transpose()?
                        .unwrap_or(false)
            }
            _ => false,
        };
        Ok(current.then_some(gate.view))
    }

    pub(crate) fn replacement_gate_can_approve_on(
        conn: &Connection,
        view: &TaskGateView,
    ) -> Result<bool> {
        let TaskGateSubject::ReplaceExecutor { route_binding, .. } = &view.subject else {
            return Ok(true);
        };
        replacement_route_can_approve_on(conn, route_binding)
    }

    fn decide_claim_task_gate_tx(
        tx: &Transaction<'_>,
        request: &TaskGateDecisionRequest,
        now: i64,
        events: &mut Vec<Event>,
    ) -> Result<bool> {
        let Some(mut gate) = read_executor_gate_on(tx, &request.task_id)? else {
            return Ok(false);
        };
        require_open_task_gate(request, &gate.view)?;
        let (rev, workflow) = super::super::tasks::accepted_task_workflow(tx)?;
        let summary = super::super::tasks::task_summary(tx, &request.task_id)?;
        if matches!(gate.view.subject, TaskGateSubject::ReplaceExecutor { .. }) {
            events.extend(decide_replacement_gate_tx(
                tx, &summary, &mut gate, request, rev, &workflow, now,
            )?);
            return Ok(true);
        }
        if workflow.gate.claim != "owner" || !gate_current_on(tx, &summary, rev, &gate)? {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "Claim Gate admission basis changed",
            ));
        }
        // A pending adoption names its session owner. A Gate for a different
        // harness or account cannot bind, so refuse it here as at claim.
        if request.reject.is_none()
            && let TaskGateSubject::Claim { route_binding } = &gate.view.subject
            && let Some(retained) = Self::pending_adoption_claim_on(tx, &request.task_id)?
            && Self::adoption_route_mismatch(&retained, route_binding)
        {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "Pending Task adoption names a session owned by a different harness or account; \
                 cancel the Task and adopt again",
            ));
        }
        gate.view.state = if request.reject.is_some() {
            TaskGateState::Rejected
        } else {
            TaskGateState::Approved
        };
        write_claim_gate_tx(tx, &request.task_id, Some(&gate))?;
        let wait = if gate.retained_start_scope.is_some() {
            if request.reject.is_some() {
                "retained_claim_gate_rejected"
            } else {
                "retained_claim_gate_approved"
            }
        } else if request.reject.is_some() {
            "claim_gate_rejected"
        } else {
            "claim_gate_approved"
        };
        super::super::tasks::sync_task_wait_tx(tx, &request.task_id, Some(wait), now)?;
        Ok(true)
    }
}

pub(super) fn selected_routes_for_task_on(
    conn: &Connection,
    task: &str,
    project: &str,
) -> Result<Vec<(i64, RouteDefinition)>> {
    let proposal = replacement_context_on(conn, task)?;
    let mut routes = executor_routes_on(conn, task, project, proposal.as_ref())?;
    // Gates authorize a proposed choice. Never reinsert an obsolete choice
    // ahead of the current policy or a later Owner move.
    if proposal.is_none()
        && let Some((failed, _)) = super::infra::launch_failure_on(conn, task)?
    {
        routes.sort_by_key(|(_, route)| route.id == failed);
    }
    Ok(routes)
}

fn task_route_on_hold(conn: &Connection, route: &RouteDefinition) -> Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM provider_holds WHERE scope=?1)",
        [core::AcceptedRouteBinding::account_scope(&route.account)],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

fn provider_fallback_routes_on(
    conn: &Connection,
    project: &str,
    prior_attempt: &str,
    role: &str,
) -> Result<Vec<(i64, RouteDefinition)>> {
    let accepted = definitions::routes(conn)?;
    let Some(routes) = accepted.definition else {
        return Ok(Vec::new());
    };
    let Some(project) = super::super::projects::project_registration_tx(conn, project)? else {
        return Ok(Vec::new());
    };
    let mut source_ids = Vec::new();
    let prior_attempts: Vec<(String, String)> = {
        let mut statement = conn
            .prepare(
                "SELECT attempt_id,route_binding_json FROM task_attempts
             WHERE task_id=(SELECT task_id FROM task_attempts WHERE attempt_id=?1)
               AND authorized_rev=(SELECT authorized_rev FROM task_attempts WHERE attempt_id=?1)
               AND role=?2
             ORDER BY n DESC",
            )
            .map_err(sql_error!())?;
        statement
            .query_map(params![prior_attempt, role], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .map_err(sql_error!())?
            .collect::<std::result::Result<_, _>>()
            .map_err(sql_error!())?
    };
    for (attempt_id, raw) in prior_attempts {
        let route: AcceptedRouteBinding = tasks::decode(&raw)?;
        if attempt_id == prior_attempt
            || provider_holds::task_route_hold_on(conn, &route)?.is_some()
        {
            source_ids.push(route.route_id);
        }
    }
    let mut fallback: Vec<(i64, RouteDefinition)> = Vec::new();
    for source_id in source_ids {
        let Some(source) = routes.route.iter().find(|route| route.id == source_id) else {
            continue;
        };
        for route in source.fallback_routes(&routes.route) {
            if route.id == source.id
                || !eligible_executor_route(route, &project.profiles)
                || task_route_on_hold(conn, route)?
                || fallback.iter().any(|(_, current)| current.id == route.id)
            {
                continue;
            }
            fallback.push((accepted.routes_rev, route.clone()));
        }
    }
    Ok(fallback)
}

pub(super) fn eligible_executor_route(route: &RouteDefinition, profiles: &[String]) -> bool {
    route.has_task_model()
        && (profiles.is_empty()
            || profiles
                .iter()
                .any(|profile| profile == route.process_profile_id()))
}

/// Resolve the same current role list for scheduling, claim, Gate and Start.
fn class_routes_on(
    conn: &Connection,
    project: &str,
    class: core::api::TaskClass,
    after: Option<&str>,
) -> Result<Vec<(i64, RouteDefinition)>> {
    let profiles =
        crate::settings::task_profiles_on(conn, class.role(), after)?.unwrap_or_default();
    profile_routes_on(conn, project, &profiles)
}

fn project_task_routes_on(conn: &Connection, project: &str) -> Result<(i64, Vec<RouteDefinition>)> {
    let Some(project) = crate::projects::project_registration_tx(conn, project)? else {
        return Ok(Default::default());
    };
    let accepted = definitions::routes(conn)?;
    let routes = accepted
        .definition
        .into_iter()
        .flat_map(|routes| routes.route)
        .filter(|route| eligible_executor_route(route, &project.profiles))
        .collect();
    Ok((accepted.routes_rev, routes))
}

fn profile_routes_on(
    conn: &Connection,
    project: &str,
    profiles: &[String],
) -> Result<Vec<(i64, RouteDefinition)>> {
    let (rev, routes) = project_task_routes_on(conn, project)?;
    Ok(profiles
        .iter()
        .filter_map(|profile| {
            routes
                .iter()
                .find(|route| route.process_profile_id() == profile)
                .map(|route| (rev, route.clone()))
        })
        .collect())
}

fn executor_routes_on(
    conn: &Connection,
    task: &str,
    project: &str,
    proposal: Option<&ReplacementProposal>,
) -> Result<Vec<(i64, RouteDefinition)>> {
    // An explicit launch selects the first executor only. Subsequent claims
    // have their own authority. In-place resume uses the Attempt's binding.
    if proposal.is_none()
        && task_summary(conn, task)?.r#gen == 0
        && let Some(binding) = tasks::task_launch_binding_on(conn, task)?.and_then(|l| l.route)
    {
        return Ok(project_route_on(conn, project, &binding.route_id)?
            .into_iter()
            .collect());
    }
    let after: Option<String> = match proposal {
        Some(ReplacementProposal {
            reason:
                ReplacementReason::OwnerMove {
                    route_id: Some(id), ..
                },
            ..
        }) => return Ok(project_route_on(conn, project, id)?.into_iter().collect()),
        Some(ReplacementProposal {
            prior_attempt_id,
            reason: ReplacementReason::Provider { .. } | ReplacementReason::OwnerMove { .. },
        }) => Some(db!(conn.query_row(
            "SELECT json_extract(route_binding_json,'$.process_profile_id') FROM task_attempts
                 WHERE task_id=?1 AND attempt_id=?2 AND role='executor'",
            params![task, prior_attempt_id],
            |row| row.get(0)
        ))),
        Some(ReplacementProposal {
            prior_attempt_id,
            reason: ReplacementReason::CyberPolicy { .. },
        }) => {
            // A policy refusal still requires its specifically authorized fallback.
            return provider_fallback_routes_on(conn, project, prior_attempt_id, "executor");
        }
        Some(ReplacementProposal {
            prior_attempt_id,
            reason: ReplacementReason::Analysis { verdict_id },
        }) => {
            // Replace may use an earlier class member. Restart-clean changes
            // the Workspace, not the set of permitted routes.
            let failed: Option<String> = db!(conn.query_row(
                "SELECT json_extract(a.route_binding_json,'$.route_id')
                 FROM task_analysis_subjects s JOIN task_attempts a ON a.attempt_id=s.executor_attempt_id
                 WHERE s.task_id=?1 AND s.executor_attempt_id=?2
                   AND json_extract(s.verdict,'$.request.id')=?3
                   AND json_extract(s.verdict,'$.request.verdict')='replace'",
                params![task, prior_attempt_id, verdict_id],
                |row| row.get(0),
            ).optional());
            let mut routes =
                class_routes_on(conn, project, tasks::task_class_on(conn, task)?, None)?;
            routes.retain(|(_, route)| Some(&route.id) != failed.as_ref());
            return Ok(routes);
        }
        _ => None,
    };
    class_routes_on(
        conn,
        project,
        tasks::task_class_on(conn, task)?,
        after.as_deref(),
    )
}

/// Pick the first route in priority order that has no active hold or full account.
pub(super) fn first_available_executor_on(
    conn: &Connection,
    candidates: Vec<(i64, RouteDefinition)>,
) -> Result<Option<(i64, RouteDefinition)>> {
    for (rev, route) in candidates {
        // Adoption selects before a profile has been resolved. Its claim
        // checks the exact route Hold once the session binding is known.
        if !task_route_on_hold(conn, &route)?
            && super::providers::task_account_capacity_blocker_on(conn, &route.account, None)?
                .is_none()
        {
            return Ok(Some((rev, route)));
        }
    }
    Ok(None)
}

fn initial_manager_routes_on(
    conn: &Connection,
    project: &str,
) -> Result<Vec<(i64, RouteDefinition)>> {
    let (rev, mut eligible) = project_task_routes_on(conn, project)?;
    eligible.sort_by_key(|route| std::cmp::Reverse(route.priority));
    let Some(primary) = eligible.first() else {
        return Ok(Vec::new());
    };
    Ok(std::iter::once(primary)
        .chain(primary.fallback_routes(&eligible))
        .map(|route| (rev, route.clone()))
        .collect())
}

pub(super) fn project_route_on(
    conn: &Connection,
    project: &str,
    id: &str,
) -> Result<Option<(i64, RouteDefinition)>> {
    let Some(project) = super::super::projects::project_registration_tx(conn, project)? else {
        return Ok(None);
    };
    let accepted = definitions::routes(conn)?;
    let route = accepted.definition.and_then(|routes| {
        routes
            .route
            .into_iter()
            .find(|route| route.id == id && eligible_executor_route(route, &project.profiles))
    });
    Ok(route.map(|route| (accepted.routes_rev, route)))
}

fn gate_current_on(
    conn: &Connection,
    task: &core::api::TaskSummary,
    workflow_rev: i64,
    gate: &ExecutorGate,
) -> Result<bool> {
    let TaskGateSubject::Claim { route_binding } = &gate.view.subject else {
        return Ok(false);
    };
    if task.rev != gate.view.rev
        || task.r#gen != gate.view.r#gen
        || workflow_rev != gate.view.workflow_rev
        || task_gate_policy_revision(conn, &task.task_id)? != gate.view.policy_rev
    {
        return Ok(false);
    }
    if let Some(scope) = gate.retained_start_scope.as_ref() {
        let execution = load_task_execution_state_on(conn, &task.task_id)?;
        if task.status != TaskStatus::Claimed
            || execution.current_attempt.as_ref().is_none_or(|attempt| {
                attempt.role != AttemptRole::Executor
                    || attempt.status != AttemptStatus::Starting
                    || &attempt.route_binding != route_binding
                    || scope.validate_for(attempt).is_err()
            })
        {
            return Ok(false);
        }
        return definitions::route_current(conn, route_binding);
    }
    if task.status != TaskStatus::Held || task.held_reason.as_deref() != Some(CLAIM_WAIT) {
        return Ok(false);
    }
    let replacement = approved_replacement_on(conn, &task.task_id)?;
    if replacement.as_ref().map(|r| &r.view.id) != gate.replacement_gate_id.as_ref() {
        return Ok(false);
    }
    if let Some(replacement) = replacement {
        return replacement_current_on(conn, task, workflow_rev, &replacement);
    }
    Ok(
        executor_routes_on(conn, &task.task_id, &task.project_id, None)?
            .iter()
            .any(|(_, route)| route.matches_binding(route_binding)),
    )
}

pub(super) fn read_executor_gate_on(conn: &Connection, task: &str) -> Result<Option<ExecutorGate>> {
    let raw: Option<String> = db!(conn.query_row(
        "SELECT gate_wait FROM tasks WHERE id=?1 AND json_extract(gate_wait,'$.subject.kind') IN ('claim','replace_executor')",
        [task], |row| row.get(0),
    ).optional());
    raw.as_deref().map(tasks::decode).transpose()
}

pub(super) fn write_claim_gate_tx(
    tx: &Transaction<'_>,
    task: &str,
    gate: Option<&ExecutorGate>,
) -> Result<()> {
    let raw = gate.map(encode_json).transpose()?;
    set_task_gate_wait_tx(tx, task, "claim", raw.as_deref(), Some("ready"))
}

pub(super) fn refresh_claim_gate_tx(
    tx: &Transaction<'_>,
    task: &core::api::TaskSummary,
    workflow_rev: i64,
    owner: bool,
    input: &TaskClaimInput,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<ExecutorGate>> {
    let Some(gate) = read_executor_gate_on(tx, &task.task_id)? else {
        return Ok(None);
    };
    if matches!(gate.view.subject, TaskGateSubject::ReplaceExecutor { .. }) {
        return Ok(None);
    }
    if owner
        && gate_current_on(tx, task, workflow_rev, &gate)?
        && input.route_binding.as_ref().is_none_or(|binding|
            matches!(&gate.view.subject, TaskGateSubject::Claim { route_binding } if binding == route_binding))
    {
        return Ok(Some(gate));
    }
    write_claim_gate_tx(tx, &task.task_id, None)?;
    super::super::tasks::sync_task_wait_tx(tx, &task.task_id, None, now)?;
    events.push(task_gate_event(
        tx,
        &gate.view,
        "task.gate_superseded",
        now,
    )?);
    Ok(None)
}

pub(super) fn open_claim_gate_tx(
    tx: &Transaction<'_>,
    task: &core::api::TaskSummary,
    input: &TaskClaimInput,
    workflow_rev: i64,
    now: i64,
) -> Result<Event> {
    let route = input.route_binding.as_ref().ok_or_else(missing_route)?;
    let replacement = approved_replacement_on(tx, &task.task_id)?;
    let gate = ExecutorGate {
        view: open_task_gate_on(
            tx,
            task,
            workflow_rev,
            TaskGateSubject::Claim {
                route_binding: route.clone(),
            },
        )?,
        replacement: None,
        replacement_gate_id: replacement.map(|replacement| replacement.view.id),
        retained_start_scope: None,
    };
    let mut state = load_task_execution_state_on(tx, &task.task_id)?;
    state.status = TaskStatus::Held;
    state.held_reason = Some(CLAIM_WAIT.to_owned());
    super::super::tasks::apply_task_execution_state_tx(tx, &state, now)?;
    write_claim_gate_tx(tx, &task.task_id, Some(&gate))?;
    super::super::tasks::sync_task_wait_tx(tx, &task.task_id, Some(CLAIM_WAIT), now)?;
    task_gate_event(tx, &gate.view, "task.gate_opened", now)
}

pub(super) fn open_retained_claim_gate_tx(
    tx: &Transaction<'_>,
    task: &core::api::TaskSummary,
    scope: CommandScope,
    superseded_gate: Option<TaskGateView>,
    workflow_rev: i64,
    now: i64,
) -> Result<Vec<Event>> {
    let execution = super::load_task_execution_state_on(tx, &task.task_id)?;
    let attempt = execution
        .current_attempt
        .as_ref()
        .ok_or_else(missing_route)?;
    if attempt.status != AttemptStatus::Starting
        || attempt.r#gen != scope.r#gen
        || attempt.id != scope.attempt_id
        || scope.task != task.task_id
        || scope.rev != task.rev
    {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Retained claim Attempt changed",
        ));
    }
    let route = attempt.route_binding.clone();
    let replacement = claimed_replacement_on(tx, &scope)?;
    let gate = ExecutorGate {
        view: open_task_gate_on(
            tx,
            task,
            workflow_rev,
            TaskGateSubject::Claim {
                route_binding: route,
            },
        )?,
        replacement_gate_id: replacement
            .as_ref()
            .map(|replacement| replacement.view.id.clone()),
        replacement,
        retained_start_scope: Some(scope),
    };
    let mut events = Vec::new();
    if let Some(previous) = superseded_gate {
        events.push(task_gate_event(tx, &previous, "task.gate_superseded", now)?);
    }
    let encoded = encode_json(&gate)?;
    super::super::tasks::set_task_gate_wait_tx(tx, &task.task_id, "claim", Some(&encoded), None)?;
    super::super::tasks::sync_task_wait_tx(tx, &task.task_id, Some("claim_gate_approval"), now)?;
    events.push(task_gate_event(tx, &gate.view, "task.gate_opened", now)?);
    Ok(events)
}

fn missing_route() -> Error {
    Error::new(
        ErrorCode::StaleSubject,
        "Claim Gate requires a current executor route",
    )
}
