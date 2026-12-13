//! Owner authority for executor admission, before a new Attempt exists.

use super::runtime::decode_runtime_json;
use super::*;
use crate::tasks::{
    TASK_GATE_DECIDE, TASK_REPLACEMENT_DISK_WAIT, TaskAdmissionOutcome, admission_response,
    dependency_task_gate_on, open_task_gate_on, require_open_task_gate,
    set_executor_replacement_authority_tx, set_task_gate_wait_tx, stale_task_gate, task_gate_event,
    task_gate_policy_revision,
};
use eliot_core::api::{
    HarnessCapabilities, RouteDefinition, TaskGateDecisionRequest, TaskGateGetRequest,
    TaskGateGetResponse, TaskGateState, TaskGateSubject, TaskGateView,
};

impl Store {
    pub(crate) fn project_task_replacement_wait_on(
        conn: &Connection,
        task: &str,
        wait: &mut core::api::OwnerWait,
    ) -> Result<()> {
        let summary = task_summary(conn, task)?;
        wait.owner_action = None;
        let inspect = format!("Read swarm task get --task-id {task} --section detail for custody.");
        let Some(proposal) = replacement_context_on(conn, task)? else {
            wait.next_step = format!(
                "Swarm is waiting for a current replacement proposal and a drained analyst Attempt. {inspect}"
            );
            return Ok(());
        };
        let attempt = &proposal.prior_attempt_id;
        if prior_executor_on(conn, task, attempt)?.is_none() {
            let blocker = match prior_executor_row_on(conn, task, attempt)? {
                Some(row) => match row.pending_operation {
                    Some(operation) => format!(
                        "Executor Attempt {attempt} has {operation}. Swarm will reconcile that operation."
                    ),
                    None => format!(
                        "Executor Attempt {attempt} is {} and lacks settled stop proof or confirmed absence. Swarm will recheck its custody.",
                        row.status
                    ),
                },
                None => format!(
                    "Executor Attempt {attempt} has no retained custody record for replacement."
                ),
            };
            wait.next_step = format!("{blocker} {inspect}");
            return Ok(());
        }
        let routes = selected_routes_for_task_on(conn, task, &summary.project_id)?;
        let Some((_, route)) = routes.first() else {
            wait.next_step = "Swarm is waiting for an eligible replacement route.".to_owned();
            wait.owner_action = Some("Use swarm routes edit to configure an eligible executor route, then qualify it with swarm routes qualify.".to_owned());
            return Ok(());
        };
        if task_route_on_hold(conn, route)? {
            wait.next_step = format!(
                "Replacement route {} has a provider hold. Swarm will recheck it when the hold clears.",
                route.id
            );
        } else if !replacement_route_qualified_on(conn, route)? {
            wait.next_step = format!(
                "Replacement route {} needs a current Task qualification.",
                route.id
            );
            wait.owner_action = Some(format!("Run swarm routes qualify {}.", route.id));
        } else {
            wait.next_step = format!(
                "Swarm will reconcile the replacement on route {}. Read swarm task gate --task-id {task} once the gate opens.",
                route.id
            );
        }
        Ok(())
    }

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
        self.apply_task_gate_decision(principal, request, secrets, now, false)
    }

    pub(crate) fn replay_task_gate_decision(
        &mut self,
        request: &TaskGateDecisionRequest,
        secrets: &core::SecretPolicy,
        now: i64,
    ) -> Result<()> {
        self.apply_task_gate_decision("owner", request, secrets, now, true)
            .map(|_| ())
    }

    fn apply_task_gate_decision(
        &mut self,
        principal: &str,
        request: &TaskGateDecisionRequest,
        secrets: &core::SecretPolicy,
        now: i64,
        replaying: bool,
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
                    && !decide_dependency_gate_tx(tx, request, fence.as_ref(), now)?
                    && (delegated
                        || !Self::decide_claim_task_gate_tx(tx, request, now, &mut events, replaying)?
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
                    response,
                    event_kind: match (cleanup, request.reject.is_some()) {
                        (true, true) => "task.workspace_cleanup_rejected",
                        (true, false) => "task.workspace_cleanup_approved",
                        (false, true) => "task.gate_rejected",
                        (false, false) => "task.gate_approved",
                    },
                    events,
                    requeue: false,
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

#[derive(Serialize, Deserialize)]
pub(super) struct ExecutorGate {
    #[serde(flatten)]
    pub(super) view: TaskGateView,
    basis: String,
    qualification: RouteQualificationBinding,
    decision_id: Option<String>,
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
    basis: String,
    proposal: ReplacementProposal,
    decision_id: Option<String>,
    pub(super) quarantined: bool,
}

impl ReplacementAuthority {
    pub(super) fn prior_attempt_id(&self) -> &str {
        &self.proposal.prior_attempt_id
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ReplacementProposal {
    prior_attempt_id: String,
    reason: ReplacementReason,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
enum ReplacementReason {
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
    /// Provider refusals continue on the refused route's owner-allowed fallback list.
    fn uses_fallback(&self) -> bool {
        matches!(self, Self::Provider { .. } | Self::CyberPolicy { .. })
    }
}

struct PriorExecutor {
    route: AcceptedRouteBinding,
    custody: String,
    quarantined: bool,
}

struct PriorExecutorRow {
    route: String,
    status: String,
    native_work: String,
    workspace: String,
    stop: Option<String>,
    pending_operation: Option<String>,
    workspace_identity: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct ClaimAuthority {
    workflow_rev: i64,
    policy_rev: i64,
    gate: Option<TaskGateView>,
    decision_id: Option<String>,
    route_basis: String,
    pub(super) replacement: Option<ReplacementAuthority>,
}

pub(super) fn claim_authority(
    conn: &Connection,
    task: &core::api::TaskSummary,
    workflow_rev: i64,
    input: &TaskClaimInput,
    gate: Option<&ExecutorGate>,
    replacement: Option<ReplacementAuthority>,
) -> Result<ClaimAuthority> {
    let route = input.route_binding.as_ref().ok_or_else(missing_route)?;
    let route_basis = route_basis_on(conn, task, route, replacement.as_ref().map(|r| &r.proposal))?
        .ok_or_else(missing_route)?;
    Ok(ClaimAuthority {
        workflow_rev,
        policy_rev: task_gate_policy_revision(conn, &task.task_id)?,
        gate: gate.map(|gate| gate.view.clone()),
        decision_id: gate.and_then(|gate| gate.decision_id.clone()),
        route_basis,
        replacement,
    })
}

pub(super) fn claim_authority_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<ClaimAuthority>> {
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT json_extract(r.receipt,'$.gate_authority') FROM task_runtime_intents i
         JOIN task_admissions r ON r.id=i.op_id AND r.task_id=i.task_id AND r.method='task.claim'
         WHERE i.task_id=?1 AND i.gen=?2 AND i.attempt_id=?3 AND i.kind='start'
           AND i.rev<=?4 AND json_extract(r.receipt,'$.attempt.id')=?3
           AND json_extract(r.receipt,'$.attempt.authorized_rev')=i.rev ORDER BY i.rev,i.created_at LIMIT 1",
            params![scope.task, scope.r#gen, scope.attempt_id, scope.rev],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional())
    .flatten();
    let mut authority: Option<ClaimAuthority> =
        raw.as_deref().map(decode_runtime_json).transpose()?;
    if let (Some(authority), Some(gate)) =
        (&mut authority, read_executor_gate_on(conn, &scope.task)?)
        && gate.retained_start_scope.as_ref() == Some(scope)
    {
        authority.gate = Some(gate.view.clone());
        authority.decision_id = gate.decision_id;
    }
    Ok(authority)
}

pub(super) fn claim_sender_admitted_on(
    conn: &Connection,
    scope: &CommandScope,
    binding: &AcceptedRouteBinding,
) -> Result<bool> {
    let mut task = super::super::tasks::task_summary(conn, &scope.task)?;
    if task.status != TaskStatus::Claimed {
        return Ok(true);
    }
    if task.rev != scope.rev {
        return Ok(false);
    }
    let (workflow_rev, workflow) = super::super::tasks::accepted_task_workflow(conn)?;
    let retained = read_executor_gate_on(conn, &scope.task)?
        .is_some_and(|stored| stored.retained_start_scope.as_ref() == Some(scope));
    let Some(authority) = claim_authority_on(conn, scope)? else {
        return Ok(workflow.gate.claim == "auto");
    };
    if authority.workflow_rev != workflow_rev
        || authority.policy_rev != task_gate_policy_revision(conn, &scope.task)?
        || route_basis_on(
            conn,
            &task,
            binding,
            authority.replacement.as_ref().map(|r| &r.proposal),
        )?
        .as_ref()
            != Some(&authority.route_basis)
    {
        return Ok(false);
    }
    task.r#gen = scope.r#gen - 1;
    if let Some(replacement) = &authority.replacement {
        // Edit admission can reauthorize the same Attempt before its first
        // send. The original claim receipt still owns its route and writer proof.
        task.rev = replacement.view.rev;
        if !replacement_current_on(conn, &task, workflow_rev, replacement)?
            || (workflow.gate.replace_executor == "owner" && replacement.decision_id.is_none())
        {
            return Ok(false);
        }
    }
    let Some(gate) = &authority.gate else {
        return Ok(workflow.gate.claim == "auto");
    };
    Ok(gate.state == TaskGateState::Approved
        && authority.decision_id.is_some()
        && gate.rev == scope.rev
        && gate.r#gen
            == if retained {
                scope.r#gen
            } else {
                scope.r#gen - 1
            }
        && gate.workflow_rev == workflow_rev
        && workflow.gate.claim == "owner"
        && authority.policy_rev == gate.policy_rev)
}

pub(super) fn supersede_unsent_start_tx(
    tx: &Transaction<'_>,
    intent: &TaskRuntimeIntent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<core::ExecutorGateRevocation>> {
    let scope = &intent.scope;
    if claim_sender_admitted_on(tx, scope, &intent.attempt.route_binding)? {
        return Ok(None);
    }
    let Some(authority) = claim_authority_on(tx, scope)? else {
        return Ok(Some(core::ExecutorGateRevocation::Claim));
    };
    if let Some(gate) = authority.gate {
        events.push(task_gate_event(tx, &gate, "task.gate_superseded", now)?);
    }
    if let Some(mut replacement) = authority.replacement {
        events.push(task_gate_event(
            tx,
            &replacement.view,
            "task.gate_superseded",
            now,
        )?);
        replacement.view.state = TaskGateState::Superseded;
        persist_replacement_authority_tx(tx, &scope.task, Some(&replacement))?;
        return Ok(Some(core::ExecutorGateRevocation::Replacement));
    }
    Ok(Some(core::ExecutorGateRevocation::Claim))
}

impl Store {
    /// Resolve an explicit launch route to one currently accepted, qualified
    /// Task executor route. Callers must preserve the returned accepted
    /// binding; falling back to the default route would widen launch authority.
    pub fn select_bound_task_executor_route(
        &self,
        project: &str,
        harness: Option<&str>,
        model: Option<&str>,
        profile: Option<&str>,
    ) -> Result<Option<core::AcceptedRouteBinding>> {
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
                    .is_none_or(|value| route.qualification_profile() == value || route.id == value)
        });
        let Some(route) = matching.next() else {
            return Ok(None);
        };
        if matching.next().is_some() {
            return Ok(None);
        }
        let Some(qualification) = definitions::latest_qualification(&self.connection, &route.id)?
        else {
            return Ok(None);
        };
        if definitions::check_task_route_qualification(&self.connection, &qualification.binding)?
            != RouteQualificationStatus::Qualified
            || !qualification.binding.target.matches_route(&route)
        {
            return Ok(None);
        }
        Ok(qualification.binding.accepted_route(accepted.routes_rev))
    }

    pub fn executor_start_gate_current(&self, intent: &TaskRuntimeIntent) -> Result<bool> {
        self.ensure_committed_reads()?;
        claim_sender_admitted_on(
            &self.connection,
            &intent.scope,
            &intent.attempt.route_binding,
        )
    }

    pub fn select_initial_task_executor_route(
        &self,
        project: &str,
    ) -> Result<Option<(i64, RouteDefinition)>> {
        self.ensure_committed_reads()?;
        selected_executor_route_on(&self.connection, project)
    }

    pub fn select_task_executor_routes(
        &self,
        task: &str,
        project: &str,
    ) -> Result<Vec<(i64, RouteDefinition)>> {
        self.ensure_committed_reads()?;
        selected_routes_for_task_on(&self.connection, task, project)
    }

    /// Select manager fallback routes after a provider Hold on the current manager route.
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
            let binding = decode_runtime_json(&raw)?;
            if provider_holds::task_route_hold_on(conn, &binding, None)?.is_some() {
                return Ok(
                    provider_fallback_routes_on(conn, project, &attempt, "manager")?.candidates,
                );
            }
        }
        initial_project_routes_on(conn, project, AttemptRole::Manager)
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
        let Some(gate) = read_executor_gate_on(conn, &view.task_id)? else {
            return Ok(false);
        };
        replacement_route_can_approve_on(conn, route_binding, &gate.qualification)
    }

    fn decide_claim_task_gate_tx(
        tx: &Transaction<'_>,
        request: &TaskGateDecisionRequest,
        now: i64,
        events: &mut Vec<Event>,
        replaying: bool,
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
        if workflow.gate.claim != "owner"
            || !gate_current_on(tx, &summary, rev, &gate)?
            || (request.reject.is_none()
                && definitions::check_task_route_qualification(tx, &gate.qualification)?
                    != RouteQualificationStatus::Qualified)
        {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "Claim Gate admission basis changed",
            ));
        }
        // Older releases could approve a pending adoption for a different
        // session owner. Reproduce the witnessed approval during restore;
        // admitting a subsequent Attempt still checks the session owner.
        if !replaying
            && request.reject.is_none()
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
        gate.decision_id = Some(request.id.clone());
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

pub(super) fn selected_for_task_on(
    conn: &Connection,
    task: &str,
    project: &str,
) -> Result<Option<(i64, RouteDefinition)>> {
    Ok(selected_routes_for_task_on(conn, task, project)?
        .into_iter()
        .next())
}

pub(super) fn selected_routes_for_task_on(
    conn: &Connection,
    task: &str,
    project: &str,
) -> Result<Vec<(i64, RouteDefinition)>> {
    // A launch pin is the complete candidate set, even after profile failure.
    if let Some(route) =
        super::super::tasks::task_launch_binding_on(conn, task)?.and_then(|binding| binding.route)
    {
        return Ok(pinned_executor_route_on(conn, project, &route)?
            .into_iter()
            .collect());
    }
    let Some(proposal) = replacement_context_on(conn, task)?.filter(|p| p.reason.uses_fallback())
    else {
        let mut routes = initial_project_routes_on(conn, project, AttemptRole::Executor)?;
        if routes.len() > 1 {
            if let Some(gate) = read_executor_gate_on(conn, task)?
                && matches!(
                    gate.view.state,
                    TaskGateState::Open | TaskGateState::Approved
                )
                && let TaskGateSubject::Claim { route_binding } = gate.view.subject
            {
                // Keep an existing claim choice first while it is eligible.
                // The claim transaction still checks its basis and qualification.
                routes.sort_by_key(|(_, route)| route.id != route_binding.route_id);
            } else if let Some((failed, _)) = super::infra::launch_failure_on(conn, task)? {
                routes.sort_by_key(|(_, route)| route.id == failed);
            }
        }
        return Ok(routes);
    };
    let retained = match read_executor_gate_on(conn, task)?.and_then(|gate| gate.replacement) {
        Some(gate) => Some(gate),
        None => pending_replacement_on(conn, task)?,
    };
    if let Some(replacement) = retained
        && matches!(
            replacement.view.state,
            TaskGateState::Open | TaskGateState::Approved
        )
        && replacement.proposal == proposal
        && replacement_current_on(
            conn,
            &task_summary(conn, task)?,
            super::super::tasks::accepted_task_workflow(conn)?.0,
            &replacement,
        )?
        && let TaskGateSubject::ReplaceExecutor { route_binding, .. } = replacement.view.subject
    {
        let accepted = definitions::routes(conn)?;
        let Some(route) = accepted.definition.and_then(|routes| {
            routes
                .route
                .into_iter()
                .find(|route| route.id == route_binding.route_id)
        }) else {
            return Ok(Vec::new());
        };
        if task_route_on_hold(conn, &route)? {
            return Ok(Vec::new());
        }
        return Ok(vec![(route_binding.routes_rev, route)]);
    }
    Ok(
        provider_fallback_routes_on(conn, project, &proposal.prior_attempt_id, "executor")?
            .candidates,
    )
}

fn task_route_on_hold(conn: &Connection, route: &RouteDefinition) -> Result<bool> {
    let qualification = definitions::latest_qualification(conn, &route.id)?;
    let Some(qualification) = qualification.filter(|qualification| {
        qualification.refusal.is_none()
            && qualification.binding.version.is_some()
            && qualification.binding.target.process_profile_rev.is_some()
            && qualification.binding.target.harness == route.harness
            && qualification.binding.target.model == route.model
            && qualification.binding.target.account_id == route.account
    }) else {
        return conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM provider_holds WHERE scope=?1 OR mapped_scope=?1)",
                [core::AcceptedRouteBinding::account_scope(&route.account)],
                |row| row.get(0),
            )
            .map_err(sql_error!());
    };
    let target = qualification.binding.target;
    let binding = core::AcceptedRouteBinding {
        route_id: target.route_id,
        routes_rev: 0,
        harness: target.harness,
        verified_version: qualification.binding.version.unwrap_or_default(),
        model: target.model,
        account_id: target.account_id,
        process_profile_id: target.process_profile_id,
        process_profile_rev: target.process_profile_rev.unwrap_or_default(),
    };
    Ok(provider_holds::task_route_hold_on(conn, &binding, None)?.is_some())
}

fn replacement_route_qualified_on(conn: &Connection, route: &RouteDefinition) -> Result<bool> {
    let Some(qualification) = definitions::latest_qualification(conn, &route.id)? else {
        return Ok(false);
    };
    Ok(
        definitions::check_task_route_qualification(conn, &qualification.binding)?
            == RouteQualificationStatus::Qualified,
    )
}

fn replacement_context_on(conn: &Connection, task: &str) -> Result<Option<ReplacementProposal>> {
    if let Some(gate) = read_executor_gate_on(conn, task)?
        && let Some(replacement) = gate.replacement
    {
        return Ok(Some(replacement.proposal));
    }
    if let Some(replacement) = pending_replacement_on(conn, task)?
        && replacement.view.rev == super::super::tasks::task_summary(conn, task)?.rev
    {
        return Ok(Some(replacement.proposal));
    }
    proposed_replacement_on(conn, task)
}

fn proposed_replacement_on(conn: &Connection, task: &str) -> Result<Option<ReplacementProposal>> {
    let summary = super::super::tasks::task_summary(conn, task)?;
    if summary.status != TaskStatus::Held || summary.mode != TaskMode::Direct {
        return Ok(None);
    }
    match summary.held_reason.as_deref() {
        Some("provider" | REPLACE_WAIT) => {
            if let Some((verdict_id, prior_attempt_id)) =
                super::analysis::replacement_proposal_on(conn, task)?
            {
                return Ok(Some(ReplacementProposal {
                    prior_attempt_id,
                    reason: ReplacementReason::Analysis { verdict_id },
                }));
            }
            if summary.held_reason.as_deref() != Some("provider") {
                return Ok(None);
            }
            let prior: Option<(String, String)> = db!(conn
                .query_row(
                    "SELECT attempt_id,route_binding_json FROM task_attempts
                 WHERE task_id=?1 AND gen=?2 AND role='executor' ORDER BY n DESC LIMIT 1",
                    params![task, summary.r#gen],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional());
            let Some((prior_attempt_id, route)) = prior else {
                return Ok(None);
            };
            if let Some(refusal) = super::super::tasks::task_cyber_policy_wait_on(conn, task)? {
                let hop = !refusal.r#final && refusal.attempt_id == prior_attempt_id;
                return Ok(hop.then_some(ReplacementProposal {
                    prior_attempt_id,
                    reason: ReplacementReason::CyberPolicy {
                        refusal_seq: refusal.seq,
                    },
                }));
            }
            let Some((hold_scope, _)) =
                provider_holds::task_route_hold_on(conn, &decode_runtime_json(&route)?, None)?
            else {
                return Ok(None);
            };
            Ok(Some(ReplacementProposal {
                prior_attempt_id,
                reason: ReplacementReason::Provider { hold_scope },
            }))
        }
        _ => Ok(None),
    }
}

fn prior_executor_row_on(
    conn: &Connection,
    task: &str,
    attempt: &str,
) -> Result<Option<PriorExecutorRow>> {
    Ok(db!(conn.query_row(
        "SELECT a.route_binding_json,a.status,a.native_work,c.workspace_state,c.stop_proof_json,
                (SELECT i.kind || ' operation ' || i.op_id || ' in state ' || i.state
                 FROM task_runtime_intents i WHERE i.attempt_id=a.attempt_id
                   AND (i.state IN ('sending','unknown') OR (i.kind='stop' AND i.state='planned'))
                 ORDER BY i.updated_at DESC,i.op_id LIMIT 1),
                c.workspace_json
         FROM task_attempts a JOIN task_custody_with_workspace c USING(task_id,gen,attempt_id)
         WHERE a.task_id=?1 AND a.attempt_id=?2 AND a.role='executor'",
        params![task,attempt], |r| Ok(PriorExecutorRow {
            route:r.get(0)?,status:r.get(1)?,native_work:r.get(2)?,workspace:r.get(3)?,
            stop:r.get(4)?,pending_operation:r.get(5)?,workspace_identity:r.get(6)?,
        }),
    ).optional()))
}

fn prior_executor_on(
    conn: &Connection,
    task: &str,
    attempt: &str,
) -> Result<Option<PriorExecutor>> {
    let Some(PriorExecutorRow {
        route,
        status,
        native_work,
        workspace,
        stop,
        pending_operation,
        workspace_identity,
    }) = prior_executor_row_on(conn, task, attempt)?
    else {
        return Ok(None);
    };
    // The gate digest includes the serialized string. Re-encode the typed
    // projection in the original field order, omitting absent optional fields.
    let workspace_identity = workspace_identity
        .as_deref()
        .map(decode_runtime_json::<TaskWorkspaceReadback>)
        .transpose()?
        .as_ref()
        .map(encode_json)
        .transpose()?;
    let unresolved = pending_operation.is_some();
    let settled = !unresolved
        && (matches!(status.as_str(), "stopped" | "parked") && stop.is_some()
            || status == "lost" && native_work == "confirmed_absent");
    let quarantined = !settled
        && status == "lost"
        && workspace_identity.is_some()
        && matches!(workspace.as_str(), "reserved" | "unknown" | "ready");
    if !settled && !quarantined {
        return Ok(None);
    }
    Ok(Some(PriorExecutor {
        route: decode_runtime_json(&route)?,
        custody: encode_json(&(
            status,
            native_work,
            workspace,
            workspace_identity,
            stop,
            unresolved,
        ))?,
        quarantined,
    }))
}

#[derive(Default)]
struct ProviderFallbackRoutes {
    sources: Vec<RouteDefinition>,
    candidates: Vec<(i64, RouteDefinition)>,
}

fn provider_fallback_routes_on(
    conn: &Connection,
    project: &str,
    prior_attempt: &str,
    role: &str,
) -> Result<ProviderFallbackRoutes> {
    let accepted = definitions::routes(conn)?;
    let Some(routes) = accepted.definition else {
        return Ok(ProviderFallbackRoutes::default());
    };
    let Some(project) = super::super::projects::project_registration_tx(conn, project)? else {
        return Ok(ProviderFallbackRoutes::default());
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
        let route: AcceptedRouteBinding = decode_runtime_json(&raw)?;
        if attempt_id == prior_attempt
            || provider_holds::task_route_hold_on(conn, &route, None)?.is_some()
        {
            source_ids.push(route.route_id);
        }
    }
    let mut fallback = ProviderFallbackRoutes::default();
    for source_id in source_ids {
        let Some(source) = routes.route.iter().find(|route| route.id == source_id) else {
            continue;
        };
        for id in &source.fallback {
            if id == &source.id {
                continue;
            }
            let Some(route) = routes.route.iter().find(|route| &route.id == id) else {
                continue;
            };
            if !eligible_executor_route(route, &project.profiles)
                || (role == "manager" && route.harness == "copilot")
                || task_route_on_hold(conn, route)?
                || fallback
                    .candidates
                    .iter()
                    .any(|(_, current)| current.id == route.id)
            {
                continue;
            }
            fallback
                .candidates
                .push((accepted.routes_rev, route.clone()));
        }
        fallback.sources.push(source.clone());
    }
    Ok(fallback)
}

fn eligible_executor_route(route: &RouteDefinition, profiles: &[String]) -> bool {
    route.has_task_model()
        && HarnessCapabilities::of(&route.harness)
            .task_route_minimum
            .is_some()
        && (profiles.is_empty()
            || profiles.iter().any(|profile| {
                profile == route.qualification_profile()
                    || (route.harness == "copilot"
                        && core::api::cloud_route_selector(profile) == Some(route.id.as_str()))
            }))
}

fn replacement_basis_on(
    conn: &Connection,
    task: &core::api::TaskSummary,
    proposal: &ReplacementProposal,
    route: &AcceptedRouteBinding,
) -> Result<Option<(String, bool)>> {
    let Some(prior) = prior_executor_on(conn, &task.task_id, &proposal.prior_attempt_id)? else {
        return Ok(None);
    };
    let applies = match &proposal.reason {
        ReplacementReason::Provider { hold_scope } => {
            provider_holds::task_route_hold_on(conn, &prior.route, None)?
                .is_some_and(|(scope, _)| &scope == hold_scope)
        }
        ReplacementReason::CyberPolicy { refusal_seq } => {
            super::super::tasks::latest_task_cyber_policy_refusal_on(conn, &task.task_id)?
                .is_some_and(|refusal| {
                    refusal.seq == *refusal_seq
                        && !refusal.r#final
                        && refusal.attempt_id == proposal.prior_attempt_id
                })
        }
        ReplacementReason::Analysis { verdict_id } => db!(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_analysis_subjects WHERE task_id=?1 AND rev=?2
               AND gen=(SELECT gen FROM task_attempts WHERE task_id=?1 AND attempt_id=?3)
               AND executor_attempt_id=?3 AND json_extract(verdict,'$.request.id')=?4
               AND json_extract(verdict,'$.request.verdict') IN ('replace','restart_clean'))",
            params![
                task.task_id,
                task.rev,
                proposal.prior_attempt_id,
                verdict_id
            ],
            |row| row.get::<_, bool>(0),
        )),
    };
    if !applies {
        return Ok(None);
    }
    let Some(route_basis) = route_basis_on(conn, task, route, Some(proposal))? else {
        return Ok(None);
    };
    let basis = encode_json(&(task.rev, task.r#gen, proposal, prior.custody, route_basis))?;
    Ok(Some((
        core::task_revision_digest(basis.as_bytes()),
        prior.quarantined,
    )))
}

fn replacement_current_on(
    conn: &Connection,
    task: &core::api::TaskSummary,
    workflow_rev: i64,
    replacement: &ReplacementAuthority,
) -> Result<bool> {
    let TaskGateSubject::ReplaceExecutor { route_binding, .. } = &replacement.view.subject else {
        return Ok(false);
    };
    if task.rev != replacement.view.rev
        || task.r#gen != replacement.view.r#gen
        || workflow_rev != replacement.view.workflow_rev
        || task_gate_policy_revision(conn, &task.task_id)? != replacement.view.policy_rev
    {
        return Ok(false);
    }
    Ok(
        replacement_basis_on(conn, task, &replacement.proposal, route_binding)?.is_some_and(
            |(basis, quarantined)| {
                basis == replacement.basis && quarantined == replacement.quarantined
            },
        ),
    )
}

pub(super) fn approved_replacement_on(
    conn: &Connection,
    task: &str,
) -> Result<Option<ReplacementAuthority>> {
    Ok(pending_replacement_on(conn, task)?
        .filter(|replacement| replacement.view.state == TaskGateState::Approved))
}

fn pending_replacement_on(conn: &Connection, task: &str) -> Result<Option<ReplacementAuthority>> {
    let raw: Option<String> = db!(conn.query_row(
        "SELECT json_extract(counters,'$.executor_replacement') FROM tasks WHERE id=?1",
        [task],
        |row| row.get(0),
    ));
    raw.as_deref().map(decode_runtime_json).transpose()
}

fn persist_replacement_authority_tx(
    tx: &Transaction<'_>,
    task: &str,
    authority: Option<&ReplacementAuthority>,
) -> Result<()> {
    let raw = authority.map(encode_json).transpose()?;
    set_executor_replacement_authority_tx(tx, task, raw.as_deref())
}

pub(super) fn refresh_replacement_for_claim_tx(
    tx: &Transaction<'_>,
    task: &core::api::TaskSummary,
    input: &TaskClaimInput,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<ReplacementAuthority>> {
    let Some(mut replacement) = approved_replacement_on(tx, &task.task_id)? else {
        if let Some(event) = super::analysis::recover_legacy_replacement_tx(tx, task, now)? {
            events.push(event);
        }
        return Ok(None);
    };
    if task.rev != replacement.view.rev {
        persist_replacement_authority_tx(tx, &task.task_id, None)?;
        events.push(task_gate_event(
            tx,
            &replacement.view,
            "task.gate_superseded",
            now,
        )?);
        return Ok(None);
    }
    let (revision, workflow) = super::super::tasks::accepted_task_workflow(tx)?;
    let TaskGateSubject::ReplaceExecutor { route_binding, .. } = &replacement.view.subject else {
        return Err(missing_route());
    };
    let approved_route_scope = route_binding.scope()?;
    let scoped_route = input
        .route_binding
        .as_ref()
        .map(AcceptedRouteBinding::scope)
        .transpose()?;
    if replacement_current_on(tx, task, revision, &replacement)?
        && scoped_route
            .as_ref()
            .is_none_or(|scope| scope == &approved_route_scope)
        && (workflow.gate.replace_executor == "auto" || replacement.decision_id.is_some())
    {
        return Ok(Some(replacement));
    }
    if let Some(gate) = read_executor_gate_on(tx, &task.task_id)? {
        write_claim_gate_tx(tx, &task.task_id, None)?;
        events.push(task_gate_event(
            tx,
            &gate.view,
            "task.gate_superseded",
            now,
        )?);
    }
    events.push(task_gate_event(
        tx,
        &replacement.view,
        "task.gate_superseded",
        now,
    )?);
    replacement.view.state = TaskGateState::Superseded;
    persist_replacement_authority_tx(tx, &task.task_id, Some(&replacement))?;
    let mut state = load_task_execution_state_on(tx, &task.task_id)?;
    state.status = TaskStatus::Held;
    state.held_reason = Some(REPLACE_WAIT.to_owned());
    super::super::tasks::apply_task_execution_state_tx(tx, &state, now)?;
    super::super::tasks::sync_task_wait_tx(tx, &task.task_id, Some("replacement_route"), now)?;
    Ok(None)
}

pub(super) fn consume_replacement_gate_tx(tx: &Transaction<'_>, task: &str) -> Result<()> {
    persist_replacement_authority_tx(tx, task, None)
}

fn decide_replacement_gate_tx(
    tx: &Transaction<'_>,
    task: &core::api::TaskSummary,
    gate: &mut ExecutorGate,
    request: &TaskGateDecisionRequest,
    workflow_rev: i64,
    workflow: &core::api::WorkflowDefinition,
    now: i64,
) -> Result<Vec<Event>> {
    let replacement = gate.replacement.as_mut().ok_or_else(missing_route)?;
    let TaskGateSubject::ReplaceExecutor { route_binding, .. } = &gate.view.subject else {
        return Err(missing_route());
    };
    if !replacement_has_decision_wait(task, replacement)
        || workflow.gate.replace_executor != "owner"
        || !replacement_current_on(tx, task, workflow_rev, replacement)?
        || (request.reject.is_none()
            && !replacement_route_can_approve_on(tx, route_binding, &gate.qualification)?)
    {
        return Err(Error::new(
            ErrorCode::StaleSubject,
            "Replacement Gate basis or prior custody changed",
        ));
    }
    gate.view.state = if request.reject.is_some() {
        TaskGateState::Rejected
    } else {
        TaskGateState::Approved
    };
    gate.decision_id = Some(request.id.clone());
    replacement.view = gate.view.clone();
    replacement.decision_id = gate.decision_id.clone();
    let events = if request.reject.is_some() {
        let mut state = load_task_execution_state_on(tx, &task.task_id)?;
        state.held_reason = Some(
            match replacement.proposal.reason {
                ReplacementReason::Provider { .. } | ReplacementReason::CyberPolicy { .. } => {
                    "provider"
                }
                ReplacementReason::Analysis { .. } => "analysis",
            }
            .to_owned(),
        );
        super::super::tasks::apply_task_execution_state_tx(tx, &state, now)?;
        super::super::tasks::sync_task_wait_tx(
            tx,
            &task.task_id,
            Some("replacement_gate_rejected"),
            now,
        )?;
        write_replacement_gate_tx(tx, &task.task_id, gate)?;
        Vec::new()
    } else {
        let events = authorize_replacement_tx(tx, task, replacement, now)?;
        persist_replacement_authority_tx(tx, &task.task_id, Some(replacement))?;
        set_task_gate_wait_tx(tx, &task.task_id, "replace_executor", None, None)?;
        events
    };
    Ok(events)
}

fn replacement_has_decision_wait(
    task: &core::api::TaskSummary,
    replacement: &ReplacementAuthority,
) -> bool {
    task.status == TaskStatus::Held
        && (task.held_reason.as_deref() == Some(REPLACE_WAIT)
            || (replacement.proposal.reason.uses_fallback()
                && task.held_reason.as_deref() == Some("provider")))
}

fn replacement_route_can_approve_on(
    conn: &Connection,
    route: &AcceptedRouteBinding,
    qualification: &RouteQualificationBinding,
) -> Result<bool> {
    Ok(qualified_binding_matches(conn, route, qualification)?
        && provider_holds::task_route_hold_on(conn, route, None)?.is_none())
}

fn authorize_replacement_tx(
    tx: &Transaction<'_>,
    task: &core::api::TaskSummary,
    replacement: &ReplacementAuthority,
    now: i64,
) -> Result<Vec<Event>> {
    if let ReplacementReason::Analysis { verdict_id } = &replacement.proposal.reason
        && let Some((pending, _)) = super::analysis::replacement_proposal_on(tx, &task.task_id)?
    {
        if &pending != verdict_id {
            return Err(Error::new(
                ErrorCode::StaleSubject,
                "Replacement verdict changed",
            ));
        }
        return super::analysis::apply_replacement_proposal_tx(tx, &task.task_id, verdict_id, now);
    }
    if matches!(
        replacement.proposal.reason,
        ReplacementReason::CyberPolicy { .. }
    ) {
        // The refusal names no Hold; once authorized, nothing remains to wait on.
        super::super::tasks::set_provider_wait_tx(tx, &task.task_id, None)?;
    }
    let mut state = load_task_execution_state_on(tx, &task.task_id)?;
    state.status = TaskStatus::Ready;
    state.held_reason = None;
    super::super::tasks::apply_task_execution_state_tx(tx, &state, now)?;
    super::super::tasks::sync_task_wait_tx(tx, &task.task_id, None, now)?;
    Ok(Vec::new())
}

fn write_replacement_gate_tx(tx: &Transaction<'_>, task: &str, gate: &ExecutorGate) -> Result<()> {
    set_task_gate_wait_tx(
        tx,
        task,
        "replace_executor",
        Some(&encode_json(gate)?),
        None,
    )
}

pub(super) fn supersede_provider_gate_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<Vec<Event>> {
    let mut events = Vec::new();
    if let Some(gate) = read_executor_gate_on(tx, task)?
        && gate.replacement.as_ref().is_some_and(|replacement| {
            matches!(
                replacement.proposal.reason,
                ReplacementReason::Provider { .. }
            )
        })
    {
        set_task_gate_wait_tx(tx, task, "replace_executor", None, None)?;
        events.push(task_gate_event(
            tx,
            &gate.view,
            "task.gate_superseded",
            now,
        )?);
    }
    if let Some(replacement) = pending_replacement_on(tx, task)?
        && matches!(
            replacement.proposal.reason,
            ReplacementReason::Provider { .. }
        )
    {
        persist_replacement_authority_tx(tx, task, None)?;
        if replacement.view.state != TaskGateState::Superseded {
            events.push(task_gate_event(
                tx,
                &replacement.view,
                "task.gate_superseded",
                now,
            )?);
        }
    }
    Ok(events)
}

impl Store {
    pub fn task_replacement_disk_wait_keys(&self) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let mut statement = db!(self.connection.prepare_cached(
            "SELECT t.id FROM tasks t JOIN messages m ON m.thread='task:' || t.id
             WHERE t.status='held' AND t.held_reason=?1
               AND m.recipient=0 AND m.owner_wait_closed_at IS NULL
               AND json_extract(m.text,'$.reason')=?2 ORDER BY t.id"
        ));
        let rows = db!(statement
            .query_map(params![REPLACE_WAIT, TASK_REPLACEMENT_DISK_WAIT], |row| row
                .get(0)));
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    pub fn task_replacement_candidate(&self, task: &str) -> Result<Option<TaskClaimCandidate>> {
        self.ensure_committed_reads()?;
        let summary = super::super::tasks::task_summary(&self.connection, task)?;
        if summary.status != TaskStatus::Held
            || !matches!(
                summary.held_reason.as_deref(),
                Some("provider" | REPLACE_WAIT | "analysis")
            )
        {
            return Ok(None);
        }
        let Some(proposal) = replacement_context_on(&self.connection, task)? else {
            return Ok(None);
        };
        let retrying_disk = db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE thread=?1 AND recipient=0
               AND owner_wait_closed_at IS NULL AND json_extract(text,'$.reason')=?2)",
            params![format!("task:{task}"), TASK_REPLACEMENT_DISK_WAIT],
            |row| row.get::<_, bool>(0),
        ));
        if !retrying_disk
            && read_executor_gate_on(&self.connection, task)?.is_none()
            && (prior_executor_on(&self.connection, task, &proposal.prior_attempt_id)?.is_none()
                || (!proposal.reason.uses_fallback()
                    && selected_executor_route_on(&self.connection, &summary.project_id)?
                        .is_none()))
        {
            return Ok(None);
        }
        Ok(Some(TaskClaimCandidate {
            task_id: summary.task_id,
            project_id: summary.project_id,
            rev: summary.rev,
        }))
    }

    pub fn reconcile_task_replacement(
        &mut self,
        input: &TaskClaimInput,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_task_control_durable()?;
        self.task_write(|tx| {
            let task = super::super::tasks::task_summary(tx, &input.task_id)?;
            if task.rev != input.expected_rev
                || task.status != TaskStatus::Held
                || !matches!(
                    task.held_reason.as_deref(),
                    Some("provider" | REPLACE_WAIT | "analysis")
                )
            {
                return Ok(Vec::new());
            }
            let Some(proposal) = replacement_context_on(tx, &task.task_id)? else {
                return Ok(Vec::new());
            };
            // The daemon supplies external QueuePressure for disk reserve.
            if task.held_reason.as_deref() == Some(REPLACE_WAIT)
                && let Some(blocker) = input
                    .external_blockers
                    .iter()
                    .find(|blocker| blocker.reason == ClaimBlockerReason::QueuePressure)
            {
                let wait = core::api::OwnerWait {
                    reason: TASK_REPLACEMENT_DISK_WAIT.into(),
                    next_step: format!(
                        "{} Swarm will recheck disk space before opening a replacement Gate.",
                        blocker
                            .detail
                            .as_deref()
                            .unwrap_or("The workspace or Store is below its disk reserve.")
                    ),
                    next_at_ms: None,
                    owner_action: Some(
                        "Free disk space or revise the accepted workflow disk reserve.".into(),
                    ),
                };
                super::super::coordination::sync_owner_wait_tx(
                    tx,
                    &format!("task:{}", task.task_id),
                    Some(&wait),
                    now,
                )?;
                return Ok(Vec::new());
            }
            let (workflow_rev, workflow) = super::super::tasks::accepted_task_workflow(tx)?;
            let prior = read_executor_gate_on(tx, &task.task_id)?;
            if let Some(gate) = &prior
                && gate
                    .replacement
                    .as_ref()
                    .is_some_and(|p| p.proposal == proposal)
                && replacement_current_on(
                    tx,
                    &task,
                    workflow_rev,
                    gate.replacement.as_ref().ok_or_else(missing_route)?,
                )?
                && input
                    .qualification_binding
                    .as_ref()
                    .is_none_or(|qual| qual == &gate.qualification)
            {
                if task.held_reason.as_deref() == Some(REPLACE_WAIT) {
                    super::super::tasks::sync_task_wait_tx(
                        tx,
                        &task.task_id,
                        Some(REPLACE_WAIT),
                        now,
                    )?;
                }
                return Ok(Vec::new());
            }
            let mut events = Vec::new();
            if let Some(gate) = prior {
                set_task_gate_wait_tx(tx, &task.task_id, "replace_executor", None, None)?;
                events.push(task_gate_event(
                    tx,
                    &gate.view,
                    "task.gate_superseded",
                    now,
                )?);
                if let Some(mut replacement) = gate.replacement {
                    replacement.view.state = TaskGateState::Superseded;
                    persist_replacement_authority_tx(tx, &task.task_id, Some(&replacement))?;
                }
            }
            let (Some(route), Some(qualification)) =
                (&input.route_binding, &input.qualification_binding)
            else {
                if !proposal.reason.uses_fallback() {
                    super::super::tasks::sync_task_wait_tx(
                        tx,
                        &task.task_id,
                        Some("replacement_route"),
                        now,
                    )?;
                }
                return Ok(events);
            };
            let Some((basis, quarantined)) = replacement_basis_on(tx, &task, &proposal, route)?
            else {
                if !proposal.reason.uses_fallback() {
                    super::super::tasks::sync_task_wait_tx(
                        tx,
                        &task.task_id,
                        Some("replacement_route"),
                        now,
                    )?;
                }
                return Ok(events);
            };
            if !replacement_route_can_approve_on(tx, route, qualification)? {
                if !proposal.reason.uses_fallback() {
                    super::super::tasks::sync_task_wait_tx(
                        tx,
                        &task.task_id,
                        Some("replacement_route"),
                        now,
                    )?;
                }
                return Ok(events);
            }
            let reason = match &proposal.reason {
                ReplacementReason::Provider { .. } => "route_unavailable",
                ReplacementReason::CyberPolicy { .. } => "cyber_policy",
                ReplacementReason::Analysis { .. } => "analysis_verdict",
            };
            let mut view = open_task_gate_on(
                tx,
                &task,
                workflow_rev,
                TaskGateSubject::ReplaceExecutor {
                    prior_attempt_id: proposal.prior_attempt_id.clone(),
                    reason: reason.into(),
                    route_binding: route.clone(),
                },
            )?;
            let owner = workflow.gate.replace_executor == "owner";
            if !owner {
                view.state = TaskGateState::Approved;
            }
            let replacement = ReplacementAuthority {
                view: view.clone(),
                basis: basis.clone(),
                proposal,
                decision_id: None,
                quarantined,
            };
            if owner {
                if task.held_reason.as_deref() != Some("provider") {
                    let mut state = load_task_execution_state_on(tx, &task.task_id)?;
                    state.held_reason = Some(REPLACE_WAIT.to_owned());
                    super::super::tasks::apply_task_execution_state_tx(tx, &state, now)?;
                }
                super::super::tasks::sync_task_wait_tx(tx, &task.task_id, Some(REPLACE_WAIT), now)?;
                persist_replacement_authority_tx(tx, &task.task_id, None)?;
                write_replacement_gate_tx(
                    tx,
                    &task.task_id,
                    &ExecutorGate {
                        view: view.clone(),
                        basis,
                        qualification: qualification.clone(),
                        decision_id: None,
                        replacement: Some(replacement),
                        replacement_gate_id: None,
                        retained_start_scope: None,
                    },
                )?;
            } else {
                events.extend(authorize_replacement_tx(tx, &task, &replacement, now)?);
                persist_replacement_authority_tx(tx, &task.task_id, Some(&replacement))?;
            }
            events.push(task_gate_event(
                tx,
                &view,
                if owner {
                    "task.gate_opened"
                } else {
                    "task.gate_auto_approved"
                },
                now,
            )?);
            Ok(events)
        })
    }
}

pub(super) fn qualified_binding_matches(
    conn: &Connection,
    route: &AcceptedRouteBinding,
    qualification: &RouteQualificationBinding,
) -> Result<bool> {
    let target = &qualification.target;
    Ok(target.route_id == route.route_id
        && target.harness == route.harness
        && target.model == route.model
        && target.account_id == route.account_id
        && target.process_profile_id == route.process_profile_id
        && target.process_profile_rev.as_deref() == Some(route.process_profile_rev.as_str())
        && qualification.version.as_deref() == Some(route.verified_version.as_str())
        && definitions::check_task_route_qualification(conn, qualification)?
            == RouteQualificationStatus::Qualified)
}

fn selected_executor_route_on(
    conn: &Connection,
    project: &str,
) -> Result<Option<(i64, RouteDefinition)>> {
    Ok(
        initial_project_routes_on(conn, project, AttemptRole::Executor)?
            .into_iter()
            .next(),
    )
}

/// Explicit fallbacks inherit the same project and role filters as the primary.
fn initial_project_routes_on(
    conn: &Connection,
    project: &str,
    role: AttemptRole,
) -> Result<Vec<(i64, RouteDefinition)>> {
    if project.is_empty() {
        return Ok(Vec::new());
    }
    let Some(project) = super::super::projects::project_registration_tx(conn, project)? else {
        return Ok(Vec::new());
    };
    let accepted = definitions::routes(conn)?;
    let Some(routes) = accepted.definition else {
        return Ok(Vec::new());
    };
    let mut eligible = routes
        .route
        .into_iter()
        .filter(|route| {
            eligible_executor_route(route, &project.profiles)
                && (role == AttemptRole::Executor || route.harness != "copilot")
        })
        .collect::<Vec<_>>();
    eligible.sort_by_key(|route| std::cmp::Reverse(route.priority));
    if eligible.len() > 1 && eligible[0].priority == eligible[1].priority {
        return Ok(Vec::new());
    }
    let Some(primary) = eligible.first() else {
        return Ok(Vec::new());
    };
    let mut candidates = vec![(accepted.routes_rev, primary.clone())];
    let mut seen = std::collections::HashSet::from([primary.id.as_str()]);
    for id in &primary.fallback {
        if seen.insert(id.as_str())
            && let Some(route) = eligible.iter().find(|route| &route.id == id)
        {
            candidates.push((accepted.routes_rev, route.clone()));
        }
    }
    Ok(candidates)
}

fn route_basis_on(
    conn: &Connection,
    task: &core::api::TaskSummary,
    binding: &AcceptedRouteBinding,
    proposal: Option<&ReplacementProposal>,
) -> Result<Option<String>> {
    let project = &task.project_id;
    let pinned = super::super::tasks::task_launch_binding_on(conn, &task.task_id)?
        .and_then(|launch| launch.route);
    let (selected, provider_sources) = match (pinned, proposal) {
        (Some(pinned), _) if pinned.scope()? != binding.scope()? => return Ok(None),
        (Some(pinned), _) => (pinned_executor_route_on(conn, project, &pinned)?, None),
        (None, Some(proposal)) if proposal.reason.uses_fallback() => {
            let fallback =
                provider_fallback_routes_on(conn, project, &proposal.prior_attempt_id, "executor")?;
            let selected = fallback
                .candidates
                .into_iter()
                .find(|(_, route)| route.id == binding.route_id);
            (selected, Some(fallback.sources))
        }
        _ => {
            let selected = initial_project_routes_on(conn, project, AttemptRole::Executor)?
                .into_iter()
                .find(|(_, route)| route.id == binding.route_id);
            (selected, None)
        }
    };
    let Some((_, route)) = selected else {
        return Ok(None);
    };
    if route.id != binding.route_id
        || route.harness != binding.harness
        || route.model != binding.model
        || route.account != binding.account_id
    {
        return Ok(None);
    }
    let accepted = definitions::routes(conn)?;
    let routes = accepted.definition.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Selected routes definition is missing",
        )
    })?;
    let fallbacks: Vec<_> = route
        .fallback
        .iter()
        .filter_map(|id| routes.route.iter().find(|candidate| &candidate.id == id))
        .collect();
    let scope = binding.scope()?;
    let route_policy = (&route, fallbacks, routes.account.get(&route.account), scope);
    let basis = if let Some(sources) = provider_sources {
        encode_json(&(route_policy, sources))?
    } else {
        encode_json(&route_policy)?
    };
    Ok(Some(core::task_revision_digest(basis.as_bytes())))
}

fn pinned_executor_route_on(
    conn: &Connection,
    project: &str,
    binding: &AcceptedRouteBinding,
) -> Result<Option<(i64, RouteDefinition)>> {
    let Some(project) = super::super::projects::project_registration_tx(conn, project)? else {
        return Ok(None);
    };
    let accepted = definitions::routes(conn)?;
    let route = accepted.definition.and_then(|routes| {
        routes.route.into_iter().find(|route| {
            route.id == binding.route_id
                && route.harness == binding.harness
                && route.model == binding.model
                && route.account == binding.account_id
                && eligible_executor_route(route, &project.profiles)
        })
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
        let Some(authority) = claim_authority_on(conn, scope)? else {
            return Ok(false);
        };
        if authority.workflow_rev != workflow_rev
            || authority.policy_rev != gate.view.policy_rev
            || authority.route_basis != gate.basis
        {
            return Ok(false);
        }
        let mut prior = task.clone();
        if let Some(replacement) = authority.replacement.as_ref() {
            prior.r#gen = scope.r#gen - 1;
            prior.rev = replacement.view.rev;
        }
        return claim_gate_route_current_on(
            conn,
            &prior,
            route_binding,
            gate,
            authority.replacement.as_ref(),
        );
    }
    if task.status != TaskStatus::Held || task.held_reason.as_deref() != Some(CLAIM_WAIT) {
        return Ok(false);
    }
    let replacement = approved_replacement_on(conn, &task.task_id)?;
    claim_gate_route_current_on(conn, task, route_binding, gate, replacement.as_ref())
}

fn claim_gate_route_current_on(
    conn: &Connection,
    task: &core::api::TaskSummary,
    route: &AcceptedRouteBinding,
    gate: &ExecutorGate,
    replacement: Option<&ReplacementAuthority>,
) -> Result<bool> {
    Ok(
        replacement.map(|proof| &proof.view.id) == gate.replacement_gate_id.as_ref()
            && route_basis_on(conn, task, route, replacement.map(|proof| &proof.proposal))?
                .as_ref()
                == Some(&gate.basis)
            && replacement
                .map(|proof| replacement_current_on(conn, task, gate.view.workflow_rev, proof))
                .transpose()?
                .unwrap_or(true),
    )
}

pub(super) fn read_executor_gate_on(conn: &Connection, task: &str) -> Result<Option<ExecutorGate>> {
    let raw: Option<String> = db!(conn.query_row(
        "SELECT gate_wait FROM tasks WHERE id=?1 AND json_extract(gate_wait,'$.subject.kind') IN ('claim','replace_executor')",
        [task], |row| row.get(0),
    ).optional());
    raw.as_deref().map(decode_runtime_json).transpose()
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
        && input
            .qualification_binding
            .as_ref()
            .is_none_or(|binding| binding == &gate.qualification)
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
    let qualification = input
        .qualification_binding
        .clone()
        .ok_or_else(missing_route)?;
    let replacement = approved_replacement_on(tx, &task.task_id)?;
    let basis = route_basis_on(
        tx,
        task,
        route,
        replacement
            .as_ref()
            .map(|replacement| &replacement.proposal),
    )?
    .ok_or_else(missing_route)?;
    let gate = ExecutorGate {
        view: open_task_gate_on(
            tx,
            task,
            workflow_rev,
            TaskGateSubject::Claim {
                route_binding: route.clone(),
            },
        )?,
        basis,
        qualification,
        decision_id: None,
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
    super::super::coordination::sync_owner_wait_tx(
        tx,
        &format!("task-claim:{}", task.task_id),
        None,
        now,
    )?;
    task_gate_event(tx, &gate.view, "task.gate_opened", now)
}

pub(super) fn open_retained_claim_gate_tx(
    tx: &Transaction<'_>,
    task: &core::api::TaskSummary,
    scope: CommandScope,
    qualification: RouteQualificationBinding,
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
    let prior_authority = claim_authority_on(tx, &scope)?;
    let replacement = prior_authority
        .as_ref()
        .and_then(|authority| authority.replacement.clone());
    let basis = route_basis_on(
        tx,
        task,
        &route,
        replacement
            .as_ref()
            .map(|replacement| &replacement.proposal),
    )?
    .ok_or_else(missing_route)?;
    let gate = ExecutorGate {
        view: open_task_gate_on(
            tx,
            task,
            workflow_rev,
            TaskGateSubject::Claim {
                route_binding: route,
            },
        )?,
        basis,
        qualification,
        decision_id: None,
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
        "Claim Gate requires a current qualified executor route",
    )
}

pub(super) fn approved_claim_matches(gate: &ExecutorGate, input: &TaskClaimInput) -> Result<bool> {
    let TaskGateSubject::Claim { route_binding } = &gate.view.subject else {
        return Ok(false);
    };
    Ok(gate.view.state == TaskGateState::Approved
        && gate.decision_id.is_some()
        && input.qualification_binding.as_ref() == Some(&gate.qualification)
        && input
            .route_binding
            .as_ref()
            .map(AcceptedRouteBinding::scope)
            .transpose()?
            .as_ref()
            == Some(&route_binding.scope()?))
}
