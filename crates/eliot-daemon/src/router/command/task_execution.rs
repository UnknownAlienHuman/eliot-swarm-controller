//! Task admission, assignment to an Agent, review and publication.
use crate::router::{Principal, Router, patch_digest::task_review_input};
use crate::workspaces::WorkspaceManager;
use crate::{bus::Bus, common::now_ms};
use eliot_core::api::{
    ProjectRegistrationView, RouteDefinition, TaskAdoptRequest, TaskManagerStartRequest,
    TaskManagerStartResponse,
};
use eliot_core::{
    AcceptedRouteBinding, AttemptRole, AttemptStatus, ClaimBlocker, ClaimBlockerReason,
    CommandScope, Error, ErrorCode, Event, Result, SubmitCommand, TaskAttempt,
};
use eliot_store::{GitParkReason, TaskClaimCandidate, TaskClaimInput};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::path::Path;
use tokio::sync::{broadcast, watch};
use ulid::Ulid;

mod controller;

const TASK_INITIAL_INPUT: &str = "Read .swarm/task.md and carry out the task in this workspace. Keep the task file outside your changes. Use swarm_run with task.done or task.blocked. Supply rev and text; omit id (Swarm assigns the operation ID).";

type DispatchKey = (&'static str, String);
#[derive(Clone, PartialEq, Eq)]
enum TaskDispatch {
    Agent(CommandScope, AttemptStatus),
    Result(String, String),
    Analysis(String),
    Cleanup(CommandScope),
}
impl TaskDispatch {
    fn control(&self) -> bool {
        matches!(
            self,
            Self::Agent(_, AttemptStatus::Stopping | AttemptStatus::Lost)
        )
    }
    fn owns_runtime(&self) -> bool {
        matches!(self, Self::Agent(..))
    }
    fn key(&self) -> DispatchKey {
        let (kind, id) = match self {
            Self::Agent(scope, ..) => ("runtime", &scope.op_id),
            Self::Result(id, _) => ("result", id),
            Self::Analysis(id) => ("analysis", id),
            Self::Cleanup(scope) => ("cleanup", &scope.attempt_id),
        };
        (kind, id.clone())
    }

    // Readback targets the dispatched row even if a higher priority row
    // appeared during IO. Selection skips individual rows before LIMIT.
    fn select(
        store: &eliot_store::Store,
        task: &str,
        admit: bool,
        skipped: &[DispatchKey],
        only: Option<DispatchKey>,
    ) -> Result<Option<Self>> {
        let now = now_ms();
        let wants = |kind| only.as_ref().is_none_or(|key| key.0 == kind);
        let accept = |kind, id: &str| {
            only.as_ref().is_none_or(|key| key.1 == id)
                && !skipped.iter().any(|key| key.0 == kind && key.1 == id)
        };
        let agent = store
            .task_agent_work(task)?
            .filter(|(scope, _)| wants("runtime") && accept("runtime", &scope.op_id))
            .map(|(scope, status)| Self::Agent(scope, status));
        if agent.as_ref().is_some_and(Self::control) {
            return Ok(agent);
        }
        if admit {
            if wants("cleanup")
                && let Some(scope) = store.due_task_cleanup(task, |id| accept("cleanup", id))?
            {
                return Ok(Some(Self::Cleanup(scope)));
            }
            if agent.is_some() {
                return Ok(agent);
            }
            if wants("result")
                && let Some((id, state)) = store.task_result_dispatch(task, now)?
                && accept("result", &id)
            {
                return Ok(Some(Self::Result(id, state)));
            }
            if wants("analysis")
                && let Some(subject) = store.task_analysis_subject(task)?
                && accept("analysis", &subject.packet_digest)
            {
                return Ok(Some(Self::Analysis(subject.packet_digest)));
            }
        }
        Ok(None)
    }
}

impl Router {
    // Selection precedes routing. Keep the existing
    // mode fence through the actual claim, never through preparation.
    async fn task_claim_admission(&self) -> Option<crate::store_lock::StoreAdmission<'_>> {
        let admission = self.inner.store.admission().await;
        self.background_admission_open().then_some(admission)
    }

    async fn reconcile_task(
        &self,
        task_id: &str,
        admit: bool,
        skipped: Vec<DispatchKey>,
        bus: &Bus,
    ) -> Result<Option<TaskDispatch>> {
        use eliot_store::TaskControllerAction as Action;
        let claim = admit && self.background_admission_open();
        let task = task_id.to_owned();

        let action = self
            .read_snapshot(move |store| {
                if store.task_agent_work(&task)?.is_some() {
                    return Ok(None);
                }
                store.task_controller_action(&task, now_ms(), claim)
            })
            .await?;
        match action {
            Some(action @ (Action::Plan | Action::Replan | Action::Infra)) => {
                let mut store = self.inner.store.admission().await;
                let events = store.write(|s, now| match action {
                    Action::Plan => s.apply_drained_task_plan(task_id, now),
                    Action::Replan => s.replan_after_child_change(task_id, now),
                    Action::Infra => s.advance_task_infra_retry(task_id, now),
                    _ => unreachable!(),
                })?;
                bus.publish(&events);
            }
            Some(Action::FailedTurn) => {
                if let Some(mut store) = self.task_claim_admission().await {
                    bus.publish(&store.write(|s, now| s.recover_failed_task_turn(task_id, now))?);
                }
            }
            Some(Action::Provider) => {
                if self.inner.attention.provider_refusal.enabled
                    && let Some(mut store) = self.task_claim_admission().await
                {
                    bus.publish(&store.write(|s, now| s.continue_provider_task(task_id, now))?);
                }
            }
            Some(Action::Retained(intent)) => self.reconcile_retained_route(&intent).await?,
            Some(Action::Replace(task)) => self.reconcile_task_executor_replacement(task).await?,
            Some(Action::Claim(task)) => self.claim_ready_task(task).await?,
            Some(Action::Manager(task, owner)) => self.claim_task_manager(task, owner).await?,
            Some(Action::Aggregate(review)) => self.claim_task_aggregate_reviewer(*review).await?,
            Some(Action::Review) => self.claim_task_reviewer(task_id).await?,
            None => {}
        }
        // Selecting work is a projection. The dispatchers recheck admission
        // and custody on the writer before performing an effect.
        let task = task_id.to_owned();
        let dispatch = self
            .read_snapshot(move |store| TaskDispatch::select(store, &task, admit, &skipped, None))
            .await?;
        Ok(dispatch.filter(|work| {
            !matches!(work, TaskDispatch::Analysis(_)) || self.background_admission_open()
        }))
    }

    async fn claim_task_aggregate_reviewer(
        &self,
        candidate: eliot_store::TaskAggregateReview,
    ) -> Result<()> {
        self.ensure_disk_reserve_for_new_claim(&candidate.project_id)
            .await?;
        let choices = self
            .independent_task_routes(
                &candidate.project_id,
                &candidate.author_route,
                candidate.author_family.as_deref(),
            )
            .await?;

        let Some(mut store) = self.task_claim_admission().await else {
            return Ok(());
        };
        let events = store.write(|s, now| {
            s.admit_task_aggregate_reviewer(
                &candidate,
                &choices,
                &operation_id(),
                &operation_id(),
                now,
            )
        })?;
        self.publish_locked(&events);
        Ok(())
    }

    async fn claim_task_analyst(&self, task: &str) -> Result<()> {
        let admission = {
            let store = self.inner.store.readers().snapshot()?;
            let Some(subject) = store.task_analysis_subject(task)? else {
                return Ok(());
            };
            store.task_analysis_admission(&subject)?
        };
        let Some(admission) = admission else {
            return Ok(());
        };
        self.ensure_disk_reserve_for_new_claim(&admission.route.project_id)
            .await?;
        let choices = self
            .independent_task_routes(
                &admission.route.project_id,
                &admission.route.executor,
                admission.route.executor_family.as_deref(),
            )
            .await?;

        let Some(mut store) = self.task_claim_admission().await else {
            return Ok(());
        };
        let change = store.write(|s, now| {
            s.admit_task_analyst(
                &admission.route.subject,
                &choices,
                &operation_id(),
                &operation_id(),
                now,
            )
        })?;
        self.publish_locked(&change.events);
        Ok(())
    }

    async fn claim_task_reviewer(&self, task: &str) -> Result<()> {
        let admission = self
            .inner
            .store
            .read(|snapshot| snapshot.task_review_admission(task))?;
        let Some(admission) = admission else {
            return Ok(());
        };
        self.ensure_disk_reserve_for_new_claim(&admission.project_id)
            .await?;
        let choices = self
            .independent_task_routes(
                &admission.project_id,
                &admission.executor,
                admission.executor_family.as_deref(),
            )
            .await?;
        let (task, rev, r#gen) = admission.subject.coordinates();
        let scope = CommandScope {
            task: task.to_owned(),
            rev,
            r#gen,
            attempt_id: operation_id(),
            op_id: operation_id(),
        };

        let Some(mut store) = self.task_claim_admission().await else {
            return Ok(());
        };
        let events = store
            .write(|s, now| s.admit_task_reviewer(&scope, &admission.subject, &choices, now))?;
        self.publish_locked(&events);
        Ok(())
    }

    fn defer_task_reconcile(
        &self,
        task_id: &str,
        error: &Error,
        deferred: &mut HashSet<String>,
    ) -> Result<()> {
        if self.inner.store.last_write_faulted() {
            return Err(error.clone());
        }
        // A failed read cannot provide an exact operation to defer durably.
        // Leave its deadline in Store and skip it until the next rebuild.
        deferred.insert(task_id.to_owned());
        let mut diagnostic = error.clone();
        *diagnostic.message = format!("Task {task_id}: {}", error.message);
        crate::logging::record(
            &self.secret_policy_snapshot(),
            "task.reconcile_failed",
            &[],
            Some(&diagnostic),
        );
        Ok(())
    }

    async fn dispatch_task_agent(
        &self,
        scope: &CommandScope,
        status: AttemptStatus,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let store = &self.inner.store;
        let agent = store.read(|s| s.task_agent(&scope.attempt_id))?;
        if status == AttemptStatus::Running && agent.as_ref().is_some_and(|a| a.is_terminal()) {
            let events = store.admission().await.write(|s, now| {
                s.task_agent_exited(scope, self.inner.attention.agent_lost.enabled, now)
            })?;
            self.publish_locked(&events);
            return Ok(());
        }
        let stopping = matches!(status, AttemptStatus::Stopping | AttemptStatus::Lost);
        if stopping && store.read(|s| s.task_writer_stopped(&scope.attempt_id))? {
            self.inner
                .workspaces
                .capture_stopped_task(scope, shutdown)
                .await?;
            let events = store
                .admission()
                .await
                .write(|s, now| s.finish_task_agent(scope, now))?;
            self.publish_locked(&events);
            return Ok(());
        }
        let (verb, args) = if stopping {
            ("stop", json!({}))
        } else {
            let (attempt, project, kind, mut card, continuation) = {
                let s = store.readers().snapshot()?;
                let (task, definition) = s.task_definition(&scope.task)?;
                s.require_task_adoption_project(scope)?;
                let Some(attempt) = s.task_execution_projection(&scope.task)?.0 else {
                    return Ok(());
                };
                scope.validate_for(&attempt)?;
                let project = s
                    .get_project_registration("owner", &definition.project_id)?
                    .ok_or_else(|| {
                        Error::new(ErrorCode::NotFound, "Task project is unavailable")
                    })?;
                let history = s.task_request_history(&scope.task, task.rev)?;
                let card = crate::work_truth::render_task_definition(
                    &scope.task,
                    scope.rev,
                    &definition,
                    history.as_ref(),
                    &self.secret_policy_snapshot(),
                )?;
                (
                    attempt,
                    project,
                    definition.kind,
                    card,
                    s.task_start_text(&scope.attempt_id)?
                        .map(|mut text| {
                            text.push_str(&crate::work_truth::render_task_input_context(
                                scope,
                                &definition,
                                history.as_ref(),
                                s.task_result(&scope.task)?.as_ref(),
                                &self.secret_policy_snapshot(),
                            )?);
                            Ok::<_, Error>(text)
                        })
                        .transpose()?,
                )
            };
            let (workspace, handoff) = self
                .inner
                .workspaces
                .prepare_task_workspace(scope, &attempt, &project, kind, &mut card, shutdown)
                .await?;
            let initial_input = if let Some(continuation) = continuation {
                continuation
            } else if attempt.role == AttemptRole::Reviewer {
                task_review_input(&self.inner.store, &self.inner.secrets, &workspace, scope).await?
            } else if attempt.role == AttemptRole::Manager {
                let context = self
                    .inner
                    .store
                    .read(|snapshot| snapshot.task_manager_plan_context(scope))?;
                crate::work_truth::check_record(&context, &self.secret_policy_snapshot())?;
                format!(
                    "First read each file listed in definition.required_sources and docs/swarm/ARCHITECTURE.md (if present) in full, using a separate Read, cat or Get-Content -Raw call per file. \
                 Plan from the original request and goal below without editing project files. \
                 Use swarm_run with task.plan for the full next set of children. Omit id (Swarm assigns it). \
                 Use task_id {}, rev {}, gen {}, and attempt_id {}. \
                 Set each child's criteria to the parent IDs it covers (e.g. [\"C1\"]); put full criteria in definition. Report children need review=true for automatic acceptance. \
                 Answer each child question by retaining its task_id and expected_rev with a revised full definition: widen scope within the goal, correct criteria or put the answer in constraints. \
                 Retain working siblings without a definition. Only for an architecture change, login or extra spending, submit task.blocked instead with rev, one question and your proposal for the Owner Inbox; end the turn. \
                 If owner_resumed_after contains a question, the Owner resumed after it. Do not ask it again. Revise the child's definition so it can recheck the blocker and continue. \
                 If rev differs from planned_rev, reassess coverage and retain the child only at its current rev. \
                 After an accepted_pending receipt, your plan is queued for application after this Attempt stops. \
                 Use the committed child outcomes and rejection findings below when updating a plan.\n\n{context}",
                    scope.task,
                    scope.rev,
                    scope.r#gen,
                    scope.attempt_id,
                    context = eliot_core::fence_untrusted_text(&context.to_string()),
                )
            } else if attempt.role == AttemptRole::Analyst {
                let (subject, evidence) = self
                    .inner
                    .store
                    .read(|snapshot| snapshot.task_analysis_packet(scope))?;
                let mut subject = json!(subject);
                subject["kind"] = json!("analysis");
                let packet = json!({"subject":subject,"evidence":evidence});
                crate::work_truth::check_record(&packet, &self.secret_policy_snapshot())?;
                format!(
                    "Read .swarm/task.md. Analyze why the executor stalled, and propose a concrete next step. This is an analysis assignment. The Task Workspace and required checks use its frozen base; do not advise merging or rebasing onto newer main unless the packet records an integration rework with a required publication base. Submit task.verdict with kind=analysis, this exact subject, and your decision and evidence.\n\n{packet}"
                )
            } else {
                let policy = self.secret_policy_snapshot();
                let context =
                    store.read(|s| s.executor_handoff(scope, handoff.as_ref(), &policy))?;
                let report = if kind == eliot_core::api::TaskKind::Report {
                    " Submit the full report in task.done text."
                } else {
                    ""
                };
                format!("{TASK_INITIAL_INPUT}{report}{context}")
            };
            if self
                .secret_policy_snapshot()
                .contains_native_secret(&initial_input)
            {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "Task input contains a credential",
                ));
            }
            if status == AttemptStatus::Running {
                (
                    if agent.as_ref().is_some_and(|a| a.active_turn.is_some()) {
                        "steer"
                    } else {
                        "send"
                    },
                    json!({"text":initial_input}),
                )
            } else if agent.is_some() {
                ("resume", json!({"text":initial_input}))
            } else {
                let binding = &attempt.route_binding;
                let initial_input = format!(
                    "{initial_input}\nTask permissions are fixed; interactive requests are refused. Use an allowed tool or report the blocker."
                );
                let profile = self.task_process_profile(binding).await?;
                let profile = self.resolve_task_profile(binding, profile).await?;
                let architecture = attempt.role.requires_reading()
                    && Path::new(&workspace)
                        .join(eliot_core::api::TaskDefinition::ARCHITECTURE)
                        .is_file();
                (
                    "launch",
                    json!({
                        "project":project.checkout,"registered_project":project.id,"workspace":workspace,
                        "task_architecture":architecture, "profile":binding.process_profile_id,
                        "harness":binding.harness,"profile_snapshot":profile,"text":initial_input
                    }),
                )
            }
        };
        let request = SubmitCommand {
            id: operation_id(),
            verb: verb.into(),
            args,
            target: agent.as_ref().map(|a| a.id.clone()),
            expected_generation: agent.as_ref().map(|a| a.generation),
            expected_turn_id: None,
            selector: None,
            request_id: None,
            trusted_review_labels: None,
        };
        let admission = store
            .admission()
            .await
            .write(|s, now| s.submit_task_agent(scope, request, now))?;
        self.publish_locked(&admission.events);
        self.schedule_admission(&admission);
        Ok(())
    }

    pub(in crate::router) async fn task_process_profile(
        &self,
        binding: &AcceptedRouteBinding,
    ) -> Result<Value> {
        let mut profile =
            self.route_profile_snapshot(&binding.harness, &binding.process_profile_id)?;
        if !binding.matches_profile(&profile)? {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task process profile changed after admission",
            ));
        }
        if self
            .secret_policy_snapshot()
            .contains_payload_secret(&profile)
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task profile contains a credential",
            ));
        }
        self.freeze_launch_executable(
            &binding.process_profile_id,
            &binding.harness,
            &mut profile,
            std::time::Instant::now() + crate::adhoc::discovery_budget(),
        )
        .await
        .map_err(|error| error.with_code(ErrorCode::NativeSpawnRefused))?;
        profile[AcceptedRouteBinding::SNAPSHOT_FIELD] = json!(binding);
        self.capture_launch_inputs(profile)
    }

    pub(in crate::router) async fn resolve_task_profile(
        &self,
        binding: &AcceptedRouteBinding,
        mut profile: Value,
    ) -> Result<Value> {
        if profile["model"].as_str() != Some(&binding.model) {
            let selection = eliot_core::api::LaunchCommandArgs {
                model: Some(binding.model.clone()),
                ..Default::default()
            };
            // Ad-hoc and native-only profiles have no named selector surface.
            // Their adapter verifies the pair against its own session catalogue.
            if binding.process_profile_id == crate::adhoc::adhoc_profile_name(&binding.harness)
                || matches!(
                    eliot_core::api::harness::ProfileCapabilities::of(&binding.harness)
                        .launch_model_scope,
                    eliot_core::api::harness::LaunchModelScope::Unsupported
                )
            {
                selection.freeze_saved_selectors(&mut profile);
            } else {
                self.resolve_launch_selection(
                    &binding.harness,
                    &binding.process_profile_id,
                    &mut profile,
                    &selection,
                    std::time::Instant::now() + crate::adhoc::discovery_budget(),
                )
                .await?;
            }
        }
        Ok(profile)
    }

    async fn claim_ready_task(&self, task: TaskClaimCandidate) -> Result<()> {
        let input = self
            .task_claim_input(&task, Some(AttemptRole::Executor))
            .await?;
        self.prepare_task_routing().await?;
        let Some(mut store) = self.task_claim_admission().await else {
            return Ok(());
        };
        let change = store.write(|s, now| s.claim_task(&input, now))?;
        self.publish_locked(&change.events);
        if change
            .events
            .iter()
            .any(|e| e.kind == "task.claim_blocked" && e.data["reason"] == "definition")
            && let Some(parent) = self
                .inner
                .store
                .read(|s| s.task_aggregate_parent_for_child(&task.task_id))?
        {
            self.publish_locked(&store.write(|s, now| s.replan_after_child_change(&parent, now))?);
        }
        Ok(())
    }

    pub(in crate::router) async fn prepare_external_task_adoption(
        &self,
        request: &TaskAdoptRequest,
    ) -> Result<(ProjectRegistrationView, TaskClaimInput)> {
        let project_id = &request.definition.project_id;
        self.prepare_task_routing().await?;
        let (project, routes_rev, route) = {
            let store = self.inner.store.readers().snapshot()?;
            let project = store
                .get_project_registration("owner", project_id)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "The selected Project is not registered",
                    )
                })?;
            if request.definition.kind == eliot_core::api::TaskKind::Change {
                project.require_task_publication_origin()?;
            }
            let (revision, route) = store
                .select_initial_task_executor_route(&request.definition)?
                .filter(|(_, route)| route.id == request.route_id)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ScopeMismatch,
                        "The adoption route must be the selected Project executor route",
                    )
                })?;
            (project, revision, route)
        };
        if !eliot_core::api::HarnessCapabilities::of(&route.harness).task_external_adoption
            || !route.has_task_model()
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "External Task adoption requires a supported local harness route",
            ));
        }
        self.ensure_disk_reserve_for_new_claim(project_id).await?;
        crate::project_registration::verify_project_registration(&project).await?;
        let binding = self.task_route_binding(&route, routes_rev)?;
        let profile = self.task_process_profile(&binding).await?;
        crate::config::build_verified_process_environment(
            self.inner.stand_store_root.as_deref(),
            &binding.harness,
            &profile,
        )?;
        let profile = self.resolve_task_profile(&binding, profile).await?;
        crate::proxy::check_profile_ready(&profile).await?;
        Ok((
            project,
            TaskClaimInput {
                task_id: request.id.clone(),
                expected_rev: 1,
                op_id: operation_id(),
                attempt_id: operation_id(),
                route_binding: Some(binding),
                external_blockers: Vec::new(),
            },
        ))
    }

    async fn reconcile_retained_route(
        &self,
        (scope, attempt): &(CommandScope, TaskAttempt),
    ) -> Result<()> {
        let binding = &attempt.route_binding;
        let route = self
            .inner
            .store
            .read(|s| s.selected_route(&binding.route_id))?;
        if !self.task_route_matches(&route, binding)? {
            return Ok(());
        }
        let Some(mut store) = self.task_claim_admission().await else {
            return Ok(());
        };
        self.publish_locked(&store.write(|s, now| s.continue_task_retained_route(scope, now))?);
        Ok(())
    }

    async fn reconcile_task_executor_replacement(&self, task: TaskClaimCandidate) -> Result<()> {
        let refusal = self
            .inner
            .store
            .read(|snapshot| snapshot.task_cyber_policy_refusal(&task.task_id))?;
        let (input, events) = {
            let input = self
                .task_claim_input(&task, Some(AttemptRole::Executor))
                .await?;
            self.prepare_task_routing().await?;
            let Some(mut store) = self.task_claim_admission().await else {
                return Ok(());
            };
            let events = store.write(|s, now| s.reconcile_task_replacement(&input, now))?;
            (input, events)
        };
        self.publish_locked(&events);
        if let (Some(refusal), Some(route)) = (refusal, &input.route_binding)
            && events
                .iter()
                .any(|event| event.kind == "task.gate_auto_approved")
        {
            let message = format!(
                "Task {} Attempt {} on route {}: the provider refused turn {} with its structured cyber_policy refusal (\"{}\"). Swarm replaced the executor on route {} with the Task handoff. A refusal there is final.",
                refusal.task_id,
                refusal.attempt_id,
                refusal.route_id,
                refusal.turn_id,
                refusal.message.as_deref().unwrap_or("no message"),
                route.route_id,
            );
            self.notify_cyber_policy_reroute(
                &json!(["task", refusal.task_id, refusal.seq]),
                refusal.ts,
                &message,
            )
            .await?;
        }
        Ok(())
    }

    /// Keep only the refused route's cyber-verified fallbacks while a Task
    /// waits on a cyber-policy refusal; a final refusal keeps none.
    async fn cyber_policy_routes(
        &self,
        task: &str,
        mut routes: Vec<(i64, RouteDefinition)>,
    ) -> Result<Vec<(i64, RouteDefinition)>> {
        let key = task.to_owned();
        let Some(refusal) = self
            .read_snapshot(move |store| store.task_cyber_policy_refusal(&key))
            .await?
        else {
            return Ok(routes);
        };
        if refusal.r#final {
            return Ok(Vec::new());
        }
        let eligible = self.cyber_policy_fallbacks(&refusal.route_id)?;
        routes.retain(|(_, route)| eligible.iter().any(|allowed| allowed.id == route.id));
        Ok(routes)
    }

    async fn claim_task_manager(&self, task: TaskClaimCandidate, needs_owner: bool) -> Result<()> {
        let request = TaskManagerStartRequest {
            id: operation_id(),
            task_id: task.task_id.clone(),
            expected_rev: task.rev,
        };
        self.submit_task_manager(None, &request, &task, needs_owner)
            .await?;
        Ok(())
    }

    pub(in crate::router) async fn admit_task_manager(
        &self,
        principal: &Principal,
        request: &TaskManagerStartRequest,
    ) -> Result<TaskManagerStartResponse> {
        request.validate()?;
        let caller = principal.admission_caller();
        let (task, needs_owner) = {
            let mut store = self.inner.store.admission().await;
            let mut replay = None;
            let ready = store.authorized(&caller, |s, name| {
                replay = s.task_manager_start_receipt(name, request)?;
                if replay.is_some() {
                    return Ok(None);
                }
                s.ready_task_manager(&request.task_id, Some(name))
            })?;
            if let Some(receipt) = replay {
                return Ok(receipt);
            }
            ready
        }
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Conflict,
                "Task already has a manager or pending plan, or cannot start planning",
            )
        })?;
        if task.rev != request.expected_rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task revision changed before manager admission",
            ));
        }
        self.submit_task_manager(Some(principal), request, &task, needs_owner)
            .await
    }

    async fn submit_task_manager(
        &self,
        principal: Option<&Principal>,
        request: &TaskManagerStartRequest,
        task: &TaskClaimCandidate,
        needs_owner: bool,
    ) -> Result<TaskManagerStartResponse> {
        let caller = principal.map(Principal::admission_caller);
        let input = self
            .task_claim_input(task, (!needs_owner).then_some(AttemptRole::Manager))
            .await?;
        let mut store = self
            .task_claim_admission()
            .await
            .ok_or_else(|| Error::new(ErrorCode::Unavailable, "Daemon is shutting down"))?;
        let change = match caller {
            Some(caller) => store.authorized(&caller, |s, name| {
                s.admit_task_manager(Some(name), request, &input, now_ms())
            }),
            None => store.write(|s, now| s.admit_task_manager(None, request, &input, now)),
        }?;
        self.publish_locked(&change.events);
        Ok(change.value)
    }

    // Select the first project-allowed route that is currently available.
    async fn task_claim_input(
        &self,
        task: &TaskClaimCandidate,
        role: Option<AttemptRole>,
    ) -> Result<TaskClaimInput> {
        let mut input = TaskClaimInput {
            task_id: task.task_id.clone(),
            expected_rev: task.rev,
            op_id: operation_id(),
            attempt_id: operation_id(),
            route_binding: None,
            external_blockers: Vec::new(),
        };
        let Some(role) = role else {
            return Ok(input);
        };
        if let Some(detail) = self.project_disk_reserve_blocker(&task.project_id).await? {
            input.external_blockers.push(ClaimBlocker {
                reason: ClaimBlockerReason::DiskReserve,
                blocking_ids: Vec::new(),
                retry_at_ms: Some(now_ms().saturating_add(30_000)),
                detail: Some(detail),
            });
            return Ok(input);
        }
        self.prepare_task_routing().await?;
        let routes = {
            let store = self.inner.store.readers().snapshot()?;
            if role == AttemptRole::Manager {
                store.select_task_manager_routes(&task.task_id, &task.project_id)
            } else {
                store.select_task_executor_routes(&task.task_id, &task.project_id)
            }
        };
        let routes = match routes {
            Ok(routes) if role == AttemptRole::Executor => {
                self.cyber_policy_routes(&task.task_id, routes).await
            }
            routes => routes,
        };
        match routes {
            Ok(routes) if routes.is_empty() => {
                let mut store = self.inner.store.admission().await;
                let events =
                    store.write(|s, now| s.activate_task_provider_wait(&task.task_id, now))?;
                self.publish_locked(&events);
                input.external_blockers.push(ClaimBlocker {
                        reason: ClaimBlockerReason::Definition,
                        blocking_ids: vec![task.project_id.clone()],
                        retry_at_ms: None,
                        detail: Some(if role == AttemptRole::Executor {
                            "Check the Task class in Settings > Routing. Add a Project-allowed profile with a matching Task route, concrete model and account. Provider replacements need a later profile in the same class.".into()
                        } else {
                            "No model is available to plan this work. Choose a model for this project in Settings > Routing.".into()
                        }),
                    });
            }
            Ok(routes) => {
                let mut route_errors = Vec::new();
                for (revision, route) in routes {
                    let binding = match self.task_candidate_binding(&route, revision).await {
                        Ok(binding) => binding,
                        Err(error) => {
                            route_errors.push(self.task_claim_route_error(route.id, &error));
                            continue;
                        }
                    };
                    if let Some(blocker) = self
                        .inner
                        .store
                        .read(|store| store.task_route_blocker(&binding))?
                    {
                        route_errors.push(blocker);
                        continue;
                    }
                    if role == AttemptRole::Executor {
                        input.external_blockers = route_errors
                            .into_iter()
                            .filter(|error| error.reason == ClaimBlockerReason::Definition)
                            .collect();
                    }
                    input.route_binding = Some(binding);
                    return Ok(input);
                }
                input.external_blockers = route_errors;
                let mut store = self.inner.store.admission().await;
                let events =
                    store.write(|s, now| s.activate_task_provider_wait(&task.task_id, now))?;
                self.publish_locked(&events);
            }
            Err(error) => input
                .external_blockers
                .push(self.task_claim_route_error(task.project_id.clone(), &error)),
        }
        Ok(input)
    }

    async fn ensure_disk_reserve_for_new_claim(&self, project_id: &str) -> Result<()> {
        match self.project_disk_reserve_blocker(project_id).await? {
            Some(detail) => Err(Error::new(ErrorCode::InsufficientDiskSpace, detail)),
            None => Ok(()),
        }
    }

    async fn project_disk_reserve_blocker(&self, project_id: &str) -> Result<Option<String>> {
        // Sample the checkout accepted by the Store. Admission still validates
        // the Task binding and dispatch rechecks the actual launch volume.
        let project_id = project_id.to_owned();
        let project = self
            .read_snapshot(move |store| store.get_project_registration("owner", &project_id))
            .await?;
        self.disk_reserve_blocker(project.as_ref().map(|project| Path::new(&project.checkout)))
            .await
    }

    fn task_claim_route_error(&self, id: String, error: &Error) -> ClaimBlocker {
        if let Some(wait) = error.launch_wait() {
            return ClaimBlocker {
                reason: ClaimBlockerReason::Hold,
                blocking_ids: vec![id],
                retry_at_ms: wait.retry_at,
                detail: Some(error.message.to_string()),
            };
        }
        let error = error.clone().sanitized(&self.secret_policy_snapshot());
        let detail = format!("{}: {}", error.code, error.message);
        // Recheck even a broken profile: its program can return without a settings edit.
        ClaimBlocker {
            reason: if error.code.is_transient() || error.code == ErrorCode::Conflict {
                ClaimBlockerReason::Hold
            } else {
                ClaimBlockerReason::Definition
            },
            blocking_ids: vec![id],
            retry_at_ms: Some(now_ms().saturating_add(5_000)),
            detail: Some(eliot_core::api::truncate_bytes(&detail, 512).0.to_owned()),
        }
    }

    pub(in crate::router) fn task_route_binding(
        &self,
        route: &RouteDefinition,
        routes_rev: i64,
    ) -> Result<AcceptedRouteBinding> {
        let (revision, _) = self.task_route_profile(route, None)?;
        Ok(route.binding(routes_rev, revision))
    }

    pub(in crate::router) async fn task_candidate_binding(
        &self,
        route: &RouteDefinition,
        routes_rev: i64,
    ) -> Result<AcceptedRouteBinding> {
        let (revision, mut profile) = self.task_route_profile(route, None)?;
        profile["model"] = json!(route.model);
        if let Some(error) = self
            .quota_reserve_wait(
                route.process_profile_id(),
                &profile,
                std::time::Instant::now() + crate::adhoc::discovery_budget(),
            )
            .await
        {
            return Err(error);
        }
        crate::adhoc::resolve_profile_command(
            route.process_profile_id(),
            &route.harness,
            profile["cmd"].as_str(),
        )
        .await?;
        Ok(route.binding(routes_rev, revision))
    }

    fn task_route_matches(
        &self,
        route: &RouteDefinition,
        binding: &AcceptedRouteBinding,
    ) -> Result<bool> {
        if !route.matches_binding(binding) {
            return Ok(false);
        }
        let (revision, _) = self.task_route_profile(route, Some(&binding.process_profile_rev))?;
        Ok(revision == binding.process_profile_rev)
    }

    pub(in crate::router) fn task_route_profile(
        &self,
        route: &RouteDefinition,
        previous: Option<&str>,
    ) -> Result<(String, Value)> {
        let snapshot = self.route_profile_snapshot(&route.harness, route.process_profile_id())?;
        if snapshot["harness"].as_str() != Some(route.harness.as_str()) {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task profile and route name different harnesses",
            ));
        }
        let revision = eliot_core::api::process_profile_revision(&snapshot, previous)?;
        Ok((revision, snapshot))
    }
}

fn task_event_key(event: &Event) -> Option<&str> {
    if event.agent.is_some() && event.kind.starts_with("turn.") {
        return event.data["task_id"].as_str();
    }
    if event.agent.is_none() && event.kind == "turn.completed" {
        return event.data.pointer("/scope/task").and_then(Value::as_str);
    }
    if !(event.kind.starts_with("task.")
        || event.kind.starts_with("attempt.")
        || event.kind.starts_with("custody."))
    {
        return None;
    }
    event
        .data
        .get("task_id")
        .or_else(|| event.data.pointer("/scope/task"))
        .or_else(|| event.data.pointer("/start/task"))
        .and_then(Value::as_str)
}

fn operation_id() -> String {
    Ulid::generate().to_string()
}

fn transient_admission_change(error: &Error) -> bool {
    matches!(
        error.code,
        ErrorCode::Conflict
            | ErrorCode::StaleRevision
            | ErrorCode::StaleGeneration
            | ErrorCode::Busy
    )
}
