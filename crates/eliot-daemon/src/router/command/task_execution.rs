//! Reconciles Task wakes against Store and dispatches committed Attempt intents.

use crate::router::plugin_host::{
    TaskAttemptRuntime, TaskRuntimeError, TaskRuntimeReceipt, TaskRuntimeState,
};
use crate::router::{Principal, Router, patch_digest::task_review_input};
use crate::rpc_latency::StoreChecks as _;
use crate::workspaces::WorkspaceManager;
use crate::{bus::Bus, common::now_ms};
use eliot_core::api::{
    ProjectRegistrationView, RouteDefinition, RouteQualificationBinding, RouteQualificationStatus,
    RouteQualifyRequest, TaskAdoptRequest, TaskManagerStartRequest, TaskManagerStartResponse,
    TaskStatus,
};
use eliot_core::{
    AcceptedRouteBinding, AttemptRole, AttemptStatus, ClaimBlocker, ClaimBlockerReason,
    CommandScope, Error, ErrorCode, Event, FailureOrigin, NativeWorkEvidence,
    ProviderRestrictionKind, Result, RuntimeDeadlines, TaskNativeSession,
    TaskRevisionChangedParams, TaskRouteWait,
};
use eliot_plugin::sync::LockExt as _;
use eliot_store::{
    GitParkReason, TaskAnalysisRoute, TaskClaimCandidate, TaskClaimInput, TaskDetectorSteer,
    TaskDispatchState, TaskIntentKind, TaskIntentWork, TaskLaunchRefusal, TaskRuntimeIntent,
    TaskStopProof,
};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::Ordering;
use tokio::sync::{broadcast, watch};
use ulid::Ulid;

mod cloud;
mod controller;

const TASK_INITIAL_INPUT: &str = "Read .swarm/task.md and carry out the task in this workspace. Keep the task file outside your changes.";

struct TaskStartInputs {
    qualification: RouteQualificationBinding,
    project: ProjectRegistrationView,
    task_md: String,
    resume_session: Option<TaskNativeSession>,
    retained_profile: Option<Value>,
}

struct TaskStartInputError {
    error: Box<Error>,
    route_wait: Option<TaskRouteWait>,
}

impl From<Error> for TaskStartInputError {
    fn from(error: Error) -> Self {
        Self {
            error: Box::new(error),
            route_wait: None,
        }
    }
}

type DispatchKey = (&'static str, String);

#[derive(Clone, PartialEq, Eq)]
enum TaskDispatch {
    Runtime(CommandScope, bool, TaskIntentKind, TaskDispatchState),
    CloudPoll(CommandScope, eliot_store::RemoteProviderStateClass, i64),
    Result(String, String),
    Analysis(String),
    Cleanup(CommandScope, String, Option<String>),
    InfraProbe(CommandScope),
    Steer(TaskDetectorSteer),
}

impl TaskDispatch {
    fn control(&self) -> bool {
        matches!(
            self,
            Self::Runtime(_, true, ..) | Self::CloudPoll(..) | Self::Steer(_)
        )
    }

    fn owns_runtime(&self) -> bool {
        // Serialize Runtime operations for a Task independently of its checks or cleanup.
        self.control() || matches!(self, Self::Runtime(..))
    }

    fn key(&self) -> DispatchKey {
        let (kind, id) = match self {
            Self::Runtime(scope, ..) => ("runtime", &scope.op_id),
            Self::CloudPoll(scope, ..) => ("cloud_poll", &scope.op_id),
            Self::Result(id, _) => ("result", id),
            Self::Analysis(id) => ("analysis", id),
            Self::Cleanup(_, id, _) => ("cleanup", id),
            Self::InfraProbe(scope) => ("infra_probe", &scope.op_id),
            Self::Steer(steer) => ("steer", &steer.op_id),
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
        cleanup_root: &str,
    ) -> Result<Option<Self>> {
        let now = now_ms();
        let wants = |kind| only.as_ref().is_none_or(|key| key.0 == kind);
        let accept = |kind, id: &str| {
            only.as_ref().is_none_or(|key| key.1 == id)
                && !skipped.iter().any(|key| key.0 == kind && key.1 == id)
        };
        let mut intent = None;
        if wants("runtime") {
            intent = store
                .task_runtime_dispatch(task, now, |id| accept("runtime", id))?
                .map(|(scope, control, kind, state)| Self::Runtime(scope, control, kind, state));
            if intent.as_ref().is_some_and(Self::control) {
                return Ok(intent);
            }
        }
        if wants("cloud_poll")
            && let Some(runtime) =
                store.next_remote_task_runtime(task, now, |id| accept("cloud_poll", id))?
        {
            return Ok(Some(Self::CloudPoll(
                runtime.scope,
                runtime.state_class,
                runtime.poll_cursor,
            )));
        }
        if admit {
            if wants("cleanup")
                && let Some((scope, id, phase)) =
                    store.due_task_cleanup(task, now, cleanup_root, |id| accept("cleanup", id))?
            {
                return Ok(Some(Self::Cleanup(scope, id, phase)));
            }
            if intent.is_some() {
                return Ok(intent);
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
        if wants("steer")
            && let Some(steer) =
                store.next_task_detector_steer(task, now, |id| accept("steer", id))?
        {
            return Ok(Some(Self::Steer(steer)));
        }
        if admit
            && wants("infra_probe")
            && let Some(probe) = store.due_task_infra_probe(task, now)?
            && accept("infra_probe", &probe.scope.op_id)
        {
            return Ok(Some(Self::InfraProbe(probe.scope)));
        }
        Ok(None)
    }
}

impl Router {
    async fn reconcile_task(
        &self,
        task_id: &str,
        admit: bool,
        skipped: Vec<DispatchKey>,
        bus: &Bus,
    ) -> Result<Option<TaskDispatch>> {
        use eliot_store::TaskControllerAction as Action;
        let task = task_id.to_owned();
        let suppressed = skipped.clone();
        let journal_failed = self
            .inner
            .store
            .task_control_journal
            .failed
            .load(Ordering::Relaxed);
        let (control, action) = self
            .read_snapshot(move |store| {
                let now = now_ms();
                let control = store
                    .task_runtime_dispatch(&task, now, |id| {
                        !suppressed
                            .iter()
                            .any(|key| key.0 == "runtime" && key.1 == id)
                    })?
                    .filter(|(_, control, ..)| *control);
                if store.pending_task_control(None)?.is_some() {
                    if journal_failed
                        && let Some((scope, ..)) = &control
                        && emergency_task_stop(store, scope)?.is_some()
                    {
                        return Ok((control, None));
                    }
                    return Err(Error::new(
                        ErrorCode::Unavailable,
                        "Task control journal acknowledgement is pending",
                    ));
                }
                let action = if control.is_none() {
                    store.task_controller_action(&task, now, admit)?
                } else {
                    None
                };
                Ok((control, action))
            })
            .await?;
        if let Some((scope, _, kind, state)) = control {
            return Ok(Some(TaskDispatch::Runtime(scope, true, kind, state)));
        } else {
            match action {
                Some(
                    action @ (Action::Plan | Action::Replan | Action::Infra | Action::AuxReport),
                ) => {
                    let mut store = self.inner.store.admission().await;
                    store.ensure_task_control_durable()?;
                    let events = match action {
                        Action::Plan => store.apply_drained_task_plan(task_id, now_ms())?,
                        Action::Replan => {
                            store.replan_after_child_cancellation(task_id, now_ms())?
                        }
                        Action::Infra => store.advance_task_infra_retry(task_id, now_ms())?,
                        Action::AuxReport => store.settle_pending_aux_report(task_id, now_ms())?,
                        _ => unreachable!(),
                    };
                    bus.publish(&events);
                }
                Some(Action::Retained(intent)) => self.reconcile_retained_route(&intent).await?,
                Some(Action::Replace(task)) => {
                    self.reconcile_task_executor_replacement(task).await?
                }
                Some(Action::Claim(task)) => self.claim_ready_task(task).await?,
                Some(Action::Manager(task, owner)) => self.claim_task_manager(task, owner).await?,
                Some(Action::Aggregate(review)) => {
                    self.claim_task_aggregate_reviewer(*review).await?
                }
                Some(Action::Review) => self.claim_task_reviewer(task_id).await?,
                None => {}
            }
        }
        // Selecting work is a projection. The dispatchers recheck admission
        // and custody on the writer before performing an effect.
        let task = task_id.to_owned();
        let cleanup_root = crate::workspaces::task_cleanup_root_key(&self.inner.data_root);
        self.read_snapshot(move |store| TaskDispatch::select(store, &task, admit, &skipped, None, &cleanup_root))
            .await
    }

    async fn claim_task_aggregate_reviewer(
        &self,
        candidate: eliot_store::TaskAggregateReview,
    ) -> Result<()> {
        self.ensure_disk_reserve_for_new_claim(&candidate.project_id)
            .await?;
        let choices = self
            .qualified_independent_task_routes(
                &candidate.project_id,
                &candidate.author_route,
                candidate.author_family.as_deref(),
            )
            .await?
            .into_iter()
            .map(|route| TaskAnalysisRoute {
                binding: route.binding,
                qualification: route.qualification,
                independence: route.independence,
            })
            .collect::<Vec<_>>();

        match self
            .inner
            .store
            .admit_task_aggregate_reviewer(&candidate, &choices, &operation_id(), &operation_id())
            .await
        {
            Ok(events) => self.publish_locked(&events),
            Err(error) if transient_admission_change(&error) => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn claim_task_analyst(&self, task: &str, shutdown: watch::Receiver<bool>) -> Result<()> {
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
        let scope = CommandScope {
            op_id: operation_id(),
            ..admission.scan_scope
        };
        let (tree, tip) = if let Some(range) = admission.frozen_range {
            range
        } else {
            let frozen = self
                .inner
                .workspaces
                .inspect_task_workspace_result(
                    &admission.source_scope,
                    admission.source_role,
                    &admission.workspace,
                    false,
                    None,
                )
                .await?;
            (frozen.tree, frozen.commit)
        };
        // The analyst gets a separate Workspace and the retained stop packet.
        // Uncommitted executor content is outside this input.
        let Some(scan) = self
            .ensure_task_secret_scan(&scope, &admission.workspace, &tree, &tip, shutdown)
            .await?
        else {
            return Ok(());
        };
        let choices = self
            .task_independent_route_choices(
                &admission.route.project_id,
                &admission.route.executor,
                admission.route.executor_family.as_deref(),
            )
            .await?;

        let result = self
            .inner
            .store
            .admit_task_analyst(
                &admission.route.subject,
                &scan,
                &choices,
                &operation_id(),
                &operation_id(),
            )
            .await;
        match result {
            Ok(change) => self.publish_locked(&change.events),
            Err(error) if transient_admission_change(&error) => {}
            Err(error) => return Err(error),
        }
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
            .task_independent_route_choices(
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

        match self
            .inner
            .store
            .admit_task_reviewer(&scope, &admission.subject, &choices)
            .await
        {
            Ok(events) => self.publish_locked(&events),
            Err(error) if transient_admission_change(&error) => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn task_independent_route_choices(
        &self,
        project: &str,
        author: &AcceptedRouteBinding,
        family: Option<&str>,
    ) -> Result<Vec<TaskAnalysisRoute>> {
        Ok(self
            .qualified_independent_task_routes(project, author, family)
            .await?
            .into_iter()
            .map(|candidate| TaskAnalysisRoute {
                binding: candidate.binding,
                qualification: candidate.qualification,
                independence: candidate.independence,
            })
            .collect())
    }

    async fn task_steer_disk_blocker(&self, steer: &TaskDetectorSteer) -> Result<Option<String>> {
        if steer.state != TaskDispatchState::Planned {
            return Ok(None);
        }
        let (_, definition) = self
            .inner
            .store
            .read(|snapshot| snapshot.task_definition(&steer.scope.task))?;
        self.project_disk_reserve_blocker(&definition.project_id)
            .await
    }

    async fn defer_task_reconcile(
        &self,
        task_id: &str,
        error: &Error,
        deferred: &mut HashSet<String>,
    ) -> Result<()> {
        let store = self.inner.store.admission().await;
        if store.is_write_faulted() {
            return Err(error.clone());
        }
        store.ensure_committed_reads()?;
        drop(store);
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

    async fn recover_task_start(
        &self,
        scope: &CommandScope,
        adopt: bool,
        exited: Option<&eliot_core::ProcessIdentity>,
    ) -> Result<()> {
        let intent = {
            let store = self.inner.store.admission().await;
            store.ensure_task_control_durable()?;
            let intent = store.task_runtime_intent(scope)?;
            // A continuation can reuse the Attempt with a new start and process.
            // A planned Stop owns its exit. Never recover a replacement writer.
            if let Some(exited) = exited
                && (!intent.as_ref().is_some_and(|i| {
                    i.dispatch_state == TaskDispatchState::Applied
                        && matches!(
                            i.attempt.status,
                            AttemptStatus::Running | AttemptStatus::Lost
                        )
                        && i.process_identity.as_ref() == Some(exited)
                }) || store.task_source_runtime(scope)?.as_ref() != Some(scope))
            {
                return Ok(());
            }
            intent
        };
        if let Some(intent) = intent {
            self.reconcile_task_start(&intent, adopt).await?;
        }
        Ok(())
    }

    #[cfg(windows)]
    pub(crate) async fn force_detached_tasks(&self) -> Result<()> {
        let mut after = None;
        loop {
            // Only discover keys here. Reload each exact intent on the writer
            // before asking the host to act on its recorded custody.
            let page = self
                .read_snapshot(move |store| {
                    store.task_runtime_shutdown_intents(after.as_deref(), 64)
                })
                .await?;
            if page.is_empty() {
                return Ok(());
            }
            after = page.last().map(|scope| scope.op_id.clone());
            for scope in page {
                let outcome = async {
                    let intent = self
                        .inner
                        .store
                        .read(|snapshot| snapshot.task_runtime_intent(&scope))?;
                    if let Some(intent) = intent
                        && self
                            .inner
                            .plugin_host
                            .force_task_runtime_root(&intent)
                            .await?
                    {
                        self.reconcile_task_start(&intent, false).await?;
                    }
                    Ok(())
                }
                .await;
                if let Err(error) = outcome {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "daemon.detached_task_stop_unconfirmed",
                        &[("task", &scope.task), ("attempt", &scope.attempt_id)],
                        Some(&error),
                    );
                }
            }
        }
    }

    async fn reconcile_task_start(&self, intent: &TaskRuntimeIntent, adopt: bool) -> Result<()> {
        if intent.attempt.route_binding.harness == cloud::HARNESS {
            return Ok(());
        }
        if intent.is_unbound_restored_adoption_start() {
            if crate::update_backup::task_start_has_journal(&self.inner.data_root, &intent.scope)? {
                return Err(Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Restored adoption has Runtime journal evidence without its original custody. Restore the matching Store backup or WAL.",
                ));
            }

            let change = self
                .inner
                .store
                .settle_task_launch_refused(
                    &intent.scope,
                    TaskLaunchRefusal::RestoredAdoption,
                    None,
                    NativeWorkEvidence::ConfirmedAbsent,
                    &operation_id(),
                )
                .await?;
            self.publish_locked(&change.events);
            return Ok(());
        }
        if intent.intent_kind == TaskIntentKind::Start
            && intent.process_identity.is_none()
            && matches!(
                intent.dispatch_state,
                TaskDispatchState::Sending | TaskDispatchState::Unknown
            )
        {
            return match self.settle_unspawned_task_start(intent).await? {
                UnspawnedStart::Settled => Ok(()),
                UnspawnedStart::Unprovable(error) => {
                    self.defer_task_intent(
                        &intent.scope,
                        TaskIntentWork::AwaitOwner,
                        "task.start_unprovable",
                        &error,
                    )
                    .await
                }
            };
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        let _ = adopt;
        let mut readback_scope = None;
        let mut readback_error = None;
        let mut missing_journal = false;
        // Shutdown, an explicit exit notification and Stop-owned readback
        // pass adopt=false. They must keep their own error handling.
        let independent_recovery = adopt
            && intent.intent_kind == TaskIntentKind::Start
            && intent.dispatch_state == TaskDispatchState::Applied
            && matches!(
                intent.attempt.status,
                AttemptStatus::Stopping | AttemptStatus::Lost
            );
        let proof = if intent.process_identity.is_some() {
            let readback = {
                let mut store = self.inner.store.admission().await;
                store.ensure_task_control_durable()?;
                store.plan_task_start_readback(&intent.scope, &operation_id(), now_ms())?
            };
            readback_scope = Some(readback.scope.clone());
            if let Some(proof) = &readback.recovery_exit {
                Some(proof.clone())
            } else {
                #[cfg(any(windows, target_os = "linux"))]
                if adopt && !intent.initial_turn_proven_unsent() {
                    match self
                        .inner
                        .plugin_host
                        .adopt_task_runtime(intent, &readback.scope)
                        .await
                    {
                        Ok(Some(events)) => {
                            self.publish_locked(&events);
                            return Ok(());
                        }
                        Ok(None) => {}
                        Err(error) => readback_error = Some(error),
                    }
                }
                match self
                    .inner
                    .plugin_host
                    .recover_task_custody(&readback, &intent.scope)
                    .await
                {
                    Ok(receipt)
                        if receipt.scope == readback.scope
                            && receipt.state == TaskRuntimeState::Stopped =>
                    {
                        let identity = receipt.process.ok_or_else(|| {
                            Error::new(
                                ErrorCode::SourceIntegrity,
                                "Task recovery receipt omitted its process identity",
                            )
                        })?;
                        let proof = TaskStopProof::ProcessExited {
                            identity,
                            exit_code: receipt.exit_code,
                            observed_at_ms: now_ms(),
                        };
                        self.inner
                            .store
                            .record_task_start_recovery_exit(&intent.scope, &readback.scope, &proof)
                            .await?;
                        Some(proof)
                    }
                    Ok(receipt)
                        if receipt.scope == readback.scope
                            && receipt.state == TaskRuntimeState::MissingJournalAfterExit =>
                    {
                        missing_journal = true;
                        readback_error = Some(Error::new(
                            ErrorCode::ProcessCustodyUnproven,
                            "Task source recovery needs the original Runtime journal",
                        ));
                        None
                    }
                    Ok(_) => None,
                    Err(error) => {
                        readback_error = Some(error);
                        None
                    }
                }
            }
        } else {
            None
        };
        let wip = match &proof {
            Some(proof) => match self
                .inner
                .workspaces
                .capture_stopped_task(intent, proof, self.operation_cancellation_receiver())
                .await
            {
                Err(error)
                    if error.failure_where.as_deref()
                        == Some(WorkspaceManager::MISSING_WIP_SOURCE)
                        && independent_recovery
                        && let TaskStopProof::ProcessExited { identity, .. } = proof =>
                {
                    return self
                        .defer_task_intent(
                            &intent.scope,
                            TaskIntentWork::MissingAfterExit(identity.clone()),
                            "task.recovery_blocked",
                            &error,
                        )
                        .await;
                }
                result => result?,
            },
            None => None,
        };
        let proven = proof.is_some();
        let unproven = !proven && readback_scope.is_some();
        let prepared = if let Some(proof) = proof {
            #[cfg(windows)]
            let drained_instance = if let TaskStopProof::ProcessExited { identity, .. } = &proof {
                self.inner.plugin_host.drained_task_instance(&intent.scope, identity).await
            } else {
                None
            };
            let start = intent.scope.clone();
            let prepared = self.read_snapshot(move |reader| {
                reader.prepare_task_stop_proof(&start, &proof, wip.as_ref())
            }).await?;
            #[cfg(windows)]
            let prepared = prepared.with_drained_instance(drained_instance);
            Some(prepared)
        } else {
            None
        };
        let resume_id = operation_id();
        let stop_id = operation_id();
        {
            let mut store = self.inner.store.admission().await;
            if prepared.is_none()
                && let Some(scope) = readback_scope
            {
                let events =
                    store.mark_task_custody_unknown(&scope, TaskIntentKind::Readback, now_ms())?;
                self.publish_locked(&events);
            }
            let change = store.settle_task_start_recovery(
                &intent.scope,
                prepared,
                &resume_id,
                &stop_id,
                now_ms(),
            )?;
            self.publish_locked(&change.events);
        }
        if proven && let Some(identity) = &intent.process_identity {
            self.inner
                .plugin_host
                .retire_task_plugin(&intent.scope, identity)
                .await;
        }
        if unproven {
            let error = readback_error.unwrap_or_else(|| {
                Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "Task start readback has not yet proved closed Runtime custody",
                )
            });
            if missing_journal
                && independent_recovery
                && let Some(identity) = &intent.process_identity
            {
                return self
                    .defer_task_intent(
                        &intent.scope,
                        TaskIntentWork::MissingAfterExit(identity.clone()),
                        "task.recovery_blocked",
                        &error,
                    )
                    .await;
            }
            return Err(error);
        }
        Ok(())
    }

    /// Registration only: a previous boot's cancelled Attempt cannot write now.
    /// This never settles an unknown start or authorizes reuse of its Workspace.
    #[cfg(windows)]
    pub(in crate::router) fn require_cancelled_writer_absent(
        &self,
        store: &eliot_store::Store,
        scope: &CommandScope,
    ) -> Result<()> {
        let unproven = || {
            Error::new(
                ErrorCode::AgentNotQuiescent,
                format!("Cannot exclude a writer for cancelled Task {}", scope.task),
            )
        };
        let intent = store.task_runtime_intent(scope)?.ok_or_else(unproven)?;
        let inner = &self.inner;
        if intent.intent_kind != TaskIntentKind::Start
            || !matches!(
                intent.dispatch_state,
                TaskDispatchState::Applied | TaskDispatchState::Unknown
            )
            || intent.attempt.route_binding.harness == cloud::HARNESS
            || intent.adopted_attempt
            || intent.external_adoption.is_some()
            || intent.qualified_executable.is_none()
            || intent.custody_namespace.trim().is_empty()
            || inner
                .task_start_senders
                .lock_recover()
                .contains(&scope.op_id)
        {
            return Err(unproven());
        }
        let workspace = intent.workspace.as_ref().ok_or_else(unproven)?;
        crate::platform::custody::require_local_namespace(store, Some(&intent.custody_namespace))?;
        if inner.plugin_host.controls_task_attempt(scope)
            || inner.plugin_host.task_runtime_job_exists(&intent)?
        {
            return Err(unproven());
        }
        let mutator = workspace.workspace_process.as_ref().ok_or_else(unproven)?;
        for process in intent.process_identity.iter().chain([mutator]) {
            if process.pid == 0
                || process.start_time == 0
                || crate::platform::exact_process_alive(process)?
            {
                return Err(unproven());
            }
        }
        // All Starts share one frozen Workspace. Store requires its original
        // scope first; check the paths and mutator Job once for that scope.
        if workspace.scope == *scope && !inner.workspaces.cancelled_workspace_absent(workspace)? {
            return Err(unproven());
        }
        Ok(())
    }

    /// A start that never recorded a process is settled only when nothing can
    /// still run or begin native work for it: no sender remains, the
    /// Attempt's named Runtime Job does not exist, and the start's Runtime
    /// journal proves that no native work began. A live sender or Job is a
    /// transient error; missing evidence cannot change by itself.
    async fn settle_unspawned_task_start(
        &self,
        intent: &TaskRuntimeIntent,
    ) -> Result<UnspawnedStart> {
        let scope = &intent.scope;
        if self
            .inner
            .task_start_senders
            .lock_recover()
            .contains(&scope.op_id)
        {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Task start is still being sent; its Runtime custody is not settled",
            ));
        }
        if self.inner.plugin_host.task_runtime_job_exists(intent)? {
            return Err(Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "Task Runtime Job exists without a recorded process identity",
            ));
        }
        if let Err(error) = self.inner.plugin_host.prove_task_start_unsent(scope).await {
            return match error.code {
                ErrorCode::ProcessCustodyUnproven => Ok(UnspawnedStart::Unprovable(error)),
                // A corrupt journal cannot become proof by retrying the same read.
                ErrorCode::SourceIntegrity => Ok(UnspawnedStart::Unprovable(
                    error.with_code(ErrorCode::ProcessCustodyUnproven),
                )),
                _ => Err(error),
            };
        }
        let change = self
            .inner
            .store
            .settle_task_launch_refused(
                scope,
                TaskLaunchRefusal::UnspawnedStart,
                None,
                NativeWorkEvidence::ConfirmedAbsent,
                &operation_id(),
            )
            .await?;
        self.publish_locked(&change.events);
        Ok(UnspawnedStart::Settled)
    }

    async fn dispatch_task_intent(
        &self,
        scope: &CommandScope,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let (intent, journal_pending) = {
            let store = self.inner.store.admission().await;
            match store.ensure_task_control_durable() {
                Ok(()) => {
                    let Some(intent) = store.task_runtime_intent(scope)? else {
                        return Ok(());
                    };
                    (intent, false)
                }
                Err(error)
                    if self
                        .inner
                        .store
                        .task_control_journal
                        .failed
                        .load(Ordering::Relaxed) =>
                {
                    let intent = emergency_task_stop(&store, scope)?.ok_or(error)?;
                    (intent, true)
                }
                Err(error) => return Err(error),
            }
        };
        if intent.attempt.route_binding.harness == cloud::HARNESS {
            return match intent.intent_kind {
                TaskIntentKind::Start => self.dispatch_cloud_start(intent, shutdown).await,
                TaskIntentKind::Stop | TaskIntentKind::RevisionChanged => {
                    self.stop_cloud_runtime(&intent, shutdown).await
                }
                TaskIntentKind::Readback => self.recover_task_start(scope, true, None).await,
            };
        }
        if intent.intent_kind == TaskIntentKind::Stop
            && let Some(proof) = &intent.recovery_exit
        {
            return self.finish_local_task_stop(&intent, proof, shutdown).await;
        }
        match intent.intent_kind {
            TaskIntentKind::Start
                if intent.recovery_deferred || intent.initial_turn_proven_unsent() =>
            {
                if let Err(error) = self.reconcile_task_start(&intent, true).await {
                    return self
                        .defer_task_intent(
                            &intent.scope,
                            TaskIntentWork::RecoverStart,
                            "task.recovery_blocked",
                            &error,
                        )
                        .await;
                }
                Ok(())
            }
            TaskIntentKind::Start => self.dispatch_task_start(intent, shutdown).await,
            TaskIntentKind::Stop if let Some(start) = intent.recovery_start => {
                if self
                    .inner
                    .store
                    .begin_task_stop(&intent.scope)
                    .await?
                    .is_none()
                {
                    return Ok(());
                }
                // The committed Stop needs proof of closure. Reattaching the old
                // Runtime would leave the Stop pending and its writer live.
                let error = match self.recover_task_start(&start, false, None).await {
                    Err(error) => error,
                    Ok(()) => {
                        let stop = {
                            let store = self.inner.store.readers().snapshot()?;
                            store.task_runtime_intent(&intent.scope)?
                        };
                        match stop {
                            Some(stop)
                                if stop.dispatch_state
                                    == eliot_store::TaskDispatchState::ConfirmedAbsent =>
                            {
                                return Ok(());
                            }
                            // The start is settled and this Stop still needs its
                            // own proof; take the ordinary path for it now.
                            Some(stop) if stop.recovery_start.is_none() => {
                                return Box::pin(
                                    self.dispatch_task_intent(&intent.scope, shutdown),
                                )
                                .await;
                            }
                            _ => {
                                let parked = {
                                    let store = self.inner.store.readers().snapshot()?;
                                    store.task_runtime_intent(&start)?
                                }
                                .is_some_and(|start| start.owner_wait);
                                let error = Error::new(
                                    ErrorCode::ProcessCustodyUnproven,
                                    "Readback of the original Task start has not proved closed custody",
                                );
                                if parked {
                                    // The start waits for the Owner and this Stop waits
                                    // on it: dispatch hides every intent of the Attempt
                                    // until that start settles, so nothing is written.
                                    return Ok(());
                                }
                                error
                            }
                        }
                    }
                };
                self.defer_task_intent(
                    &intent.scope,
                    TaskIntentWork::Readback,
                    "task.stop_unconfirmed",
                    &error,
                )
                .await
            }
            TaskIntentKind::Stop => {
                if !journal_pending
                    && let Some(workspace) = &intent.workspace
                    && let Err(error) = self
                        .inner
                        .workspaces
                        .reconcile_revoked_task_workspace(&intent.scope, workspace)
                        .await
                {
                    if workspace.stop_proof.is_some() {
                        return Err(error);
                    }
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "task.workspace_stop_unconfirmed",
                        &[],
                        Some(&error),
                    );
                }
                let scope = &intent.scope;
                match self.inner.plugin_host.stop_task(scope.clone()).await {
                    Ok((receipt, proof))
                        if receipt.scope == *scope
                            && receipt.state == TaskRuntimeState::Stopped =>
                    {
                        if matches!(proof, TaskStopProof::ProcessExited { .. }) {
                            self.inner
                                .store
                                .retain_task_stop_exit(scope, &proof)
                                .await?;
                        }
                        self.finish_local_task_stop(&intent, &proof, shutdown).await
                    }
                    Ok(_) => Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task stop receipt did not match its scope",
                    )),
                    Err(failure) => {
                        if failure.receipt.scope != *scope {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "Task stop failure did not match its scope",
                            ));
                        }
                        if matches!(
                            failure.receipt.state,
                            TaskRuntimeState::CustodyRetained
                                | TaskRuntimeState::MissingJournalAfterExit
                        ) {
                            let events = self
                                .inner
                                .store
                                .mark_task_custody_unknown(scope, TaskIntentKind::Stop)
                                .await?;
                            self.publish_locked(&events);
                        }
                        let work = if failure.receipt.state
                            == TaskRuntimeState::MissingJournalAfterExit
                            && let Some(process) = failure.receipt.process
                        {
                            TaskIntentWork::MissingAfterExit(process)
                        } else {
                            TaskIntentWork::Readback
                        };
                        self.defer_task_intent(scope, work, "task.stop_unconfirmed", &failure.error)
                            .await
                    }
                }
            }
            TaskIntentKind::Readback => self.reconcile_task_start(&intent, true).await,
            TaskIntentKind::RevisionChanged => self.dispatch_task_revision(intent).await,
        }
    }

    async fn finish_local_task_stop(
        &self,
        intent: &TaskRuntimeIntent,
        proof: &TaskStopProof,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let scope = &intent.scope;
        let wip = match self
            .inner
            .workspaces
            .capture_stopped_task(intent, proof, shutdown)
            .await
        {
            Ok(wip) => wip,
            Err(error) => {
                let work = if error.failure_where.as_deref()
                    == Some(WorkspaceManager::MISSING_WIP_SOURCE)
                    && let TaskStopProof::ProcessExited { identity, .. } = proof
                {
                    TaskIntentWork::MissingAfterExit(identity.clone())
                } else {
                    TaskIntentWork::Readback
                };
                return self
                    .defer_task_intent(scope, work, "task.stop_wip_unconfirmed", &error)
                    .await;
            }
        };
        let stop = {
            let scope = scope.clone();
            let proof = proof.clone();
            self.read_snapshot(move |store| {
                store.prepare_task_stop_proof(&scope, &proof, wip.as_ref())
            })
            .await?
        };
        #[cfg(windows)]
        let stop = if let TaskStopProof::ProcessExited { identity, .. } = proof {
            stop.with_drained_instance(self.inner.plugin_host.drained_task_instance(scope, identity).await)
        } else {
            stop
        };
        let change = self.inner.store.apply(stop).await?;
        self.publish_locked(&change.events);
        if let TaskStopProof::ProcessExited { identity, .. } = proof {
            self.inner
                .plugin_host
                .retire_task_plugin(scope, identity)
                .await;
        }
        Ok(())
    }

    async fn dispatch_task_start(
        &self,
        intent: TaskRuntimeIntent,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let scope = intent.scope.clone();
        if matches!(
            intent.dispatch_state,
            eliot_store::TaskDispatchState::Sending | eliot_store::TaskDispatchState::Unknown
        ) && self.edited_start_is_superseded(&intent).await?
        {
            return self.reconcile_edited_task_start(&intent).await;
        }
        let store = &self.inner.store;
        let planned = intent.dispatch_state == TaskDispatchState::Planned;
        let executor = intent.attempt.role == AttemptRole::Executor;
        if executor && planned {
            self.prepare_task_routing().await?;
            let gate_current =
                store.read(|snapshot| snapshot.executor_start_gate_current(&intent))?;
            if !gate_current {
                let error = Error::new(
                    ErrorCode::ProfileError,
                    "Executor Gate basis changed before start",
                );
                return self
                    .refuse_task_start(&scope, TaskLaunchRefusal::Other, None, &error)
                    .await;
            }
        }
        let TaskStartInputs {
            qualification,
            project,
            mut task_md,
            resume_session,
            retained_profile,
        } = match self.task_start_inputs(&intent).await {
            Ok(inputs) => inputs,
            Err(failure) => return self.refuse_task_start_input(&scope, failure).await,
        };
        if planned
            && let Some(detail) = self
                .disk_reserve_blocker(Some(Path::new(&project.checkout)))
                .await?
        {
            return self.defer_task_disk_reserve(&scope, detail).await;
        }
        let workspace = match self
            .inner
            .workspaces
            .prepare_task_workspace(&intent, &project, &mut task_md, shutdown)
            .await
        {
            Ok(workspace) => workspace,
            Err(error) if transient_admission_change(&error) => return Ok(()),
            Err(error) if error.code == ErrorCode::ProcessCustodyUnproven => {
                return self
                    .defer_task_intent(
                        &scope,
                        TaskIntentWork::Dispatch,
                        "task.workspace_custody_unproven",
                        &error,
                    )
                    .await;
            }
            Err(error)
                if error.failure_where.as_deref()
                    == Some(crate::workspaces::WorkspaceManager::WORKSPACE_BASE_FETCH_WAIT) =>
            {
                return self
                    .defer_task_intent(
                        &scope,
                        TaskIntentWork::Dispatch,
                        crate::workspaces::WorkspaceManager::WORKSPACE_BASE_FETCH_WAIT,
                        &error,
                    )
                    .await;
            }
            Err(error) => {
                return self
                    .refuse_task_start(&scope, TaskLaunchRefusal::Other, None, &error)
                    .await;
            }
        };
        let Some(executable) = qualification.target.executable.clone() else {
            let error = Error::new(
                ErrorCode::ProfileError,
                "Qualified executable evidence is missing",
            );
            return self
                .refuse_task_start(
                    &scope,
                    TaskLaunchRefusal::LocalRoute(TaskRouteWait::Qualification),
                    None,
                    &error,
                )
                .await;
        };
        // Subscribe before the read so a committed Stop cannot be missed
        // between checking the Attempt and waiting for its event. Dropping
        // profile.store closes the caller reply and stops its owned reader.
        let mut events = self.inner.bus.subscribe();
        let mut stops = store.task_control_journal.stop_committed.subscribe();
        let request = tokio::select! {
            request = self.task_attempt_runtime(
                intent, qualification, executable, workspace, resume_session, retained_profile,
            ) => request,
            cancelled = self.wait_for_task_start_preparation_end(&scope, &mut events, &mut stops) => {
                cancelled?;
                return Ok(());
            },
        };
        if !self.task_start_preparation_active(&scope).await? {
            return Ok(());
        }
        let (request, snapshot) = match request {
            Ok(request) => request,
            Err(error) => {
                return self
                    .refuse_task_start(&scope, TaskLaunchRefusal::Other, None, &error)
                    .await;
            }
        };
        if planned && let Some(detail) = self.disk_reserve_blocker(Some(&request.workspace)).await?
        {
            return self.defer_task_disk_reserve(&scope, detail).await;
        }
        // Registered before the Store marks the start `sending` and released
        // only when this sender has ended, including on cancellation.
        let _sender = TaskStartSender::register(&self.inner.task_start_senders, &scope.op_id);
        let sending = {
            if executor {
                self.prepare_task_routing().await?;
            }
            let mut store = store.admission().await;
            store.ensure_task_control_durable()?;
            store.begin_task_start(
                &scope,
                &request.qualification,
                &request.executable,
                &snapshot,
                now_ms(),
            )
        };
        match sending {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(error) if error.code == ErrorCode::Busy => return Ok(()),
            Err(error) if matches!(error.code, ErrorCode::NotAllowed | ErrorCode::ProfileError) => {
                return self
                    .refuse_task_start(&scope, TaskLaunchRefusal::Other, None, &error)
                    .await;
            }
            Err(error) => return Err(error),
        }
        // A committed Stop must interrupt a hung native start instead of
        // waiting behind it: the worker holds the task's runtime slot.
        let mut start = std::pin::pin!(self.inner.plugin_host.start_task(request));
        let start = tokio::select! {
            result = &mut start => result,
            _ = self.wait_for_task_send_end(&scope, &mut events, &mut stops) => {
                Err(Box::new(TaskRuntimeError {
                    error: Error::new(
                        ErrorCode::Cancelled,
                        "Task Stop committed during start; start outcome unconfirmed",
                    ),
                    receipt: TaskRuntimeReceipt {
                        scope: scope.clone(),
                        process: None,
                        pre_native_auth_exit: None,
                        exit_code: None,
                        native_session: None,
                        first_turn_id: None,
                        state: TaskRuntimeState::Unknown,
                    },
                }))
            }
        };
        match start {
            Ok(receipt) if receipt.scope == scope && receipt.state == TaskRuntimeState::Ready => {
                Ok(())
            }
            Ok(_) => Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task start receipt did not match its scope",
            )),
            Err(failure) if failure.receipt.state == TaskRuntimeState::Refused => {
                self.refuse_task_start(
                    &scope,
                    TaskLaunchRefusal::Other,
                    failure.receipt.pre_native_auth_exit,
                    &failure.error,
                )
                .await
            }
            Err(failure) => {
                let work = {
                    let mut store = self.inner.store.admission().await;
                    let change = store.mark_task_start_unknown(
                        &scope,
                        NativeWorkEvidence::Unknown,
                        now_ms(),
                    )?;
                    self.publish_locked(&change.events);
                    if store.task_runtime_intent(&scope)?.is_some_and(|start| {
                        start.process_identity.is_some()
                            && (start.initial_turn_proven_unsent()
                                || (start.continuation.is_some()
                                    && start.initial_turn_op_id.is_none()))
                    }) {
                        TaskIntentWork::RecoverStart
                    } else {
                        TaskIntentWork::Readback
                    }
                };
                self.defer_task_intent(&scope, work, "task.launch_unconfirmed", &failure.error)
                    .await
            }
        }
    }

    async fn task_start_preparation_active(&self, scope: &CommandScope) -> Result<bool> {
        let store = self.inner.store.readers().snapshot()?;
        let Some(intent) = store.task_runtime_intent(scope)? else {
            return Ok(false);
        };
        Ok(intent.scope == *scope
            && intent.intent_kind == TaskIntentKind::Start
            && intent.dispatch_state == TaskDispatchState::Planned
            && intent.attempt.status == AttemptStatus::Starting)
    }

    async fn wait_for_task_start_preparation_end(
        &self,
        scope: &CommandScope,
        events: &mut broadcast::Receiver<Event>,
        stops: &mut watch::Receiver<()>,
    ) -> Result<()> {
        loop {
            if !self.task_start_preparation_active(scope).await? {
                return Ok(());
            }
            tokio::select! {
                event = events.recv() => match event {
                    Ok(event) if task_event_key(&event) == Some(scope.task.as_str()) => {}
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return Err(Error::new(
                        ErrorCode::Unavailable,
                        "Task controller event bus is closed",
                    )),
                },
                signal = stops.changed() => signal.map_err(|_| Error::new(
                    ErrorCode::Unavailable,
                    "Task Stop commit signal is closed",
                ))?,
            }
        }
    }

    async fn task_send_active(&self, scope: &CommandScope) -> Result<bool> {
        let store = self.inner.store.readers().snapshot()?;
        let Some(intent) = store.task_runtime_intent(scope)? else {
            return Ok(false);
        };
        Ok(matches!(
            intent.attempt.status,
            AttemptStatus::Starting | AttemptStatus::Running
        ))
    }

    async fn wait_for_task_send_end(
        &self,
        scope: &CommandScope,
        events: &mut broadcast::Receiver<Event>,
        stops: &mut watch::Receiver<()>,
    ) -> Result<()> {
        loop {
            if !self.task_send_active(scope).await? {
                return Ok(());
            }
            tokio::select! {
                event = events.recv() => match event {
                    Ok(event) if task_event_key(&event) == Some(scope.task.as_str()) => {}
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return Err(Error::new(
                        ErrorCode::Unavailable,
                        "Task controller event bus is closed",
                    )),
                },
                signal = stops.changed() => signal.map_err(|_| Error::new(
                    ErrorCode::Unavailable,
                    "Task Stop commit signal is closed",
                ))?,
            }
        }
    }

    async fn task_start_inputs(
        &self,
        intent: &TaskRuntimeIntent,
    ) -> std::result::Result<TaskStartInputs, TaskStartInputError> {
        let resume_session = match (&intent.native_scope, &intent.native_ref) {
            (None, None) if !intent.adopted_attempt || intent.external_adoption.is_some() => {
                intent.external_adoption.clone()
            }
            (Some(native_scope), Some(native_ref)) => {
                let session = TaskNativeSession {
                    native_scope: native_scope.clone(),
                    native_ref: native_ref.clone(),
                };
                session.validate()?;
                Some(session)
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task retained native session binding is incomplete",
                )
                .into());
            }
        };
        let task_md = self.task_card_for_intent(intent).await?;
        let (project, route) = {
            let store = self.inner.store.readers().snapshot()?;
            if intent.adopted_attempt {
                store.require_task_adoption_project(&intent.scope)?;
            }
            let project = store
                .get_project_registration("owner", &intent.project_id)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ProfileError,
                        "Task Project registration is unavailable",
                    )
                })?;
            let route = store
                .selected_route(&intent.attempt.route_binding.route_id)
                .map_err(|error| TaskStartInputError {
                    route_wait: (error.code == ErrorCode::NotFound)
                        .then_some(TaskRouteWait::Missing),
                    error: Box::new(error),
                })?;
            (project, route)
        };
        let (qualification, retained_profile) = self
            .task_start_qualification(&route, intent)
            .await
            .map_err(|error| TaskStartInputError {
                route_wait: (error.code == ErrorCode::ProfileError)
                    .then_some(TaskRouteWait::Qualification),
                error: Box::new(error),
            })?;
        let retained_resume =
            intent.dispatch_state == TaskDispatchState::Planned && intent.retained_resume;
        if !intent.accepts_start_qualification(&qualification)
            || (!retained_resume
                && qualification
                    .accepted_route(intent.attempt.route_binding.routes_rev)
                    .as_ref()
                    != Some(&intent.attempt.route_binding))
        {
            return Err(TaskStartInputError {
                error: Box::new(Error::new(
                    ErrorCode::ProfileError,
                    "Task route qualification is no longer current",
                )),
                route_wait: Some(TaskRouteWait::Qualification),
            });
        }
        Ok(TaskStartInputs {
            qualification,
            project,
            task_md,
            resume_session,
            retained_profile,
        })
    }

    async fn edited_start_is_superseded(&self, intent: &TaskRuntimeIntent) -> Result<bool> {
        let (task, _) = self
            .inner
            .store
            .read(|snapshot| snapshot.task_definition(&intent.scope.task))?;
        Ok(task.rev > intent.scope.rev)
    }

    /// Render the Store definition fenced by this exact TaskAttempt revision.
    /// Initial start and revision.changed use the same card renderer, while
    /// updates additionally refuse a stale/current-definition mismatch.
    async fn task_card_for_intent(&self, intent: &TaskRuntimeIntent) -> Result<String> {
        let (task, definition) = {
            let store = self.inner.store.readers().snapshot()?;
            store.task_definition(&intent.scope.task)?
        };
        if task.rev != intent.scope.rev || task.r#gen != intent.scope.r#gen {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Task scope no longer names the current revision",
            ));
        }
        if definition.project_id != intent.project_id {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Task project changed during runtime dispatch",
            ));
        }
        let policy = self.secret_policy_snapshot();
        let encoded = serde_json::to_value(&definition)
            .map_err(|_| Error::new(ErrorCode::Internal, "Task definition could not be encoded"))?;
        if policy.contains_native_value(&encoded) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task definition contains a native credential",
            ));
        }
        let task_md = crate::work_truth::render_task_definition(
            &intent.scope.task,
            intent.scope.rev,
            &definition,
        )?;
        if policy.contains_native_secret(&task_md) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Rendered Task card contains a native credential",
            ));
        }
        Ok(task_md)
    }

    async fn reconcile_edited_task_start(&self, intent: &TaskRuntimeIntent) -> Result<()> {
        let scope = &intent.scope;
        let error = match self.inner.plugin_host.read_live_task_start(scope).await {
            Ok(Some(session)) => {
                let change = self
                    .inner
                    .store
                    .record_task_native_session(
                        scope,
                        &session.native_scope,
                        &session.native_ref,
                        true,
                    )
                    .await?;
                self.publish_locked(&change.events);
                return Ok(());
            }
            Ok(None) if intent.process_identity.is_none() => {
                match self.settle_unspawned_task_start(intent).await {
                    Ok(UnspawnedStart::Settled) => return Ok(()),
                    Ok(UnspawnedStart::Unprovable(error)) => {
                        return self
                            .defer_task_intent(
                                scope,
                                TaskIntentWork::AwaitOwner,
                                "task.start_unprovable",
                                &error,
                            )
                            .await;
                    }
                    Err(error) => error,
                }
            }
            Ok(None) => Error::new(
                ErrorCode::NativeReadback,
                "Task start is awaiting exact native session readback after edit",
            ),
            Err(error) => error,
        };
        self.defer_task_intent(
            scope,
            TaskIntentWork::Readback,
            "task.edited_start_readback_deferred",
            &error,
        )
        .await?;
        Ok(())
    }

    async fn dispatch_task_revision(&self, intent: TaskRuntimeIntent) -> Result<()> {
        use eliot_store::TaskDispatchState;
        let scope = &intent.scope;
        if intent.dispatch_state == TaskDispatchState::Planned {
            if self.inner.plugin_host.task_runtime_lacks_live_edits(scope) {
                return self
                    .defer_task_intent(
                        scope,
                        TaskIntentWork::Dispatch,
                        "task.revision_runtime_unsupported",
                        &Error::new(
                            ErrorCode::Unsupported,
                            "This Runtime predates live correction edits. Stop and resume the Task to use the revised definition.",
                        ),
                    )
                    .await;
            }
            let ready = self
                .inner
                .store
                .read(|snapshot| snapshot.task_revision_input_ready(scope))?;
            if !ready {
                return self
                    .defer_task_intent(
                        scope,
                        TaskIntentWork::Dispatch,
                        "task.revision_boundary_pending",
                        &Error::new(
                            ErrorCode::Busy,
                            "Waiting for the prior Task input to settle",
                        ),
                    )
                    .await;
            }
            let mut card = self.task_card_for_intent(&intent).await?;
            self.inner
                .workspaces
                .refresh_task_workspace_card(&intent, &mut card)
                .await?;
            return self
                .send_task_revision_initial_turn(scope, Some(&card))
                .await;
        }
        if intent.revision_input_operation.is_some() {
            if matches!(
                intent.dispatch_state,
                TaskDispatchState::Sending | TaskDispatchState::Unknown
            ) {
                let runtime = self
                    .inner
                    .store
                    .read(|snapshot| snapshot.task_source_runtime(scope))?;
                if let Some(runtime) = runtime
                    && self
                        .inner
                        .plugin_host
                        .settle_unsent_task_revision(&runtime, false)
                        .await?
                {
                    return Ok(());
                }
                // The source receipt settles a reserved send. Missing receipt
                // alone cannot authorize another native input.
                return self
                    .defer_task_intent(
                        scope,
                        TaskIntentWork::Readback,
                        "task.revision_input_unconfirmed",
                        &Error::new(
                            ErrorCode::Unknown,
                            "Waiting for the original correction receipt",
                        ),
                    )
                    .await;
            }
            return Ok(());
        }
        if intent.dispatch_state == TaskDispatchState::Applied {
            return self.send_task_revision_initial_turn(scope, None).await;
        }
        if !matches!(
            intent.dispatch_state,
            TaskDispatchState::Sending | TaskDispatchState::Unknown
        ) {
            return Ok(());
        }
        // Older daemons could send a revision RPC before freezing any native
        // input. No adapter answers that RPC, so an unconfirmed legacy
        // revision re-arms to the correction path instead of stalling on readback.
        let params = TaskRevisionChangedParams {
            scope: scope.clone(),
            task_md_digest: intent.revision_digest.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Retained Task revision has no card digest",
                )
            })?,
        };
        self.inner.store.settle_task_revision(&params).await?;
        Ok(())
    }

    async fn send_task_revision_initial_turn(
        &self,
        scope: &CommandScope,
        card: Option<&str>,
    ) -> Result<()> {
        let workspace = {
            let store = self.inner.store.readers().snapshot()?;
            store
                .task_runtime_intent(scope)?
                .and_then(|intent| intent.workspace)
                .and_then(|workspace| workspace.preparation)
                .map(|input| input.worktree_path)
        };
        if let Some(detail) = self
            .disk_reserve_blocker(workspace.as_deref().map(Path::new))
            .await?
        {
            return self.defer_task_disk_reserve(scope, detail).await;
        }
        if card.is_some() {
            match self.inner.plugin_host.task_input_ready(scope).await {
                Ok(true) => {}
                Ok(false) => {
                    return self
                        .defer_task_intent(
                            scope,
                            TaskIntentWork::Dispatch,
                            "task.revision_input_preflight_pending",
                            &Error::new(
                                ErrorCode::Busy,
                                "Waiting for Muse to prove the exact idle Task session",
                            ),
                        )
                        .await;
                }
                Err(error) => {
                    return self
                        .defer_task_intent(
                            scope,
                            TaskIntentWork::Dispatch,
                            "task.revision_input_preflight_deferred",
                            &error,
                        )
                        .await;
                }
            }
        }
        let turn_op_id = format!("task-turn-{}", scope.op_id);
        let input = {
            let mut store = self.inner.store.admission().await;
            store.ensure_task_control_durable()?;
            let prompt = if card.is_some() {
                format!(
                    "The Owner revised this Task to revision {}. Use the definition below. \
                         Pass --rev {} to task done, note, or blocked (rev={} over MCP). \
                         If the input receipt is still settling, retry the same result operation ID.",
                    scope.rev, scope.rev, scope.rev,
                )
            } else {
                TASK_INITIAL_INPUT.to_owned()
            };
            let text = self
                .inner
                .plugin_host
                .prepare_task_input_context(&store, scope, &prompt, card);
            store.begin_task_initial_turn(scope, &turn_op_id, text, now_ms())?
        };
        let Some((turn_op_id, input)) = input else {
            return Ok(());
        };
        // Subscribe before the send so a committed Stop cannot be missed
        // between beginning the turn and waiting for its receipt. A hung
        // native send must not hold the task's runtime slot past a Stop.
        let mut events = self.inner.bus.subscribe();
        let mut stops = self
            .inner
            .store
            .task_control_journal
            .stop_committed
            .subscribe();
        let stop_id = card.is_none().then(operation_id);
        let mut send = std::pin::pin!(self.inner.plugin_host.send_task_turn(
            &turn_op_id,
            &input,
            stop_id.as_deref()
        ));
        let outcome = tokio::select! {
            outcome = &mut send => outcome,
            _ = self.wait_for_task_send_end(scope, &mut events, &mut stops) => {
                let error = Error::new(
                    ErrorCode::Cancelled,
                    "Task Stop committed during turn send; send outcome unconfirmed",
                );
                self.inner.store.admission().await.note_task_turn_send_failure(
                    &input,
                    &turn_op_id,
                    false,
                    now_ms(),
                )?;
                return self
                    .defer_task_intent(
                        scope,
                        TaskIntentWork::Dispatch,
                        "task.revision_turn_deferred",
                        &error,
                    )
                    .await;
            }
        };
        match outcome {
            Ok(_) => Ok(()),
            Err(error) if eliot_core::api::harness::is_codex_account_fence(&error) => Ok(()),
            Err(error) if error.code == ErrorCode::NativeNotDispatched => {
                self.defer_task_intent(
                    scope,
                    TaskIntentWork::Dispatch,
                    "task.revision_turn_deferred",
                    &error,
                )
                .await
            }
            Err(error) if error.code == ErrorCode::Unknown => {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "task.revision_turn_unconfirmed",
                    &[],
                    Some(&error),
                );
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    async fn defer_task_disk_reserve(&self, scope: &CommandScope, detail: String) -> Result<()> {
        self.defer_task_intent(
            scope,
            TaskIntentWork::Dispatch,
            "task.dispatch_disk_reserve",
            &Error::new(ErrorCode::InsufficientDiskSpace, detail),
        )
        .await
    }

    async fn defer_task_intent(
        &self,
        scope: &CommandScope,
        work: TaskIntentWork,
        log_kind: &str,
        error: &Error,
    ) -> Result<()> {
        let policy = self.secret_policy_snapshot();
        let error = error.clone().sanitized(&policy);
        let detail = format!("{}: {}", error.code, error.message);
        let detail = eliot_core::api::truncate_bytes(&detail, 512).0;
        let events = self
            .inner
            .store
            .defer_task_runtime_intent(scope, work, &detail)
            .await?;
        self.publish_locked(&events);
        // Start recovery can publish only an Owner wait, with no event.
        // Record the original launch error even when no plugin attached.
        if !events.is_empty() || log_kind == "task.launch_unconfirmed" {
            crate::logging::record(
                &policy,
                log_kind,
                &[
                    ("operation_id", &scope.op_id),
                    ("context_id", &scope.task),
                    ("attempt", &scope.attempt_id),
                ],
                Some(&error),
            );
        }
        Ok(())
    }

    pub(in crate::router) fn task_process_profile(
        &self,
        binding: &AcceptedRouteBinding,
        executable: &eliot_core::api::RouteExecutableIdentity,
    ) -> Result<Value> {
        let profile = self.route_profile_snapshot(&binding.harness, &binding.process_profile_id)?;
        self.prepare_task_profile(binding, executable, profile)
    }

    fn prepare_task_profile(
        &self,
        binding: &AcceptedRouteBinding,
        executable: &eliot_core::api::RouteExecutableIdentity,
        mut profile: Value,
    ) -> Result<Value> {
        let profile_revision = eliot_core::api::process_profile_revision(
            &profile,
            Some(&binding.process_profile_rev),
        )?;
        if profile_revision != binding.process_profile_rev {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task process profile changed after qualification",
            ));
        }
        profile["cmd"] = json!(executable.path);
        profile[AcceptedRouteBinding::SNAPSHOT_FIELD] = json!(binding);
        crate::config::capture_native_store_inputs(
            &mut profile,
            self.inner.stand_store_root.as_deref(),
        )?;
        crate::config::capture_build_inputs(&mut profile, |name| std::env::var_os(name))?;
        Ok(profile)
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
            // Their adapter verifies the qualified pair against its own session catalogue.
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
                    std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET,
                )
                .await?;
            }
        }
        Ok(profile)
    }

    async fn task_attempt_runtime(
        &self,
        intent: TaskRuntimeIntent,
        qualification: RouteQualificationBinding,
        executable: eliot_core::api::RouteExecutableIdentity,
        (workspace, handoff): (
            std::path::PathBuf,
            Option<eliot_store::TaskWorkspaceHandoff>,
        ),
        resume_session: Option<TaskNativeSession>,
        retained_profile: Option<Value>,
    ) -> Result<(TaskAttemptRuntime, Value)> {
        let workflow = self
            .inner
            .store
            .read(|snapshot| snapshot.workflow_definition())?
            .definition
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::BadState,
                    "no accepted workflow; Owner can use workflow.edit",
                )
            })?;
        let deadlines = RuntimeDeadlines::from(&workflow.limits);
        let binding = &intent.attempt.route_binding;
        // Retain only the qualified inputs, before capturing environment
        // values, native store readback and per-launch metadata.
        let snapshot = match retained_profile {
            Some(profile) => profile,
            None => self.route_profile_snapshot(&binding.harness, &binding.process_profile_id)?,
        };
        if self.secret_policy_snapshot().contains_value(&snapshot) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Task profile contains a credential",
            ));
        }
        let profile = self.prepare_task_profile(binding, &executable, snapshot.clone())?;
        let mut profile = self.resolve_task_profile(binding, profile).await?;
        let target_environment = Value::Object(crate::config::build_process_environment(&profile)?);
        crate::proxy::check_profile_ready(&profile)
            .await
            .map_err(|error| error.with_code(ErrorCode::ProfileError))?;
        // External native stores need separate profile readback. OpenCode
        // owns an isolated store addressed by the exact Attempt at launch.
        if eliot_core::api::HarnessCapabilities::of(&binding.harness)
            .frozen_store_environment
            .is_some()
        {
            let native_store = self
                .inner
                .plugin_host
                .profile_store(
                    profile.clone(),
                    workspace.to_str().ok_or_else(|| {
                        Error::new(ErrorCode::Invalid, "Task Workspace is not UTF-8")
                    })?,
                )
                .await?;
            if resume_session
                .as_ref()
                .is_some_and(|session| session.native_scope != native_store.binding.native_scope)
            {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "Task native session no longer matches the verified store",
                ));
            }
            profile["native_store_binding"] = json!(native_store.binding);
            if let Some(digest) = native_store.catalogue_digest {
                profile["native_launch_metadata"] =
                    json!({"command_id": intent.scope.op_id, "catalogue_digest": digest});
            }
        }
        crate::config::verify_stand_native_route(
            self.inner.stand_store_root.as_deref(),
            &binding.harness,
            &profile,
            target_environment.as_object(),
        )?;
        let fresh_start = intent.continuation.is_none() && resume_session.is_none();
        let handoff = handoff.filter(|_| fresh_start);
        let mut initial_input = if intent.attempt.role == AttemptRole::Reviewer {
            task_review_input(
                &self.inner.store,
                &self.inner.secrets,
                &workspace,
                &intent.scope,
            )
            .await?
        } else if intent.attempt.role == AttemptRole::Manager {
            let scope = &intent.scope;
            let context = self
                .inner
                .store
                .read(|snapshot| snapshot.task_manager_plan_context(scope))?;
            if self.secret_policy_snapshot().contains_value(&context) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "Task plan context contains a credential",
                ));
            }
            format!(
                "Read the Task definition below, including the original request and goal, and plan without editing project files. \
                 Use the managed Swarm MCP server to submit the full next set of children through task.plan. \
                 Use task_id {}, rev {}, gen {}, and attempt_id {}. \
                 Include the original criterion IDs each child covers. \
                 After an accepted_pending receipt, your plan is queued for application after this Attempt stops. \
                 Use the committed child outcomes and rejection findings below when updating a plan.\n\n{context}",
                scope.task,
                scope.rev,
                scope.r#gen,
                scope.attempt_id,
                context = eliot_core::fence_untrusted_text(&context.to_string()),
            )
        } else if intent.attempt.role == AttemptRole::Analyst {
            let (subject, evidence) = self
                .inner
                .store
                .read(|snapshot| snapshot.task_analysis_packet(&intent.scope))?;
            let mut subject = json!(subject);
            subject["kind"] = json!("analysis");
            let packet = json!({"subject":subject,"evidence":evidence});
            if self.secret_policy_snapshot().contains_value(&packet) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "Task analysis packet contains a credential",
                ));
            }
            format!(
                "Read .swarm/task.md. Analyze why the executor stalled, and propose a concrete next step. This is an analysis assignment. The Task Workspace and required checks use its frozen base; do not advise merging or rebasing onto newer main unless the packet records an integration rework with a required publication base. Submit task.verdict with kind=analysis, this exact subject, and your decision and evidence.\n\n{packet}"
            )
        } else if let Some(continuation) = intent.continuation {
            continuation
        } else {
            let findings = self
                .inner
                .store
                .read(|snapshot| snapshot.previous_review_findings(&intent.scope))?;
            if let Some(findings) = findings {
                let safe = self.secret_policy_snapshot().redact_text(&findings);
                format!(
                    "{TASK_INITIAL_INPUT}\n\nAddress the previous review findings before submitting done.\n\n{}",
                    eliot_core::fence_untrusted_text(&safe)
                )
            } else {
                TASK_INITIAL_INPUT.to_owned()
            }
        };
        if fresh_start
            && intent.attempt.role == AttemptRole::Executor
            && let Some(work) = self
                .inner
                .store
                .read(|store| store.task_integration_rework(&intent.scope))?
        {
            initial_input.push_str("\n\n");
            initial_input.push_str(&work.instructions());
        }
        if fresh_start
            && intent.attempt.role == AttemptRole::Executor
            && let Some(evidence) = self
                .inner
                .store
                .read(|snapshot| snapshot.previous_executor_failure(&intent.scope))?
        {
            let safe = self
                .secret_policy_snapshot()
                .redact_bounded(&evidence, 4096);
            initial_input.push_str(&format!(
                "\n\nPrevious executor evidence follows. Review it before continuing.\n\n{}",
                eliot_core::fence_untrusted_text(&safe)
            ));
        }
        if let Some(handoff) = handoff {
            initial_input.push_str(&format!(
                "\n\nTask handoff from executor Attempt {} (generation {}, revision {}). \
                 The verified handoff tip is {}. Inspect the retained Workspace and continue the remaining work \
                 using the current task card. The previous comparison base was {}.",
                handoff.source.attempt_id,
                handoff.source.r#gen,
                handoff.source_revision,
                handoff.tip,
                handoff.comparison_base,
            ));
        }
        let request = TaskAttemptRuntime {
            scope: intent.scope,
            role: intent.attempt.role,
            deadlines,
            qualification,
            executable,
            profile,
            workspace,
            target_environment,
            initial_turn_op_id: operation_id(),
            stop_op_id: operation_id(),
            initial_input,
            resume_session,
            external_adoption: intent.external_adoption.is_some(),
            retained_adopted_workspace: intent.adopted_attempt
                && intent.external_adoption.is_none(),
        };
        Ok((request, snapshot))
    }

    async fn refuse_task_start_input(
        &self,
        scope: &CommandScope,
        failure: TaskStartInputError,
    ) -> Result<()> {
        if transient_admission_change(&failure.error) {
            return Ok(());
        }
        let refusal = failure
            .route_wait
            .map_or(TaskLaunchRefusal::Other, TaskLaunchRefusal::LocalRoute);
        self.refuse_task_start(scope, refusal, None, &failure.error)
            .await
    }

    async fn refuse_task_start(
        &self,
        scope: &CommandScope,
        refusal: TaskLaunchRefusal<'_>,
        auth_exit: Option<(eliot_core::ProcessIdentity, i64, bool)>,
        error: &Error,
    ) -> Result<()> {
        let auth_process_exit = auth_exit
            .as_ref()
            .map(|(identity, observed_at_ms, drained)| (identity, *observed_at_ms, *drained));
        let detail;
        let refusal = if error.failure_where.as_deref()
            == Some(eliot_store::TASK_ADOPTION_PROJECT_DRIFT)
        {
            TaskLaunchRefusal::AdoptionProject
        } else if auth_process_exit.is_some() {
            TaskLaunchRefusal::Provider(ProviderRestrictionKind::Auth)
        } else if let Some(kind) = task_provider_launch_failure(error) {
            TaskLaunchRefusal::Provider(kind)
        } else if refusal == TaskLaunchRefusal::Other
            && matches!(
                error.code,
                ErrorCode::UnsupportedEffort | ErrorCode::UnknownModel | ErrorCode::ProfileError
            )
        {
            detail = self
                .secret_policy_snapshot()
                .redact_bounded(&error.message, 512);
            TaskLaunchRefusal::Profile(&detail)
        } else {
            refusal
        };
        self.prepare_task_routing().await?;
        let settled = {
            let mut store = self.inner.store.admission().await;
            match store.settle_task_launch_refused(
                scope,
                refusal,
                auth_process_exit,
                NativeWorkEvidence::ConfirmedAbsent,
                &operation_id(),
                now_ms(),
            ) {
                Ok(change) => {
                    self.publish_locked(&change.events);
                    change.value
                }
                Err(error) if transient_admission_change(&error) => return Ok(()),
                Err(error) => return Err(error),
            }
        };
        if settled && let Some((identity, _, _)) = auth_exit {
            self.inner.plugin_host.retire_task_plugin(scope, &identity).await;
        }
        crate::logging::record(
            &self.secret_policy_snapshot(),
            "task.launch_refused",
            &[("context_id", &scope.task), ("attempt", &scope.attempt_id)],
            Some(error),
        );
        Ok(())
    }

    async fn claim_ready_task(&self, task: TaskClaimCandidate) -> Result<()> {
        let mut blocked = Vec::new();
        let input = self
            .task_claim_input(&task, Some(AttemptRole::Executor), Some(&mut blocked))
            .await?;
        self.prepare_task_routing().await?;
        let mut store = self.inner.store.admission().await;
        match store.claim_task(input, blocked, now_ms()) {
            Ok(change) => self.publish_locked(&change.events),
            Err(error) if transient_admission_change(&error) => return Ok(()),
            Err(error) => return Err(error),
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
                "External Task adoption requires a qualified local Muse route",
            ));
        }
        self.ensure_disk_reserve_for_new_claim(project_id).await?;
        crate::project_registration::verify_project_registration(&self.inner.data_root, &project)
            .await?;
        let qualification = self.task_route_qualification(&route, false).await?;
        let binding = qualification.accepted_route(routes_rev).ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Adoption requires a complete Task route qualification",
            )
        })?;
        let executable = qualification.target.executable.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Qualified Muse executable evidence is missing",
            )
        })?;
        if crate::adhoc::uses_qualified_executable(&binding.harness) {
            crate::adhoc::verify_qualified_executable(
                executable,
                std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET,
            )
            .await?;
        }
        let profile = self.task_process_profile(&binding, executable)?;
        crate::config::build_verified_process_environment(
            self.inner.stand_store_root.as_deref(),
            &binding.harness,
            &profile,
        )?;
        let profile = self.resolve_task_profile(&binding, profile).await?;
        crate::proxy::check_profile_ready(&profile).await?;
        self.inner
            .plugin_host
            .probe_external_task_session(
                profile,
                &project.checkout,
                &request.native,
                &binding.model,
            )
            .await?;
        Ok((
            project,
            TaskClaimInput {
                task_id: request.id.clone(),
                expected_rev: 1,
                op_id: operation_id(),
                attempt_id: operation_id(),
                route_binding: Some(binding),
                qualification_binding: Some(qualification),
                external_blockers: Vec::new(),
            },
        ))
    }

    async fn reconcile_retained_route(&self, intent: &TaskRuntimeIntent) -> Result<()> {
        let id = intent.attempt.route_binding.route_id.clone();
        let route = match self
            .read_snapshot(move |store| store.selected_route(&id))
            .await
        {
            Ok(route) => route,
            Err(error) if error.code == ErrorCode::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        let qualification = match self.task_start_qualification(&route, intent).await {
            Ok((qualification, _)) => qualification,
            Err(error) if error.code == ErrorCode::ProfileError => return Ok(()),
            Err(error) => return Err(error),
        };

        let events = self
            .inner
            .store
            .continue_task_retained_route(&intent.scope, &qualification)
            .await?;
        self.publish_locked(&events);
        Ok(())
    }

    async fn reconcile_task_executor_replacement(&self, task: TaskClaimCandidate) -> Result<()> {
        let refusal = self
            .inner
            .store
            .read(|snapshot| snapshot.task_cyber_policy_refusal(&task.task_id))?;
        let (input, events) = {
            let input = self
                .task_claim_input(&task, Some(AttemptRole::Executor), None)
                .await?;
            self.prepare_task_routing().await?;
            let mut store = self.inner.store.admission().await;
            let events = store.reconcile_task_replacement(&input, now_ms())?;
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
        let eligible = self.cyber_policy_fallbacks(&refusal.route_id).await?;
        routes.retain(|(_, route)| eligible.iter().any(|(allowed, _)| allowed.id == route.id));
        Ok(routes)
    }

    async fn claim_task_manager(&self, task: TaskClaimCandidate, needs_owner: bool) -> Result<()> {
        let request = TaskManagerStartRequest {
            id: operation_id(),
            task_id: task.task_id.clone(),
            expected_rev: task.rev,
        };
        match self
            .submit_task_manager(None, &request, &task, needs_owner)
            .await
        {
            Ok(_) => Ok(()),
            Err(error) if transient_admission_change(&error) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub(in crate::router) async fn admit_task_manager(
        &self,
        principal: &Principal,
        request: &TaskManagerStartRequest,
    ) -> Result<TaskManagerStartResponse> {
        request.validate()?;
        let caller = principal.admission_caller();
        let (task, needs_owner) = {
            use crate::rpc_latency::ManagerStart;
            let mut store = self.inner.store.admission().await;
            store.ensure_task_control_durable()?;
            match store.manager_start(&caller, request)? {
                ManagerStart::Ready(ready) => ready,
                ManagerStart::Replay(receipt) => return Ok(*receipt),
            }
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
            .task_claim_input(task, (!needs_owner).then_some(AttemptRole::Manager), None)
            .await?;
        let mut store = self.inner.store.admission().await;
        store.ensure_task_control_durable()?;
        let change = store.admit_task_manager(caller.as_ref(), request, &input, now_ms())?;
        self.publish_locked(&change.events);
        Ok(change.value)
    }

    // Qualification reads are advisory snapshots; the synchronous claim
    // transaction rechecks the exact fence. All external discovery runs
    // before it, and the commit uses a fresh admission so unrelated
    // writes cannot invalidate the proposal.
    async fn task_claim_input(
        &self,
        task: &TaskClaimCandidate,
        role: Option<AttemptRole>,
        mut claim_waits: Option<&mut Vec<(AcceptedRouteBinding, RouteQualificationBinding)>>,
    ) -> Result<TaskClaimInput> {
        let mut input = TaskClaimInput {
            task_id: task.task_id.clone(),
            expected_rev: task.rev,
            op_id: operation_id(),
            attempt_id: operation_id(),
            route_binding: None,
            qualification_binding: None,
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
        if role == AttemptRole::Executor {
            self.prepare_task_routing().await?;
        }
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
                if claim_waits.is_none() {
                    let mut store = self.inner.store.admission().await;
                    let events = store.activate_task_provider_wait(&task.task_id, now_ms())?;
                    self.publish_locked(&events);
                    if store.activate_task_manager_provider_wait(&task.task_id, now_ms())? {
                        return Ok(input);
                    }
                }
                input.external_blockers.push(ClaimBlocker {
                        reason: ClaimBlockerReason::Definition,
                        blocking_ids: vec![task.project_id.clone()],
                        retry_at_ms: None,
                        detail: Some(if role == AttemptRole::Executor {
                            "Check the Task class in Settings > Routing. Add a Project-allowed profile with a matching Task route, concrete model and account. Qualify it with `swarm routes qualify <id>`. Provider replacements need a later profile in the same class.".into()
                        } else {
                            "Configure a unique highest-priority Project manager route and its fallbacks, then run `swarm routes qualify <id>`.".into()
                        }),
                    });
            }
            Ok(routes) => {
                let mut route_errors = Vec::new();
                for (revision, route) in routes {
                    match self.task_route_qualification(&route, true).await {
                        Ok(qualification) => {
                            let Some(binding) = qualification.accepted_route(revision) else {
                                route_errors.push(ClaimBlocker {
                                    reason: ClaimBlockerReason::RouteQualification,
                                    blocking_ids: vec![route.id.clone()],
                                    retry_at_ms: Some(now_ms().saturating_add(5_000)),
                                    detail: Some(
                                        "The qualified Task route has no complete accepted binding."
                                            .to_owned(),
                                    ),
                                });
                                continue;
                            };
                            {
                                let store = self.inner.store.readers().snapshot()?;
                                if !store.task_route_is_qualified(&binding, &qualification)? {
                                    route_errors.push(self.task_claim_route_error(
                                        route.id,
                                        &Error::new(
                                            ErrorCode::ProfileError,
                                            "Task route is stale or unqualified",
                                        ),
                                    ));
                                    continue;
                                }
                                if let Some(blocker) = store.task_route_blocker(&binding)? {
                                    if let Some(waits) = claim_waits.as_deref_mut() {
                                        waits.push((binding, qualification));
                                    } else {
                                        route_errors.push(blocker);
                                    }
                                    continue;
                                }
                            }
                            if role == AttemptRole::Executor {
                                // A stale executable or failed live probe may still
                                // have a previously qualified record in Store.
                                input.external_blockers = route_errors
                                    .into_iter()
                                    .filter(|error| {
                                        error.reason == ClaimBlockerReason::RouteQualification
                                    })
                                    .collect();
                            }
                            // A higher-priority route may have become available
                            // during fallback discovery. Commit the first live choice.
                            if let Some(waits) = claim_waits.as_deref_mut()
                                && !waits.is_empty()
                            {
                                waits.push((binding, qualification));
                            } else {
                                input.route_binding = Some(binding);
                                input.qualification_binding = Some(qualification);
                            }
                            return Ok(input);
                        }
                        Err(error) => {
                            route_errors.push(self.task_claim_route_error(route.id, &error));
                        }
                    }
                }
                input.external_blockers = route_errors;
                if claim_waits.is_none() {
                    let mut store = self.inner.store.admission().await;
                    let events = store.activate_task_provider_wait(&task.task_id, now_ms())?;
                    self.publish_locked(&events);
                }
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
        let error = error.clone().sanitized(&self.secret_policy_snapshot());
        let detail = format!("{}: {}", error.code, error.message);
        ClaimBlocker {
            reason: ClaimBlockerReason::RouteQualification,
            blocking_ids: vec![id],
            retry_at_ms: Some(now_ms().saturating_add(5_000)),
            detail: Some(eliot_core::api::truncate_bytes(&detail, 512).0.to_owned()),
        }
    }

    /// Enforce the adapter's Task-only shell prerequisites against the resolved
    /// profile snapshot, mirroring the start-time refusal before a Task is
    /// admitted: Task operations run through the native shell, so an explicit
    /// `pass_agent_identity_to_shell = false` cannot serve Tasks on adapters
    /// that require shell identity, and only declared Task-qualified
    /// `permissions` values qualify where the adapter scopes them. A profile
    /// the snapshot cannot resolve is left to the route doctor.
    fn task_shell_prerequisite(
        capabilities: &eliot_core::api::HarnessCapabilities,
        snapshot: &Value,
    ) -> Result<()> {
        if capabilities.task_route_requires_shell_identity
            && snapshot
                .get("pass_agent_identity_to_shell")
                .and_then(Value::as_bool)
                == Some(false)
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task routes require Attempt-scoped Swarm CLI access in the native shell",
            ));
        }
        if let Some(allowed) = capabilities.task_route_qualified_permissions
            && snapshot
                .get("permissions")
                .and_then(Value::as_str)
                .is_none_or(|value| !allowed.contains(&value))
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!(
                    "Task routes are qualified only for {} profiles",
                    allowed.join(", ")
                ),
            ));
        }
        Ok(())
    }

    async fn task_start_qualification(
        &self,
        route: &RouteDefinition,
        intent: &TaskRuntimeIntent,
    ) -> Result<(RouteQualificationBinding, Option<Value>)> {
        let retained = intent
            .retained_resume
            .then_some(&intent.attempt.route_binding);
        let profile = match retained {
            Some(binding) => self
                .inner
                .store
                .read(|snapshot| snapshot.task_resume_profile(binding))?,
            None => None,
        };
        let (binding, status) = self
            .inspect_task_route(route, retained, profile.clone())
            .await?;
        if status != RouteQualificationStatus::Qualified {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task route qualification is no longer current",
            ));
        }
        Ok((binding, profile))
    }

    pub(in crate::router) async fn task_route_qualification(
        &self,
        route: &RouteDefinition,
        requalify_stale: bool,
    ) -> Result<RouteQualificationBinding> {
        let (binding, status) = self.inspect_task_route(route, None, None).await?;
        if status == RouteQualificationStatus::Stale && requalify_stale {
            let request = RouteQualifyRequest {
                id: operation_id(),
                route_id: route.id.clone(),
            };
            // The claim transaction owns Task blocker notices, including refusals
            // that were already recorded by the route doctor.
            return Ok(self.requalify_route(&request, None, false).await?.binding);
        }
        Ok(binding)
    }

    /// Reinspect file and profile identity through the selected route doctor.
    /// Store rechecks the same binding again inside the admission transaction.
    /// Adapters with Task shell prerequisites enforce them up front; ordinary
    /// chat never flows through this Task-only path, and no permission
    /// broadening is suggested here.
    async fn inspect_task_route(
        &self,
        route: &RouteDefinition,
        retained: Option<&AcceptedRouteBinding>,
        profile: Option<Value>,
    ) -> Result<(RouteQualificationBinding, RouteQualificationStatus)> {
        let capabilities = eliot_core::api::HarnessCapabilities::of(&route.harness);
        let mut profile = profile;
        if capabilities.task_route_requires_shell_identity
            || capabilities.task_route_qualified_permissions.is_some()
        {
            profile = profile.or_else(|| {
                self.route_profile_snapshot(&route.harness, route.qualification_profile())
                    .ok()
            });
            if let Some(snapshot) = &profile {
                Self::task_shell_prerequisite(&capabilities, snapshot)?;
            }
        }
        let saved = {
            let store = self.inner.store.readers().snapshot()?;
            match retained {
                Some(binding) => store.task_resume_qualification(binding)?,
                None => store.route_qualification(&route.id)?,
            }
        };
        let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
        let router = self.clone();
        let needs_owner = route.harness == cloud::HARNESS
            || crate::adhoc::uses_qualified_executable(&route.harness);
        let qualified = saved.as_ref().map(|record| record.binding.target.clone());
        let route = route.clone();
        let target = crate::adhoc::blocking_discovery(deadline, move || {
            router.route_qualification_target(&route, qualified.as_ref(), profile, deadline)
        })
        .await??;
        let binding = RouteQualificationBinding {
            target,
            version: saved
                .as_ref()
                .and_then(|record| record.binding.version.clone()),
            task_hook_config: saved
                .as_ref()
                .and_then(|record| record.binding.task_hook_config),
        };
        let status = if retained.is_some() {
            saved.map_or(RouteQualificationStatus::Stale, |record| {
                record.status_for(&binding)
            })
        } else {
            self.inner
                .store
                .read(|snapshot| snapshot.check_route_qualification(&binding))?
        };
        if needs_owner
            && (status != RouteQualificationStatus::Qualified
                || binding
                    .target
                    .executable
                    .as_ref()
                    .is_none_or(|executable| executable.sha256.is_none()))
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "the Task route requires an explicit Owner `swarm routes qualify`",
            ));
        }
        Ok((binding, status))
    }
}

fn task_event_key(event: &Event) -> Option<&str> {
    if event.kind == "turn.completed" && event.agent.is_none() {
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

fn emergency_task_stop(
    store: &impl crate::rpc_latency::StoreChecks,
    scope: &CommandScope,
) -> Result<Option<TaskRuntimeIntent>> {
    if store.is_write_faulted() {
        return Ok(None);
    }
    let Some(intent) = store.task_runtime_intent(scope)? else {
        return Ok(None);
    };
    if intent.intent_kind != TaskIntentKind::Stop
        || intent.recovery_start.is_some()
        || intent.process_identity.is_none()
    {
        return Ok(None);
    }
    // Cancellation and a retained Owner pause can stop the exact current
    // Runtime while their control records await durability.
    let (task, _) = store.task_definition(&scope.task)?;
    let (current, _) = store.task_execution_projection(&scope.task)?;
    let Some(attempt) = current else {
        return Ok(None);
    };
    let allowed = match task.status {
        TaskStatus::Cancelled => scope.validate_owner(&attempt).is_ok(),
        TaskStatus::Held if task.held_reason.as_deref() == Some("blocked:owner_stop") => {
            scope.validate_for(&attempt).is_ok()
                && store.retained_owner_pause_for_stop(scope, task.rev)?
        }
        _ => false,
    };
    Ok(allowed.then_some(intent))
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

fn task_provider_launch_failure(error: &Error) -> Option<ProviderRestrictionKind> {
    Some(match error.code {
        ErrorCode::AuthRequired
        | ErrorCode::AuthenticationFailed
        | ErrorCode::ProviderUnauthorized => ProviderRestrictionKind::Auth,
        ErrorCode::QuotaExhausted => ProviderRestrictionKind::Quota,
        ErrorCode::RateLimited => ProviderRestrictionKind::RateLimit,
        ErrorCode::ModelUnavailable | ErrorCode::NativeModelUnavailable => {
            ProviderRestrictionKind::ModelRemoved
        }
        ErrorCode::ModelNotFound if error.origin == Some(FailureOrigin::Provider) => {
            ProviderRestrictionKind::ModelRemoved
        }
        ErrorCode::ModelMismatch => ProviderRestrictionKind::ModelMismatch,
        _ if error.origin == Some(FailureOrigin::Provider) => {
            return ProviderRestrictionKind::inferred_outage(Some(error.code.as_str()));
        }
        _ => return None,
    })
}

/// Keeps a start operation in the router's sender set for exactly as long as
/// its sender runs in this daemon.
struct TaskStartSender<'a> {
    senders: &'a std::sync::Mutex<HashSet<String>>,
    op_id: String,
}

impl<'a> TaskStartSender<'a> {
    fn register(senders: &'a std::sync::Mutex<HashSet<String>>, op_id: &str) -> Self {
        senders.lock_recover().insert(op_id.to_owned());
        Self {
            senders,
            op_id: op_id.to_owned(),
        }
    }
}

impl Drop for TaskStartSender<'_> {
    fn drop(&mut self) {
        self.senders.lock_recover().remove(&self.op_id);
    }
}

/// The outcome of settling a start that never recorded a process.
enum UnspawnedStart {
    Settled,
    /// No evidence left can prove that the start did no native work.
    Unprovable(Error),
}
