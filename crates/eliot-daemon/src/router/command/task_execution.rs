//! Dispatches committed Task Attempt intents and schedules ready direct Tasks.

use crate::common::now_ms;
use crate::router::Router;
use crate::router::plugin_host::{TaskAttemptRuntime, TaskRuntimeState};
use eliot_core::api::{
    HarnessCapabilities, RouteDefinition, RouteQualificationBinding, RouteQualificationStatus,
    RouteQualifyRequest,
};
use eliot_core::{
    AcceptedRouteBinding, ClaimBlocker, ClaimBlockerReason, CommandScope, Error, ErrorCode, Event,
    NativeWorkEvidence, Result, TaskNativeSession, TaskRevisionAck, TaskRevisionChangedParams,
};
use eliot_store::{TaskClaimInput, TaskIntentKind, TaskRuntimeIntent, TaskStopProof};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::Duration;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until};
use ulid::Ulid;

const BATCH: usize = 32;
const DISPATCH_LIMIT: usize = 4;
const TASK_INITIAL_INPUT: &str = "Read .swarm/task.md and carry out the task in this workspace. Keep the task file outside your changes.";

impl Router {
    pub(crate) async fn run_task_scheduler(
        &self,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut events = self.subscribe_rule_events();
        let mut configuration = self.launch_arbitration_receiver();
        self.recover_task_starts().await?;
        self.archive_stopped_task_workspaces().await?;
        let mut workers = JoinSet::new();
        let mut in_flight = HashSet::new();
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            self.expire_task_claims().await?;
            self.claim_ready_tasks(&shutdown).await?;
            self.dispatch_task_intents(&mut workers, &mut in_flight)
                .await?;
            let deadline = self.inner.store.lock().await.next_task_scheduler_deadline(
                now_ms(),
                &in_flight,
                workers.len() < DISPATCH_LIMIT,
            )?;
            tokio::select! {
                wake = wait_for_task_scheduler(&mut events, &mut configuration, &mut shutdown, deadline) => wake?,
                worker = workers.join_next(), if !workers.is_empty() => {
                    let (attempt, result) = worker.expect("a nonempty dispatch set").map_err(|_| {
                        Error::new(ErrorCode::Internal, "Task dispatcher worker did not complete")
                    })?;
                    in_flight.remove(&attempt);
                    result?;
                }
            }
        }
    }

    async fn recover_task_starts(&self) -> Result<()> {
        let mut after = None;
        loop {
            let intents = self
                .inner
                .store
                .lock()
                .await
                .task_runtime_recovery_intents(after.as_deref(), BATCH)?;
            if intents.is_empty() {
                break;
            }
            for intent in intents {
                self.reconcile_task_start(&intent).await?;
                after = Some(intent.scope.op_id);
            }
        }
        self.inner
            .store
            .lock()
            .await
            .rearm_task_planned_claims_on_boot(now_ms())?;
        Ok(())
    }

    async fn reconcile_task_start(&self, intent: &TaskRuntimeIntent) -> Result<()> {
        let mut readback_scope = None;
        let proof = if intent.process_identity.is_some() {
            let readback = self.inner.store.lock().await.plan_task_start_readback(
                &intent.scope,
                &operation_id(),
                now_ms(),
            )?;
            readback_scope = Some(readback.scope.clone());
            match self.inner.plugin_host.recover_task_custody(&readback).await {
                Ok(receipt)
                    if matches!(
                        receipt.state,
                        TaskRuntimeState::Ready | TaskRuntimeState::Stopped
                    ) =>
                {
                    receipt
                        .process
                        .map(|identity| TaskStopProof::ProcessExited {
                            identity,
                            exit_code: None,
                            observed_at_ms: now_ms(),
                        })
                }
                Ok(_) | Err(_) => None,
            }
        } else {
            None
        };
        let mut store = self.inner.store.lock().await;
        if proof.is_none()
            && let Some(scope) = readback_scope
        {
            let events =
                store.mark_task_custody_unknown(&scope, TaskIntentKind::Readback, now_ms())?;
            self.publish_locked(&events);
        }
        let change = store.settle_task_start_recovery(
            &intent.scope,
            proof,
            &operation_id(),
            &operation_id(),
            now_ms(),
        )?;
        self.publish_locked(&change.events);
        Ok(())
    }

    async fn expire_task_claims(&self) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        for scope in store.due_task_claim_expirations(now_ms(), BATCH)? {
            let change = store.expire_task_claim(&scope, &operation_id(), now_ms())?;
            self.publish_locked(&change.events);
        }
        Ok(())
    }

    async fn dispatch_task_intents(
        &self,
        workers: &mut JoinSet<(String, Result<()>)>,
        in_flight: &mut HashSet<String>,
    ) -> Result<()> {
        if workers.len() == DISPATCH_LIMIT {
            return Ok(());
        }
        let intents = self.inner.store.lock().await.pending_task_runtime_intents(
            BATCH,
            now_ms(),
            in_flight,
        )?;
        for intent in intents {
            let attempt = intent.scope.attempt_id.clone();
            if in_flight.insert(attempt.clone()) {
                let router = self.clone();
                workers.spawn(async move { (attempt, router.dispatch_task_intent(intent).await) });
                if workers.len() == DISPATCH_LIMIT {
                    break;
                }
            }
        }
        Ok(())
    }

    async fn dispatch_task_intent(&self, intent: TaskRuntimeIntent) -> Result<()> {
        match intent.intent_kind {
            TaskIntentKind::Start => self.dispatch_task_start(intent).await,
            TaskIntentKind::Stop => {
                if let Some(workspace) = &intent.workspace
                    && let Err(error) = self
                        .inner
                        .workspaces
                        .reconcile_revoked_task_workspace(&intent.scope, workspace)
                        .await
                {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "task.workspace_stop_unconfirmed",
                        &[],
                        Some(&error),
                    );
                }
                let scope = intent.scope;
                match self.inner.plugin_host.stop_task(scope.clone()).await {
                    Ok(receipt)
                        if receipt.scope == scope && receipt.state == TaskRuntimeState::Stopped =>
                    {
                        self.archive_stopped_task_workspaces().await
                    }
                    Ok(_) => Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task stop receipt did not match its scope",
                    )),
                    Err(failure) => {
                        if failure.receipt.scope != scope {
                            return Err(Error::new(
                                ErrorCode::SourceIntegrity,
                                "Task stop failure did not match its scope",
                            ));
                        }
                        if failure.receipt.state == TaskRuntimeState::CustodyRetained {
                            let mut store = self.inner.store.lock().await;
                            let events = store.mark_task_custody_unknown(
                                &scope,
                                TaskIntentKind::Stop,
                                now_ms(),
                            )?;
                            self.publish_locked(&events);
                        }
                        crate::logging::record(
                            &self.secret_policy_snapshot(),
                            "task.stop_unconfirmed",
                            &[],
                            Some(&failure.error),
                        );
                        Ok(())
                    }
                }
            }
            TaskIntentKind::Readback => self.reconcile_task_start(&intent).await,
            TaskIntentKind::RevisionChanged => self.dispatch_task_revision(intent).await,
        }
    }

    async fn archive_stopped_task_workspaces(&self) -> Result<()> {
        let archives = self
            .inner
            .store
            .lock()
            .await
            .pending_task_workspace_archives(BATCH)?;
        for workspace in archives {
            let scope = workspace.scope.clone();
            match self
                .inner
                .workspaces
                .archive_task_workspace(workspace)
                .await
            {
                Ok(oid) => self
                    .inner
                    .store
                    .lock()
                    .await
                    .record_task_workspace_archive(&scope, &oid, now_ms())?,
                Err(error) => crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "task.workspace_archive_unconfirmed",
                    &[],
                    Some(&error),
                ),
            }
        }
        Ok(())
    }

    async fn dispatch_task_start(&self, intent: TaskRuntimeIntent) -> Result<()> {
        let scope = intent.scope.clone();
        if matches!(
            intent.dispatch_state,
            eliot_store::TaskDispatchState::Sending | eliot_store::TaskDispatchState::Unknown
        ) && self.edited_start_is_superseded(&intent).await?
        {
            return self.reconcile_edited_task_start(&intent).await;
        }
        let (qualification, project, task_md) = match self.task_start_inputs(&intent).await {
            Ok(inputs) => inputs,
            Err(error) if transient_admission_change(&error) => return Ok(()),
            Err(error) => return self.refuse_task_start(&scope, true, &error).await,
        };
        let workspace = match self
            .inner
            .workspaces
            .prepare_task_workspace(&scope, &project, intent.workspace.clone(), &task_md)
            .await
        {
            Ok(workspace) => workspace,
            Err(error) if transient_admission_change(&error) => return Ok(()),
            Err(error) => return self.refuse_task_start(&scope, false, &error).await,
        };
        let Some(executable) = qualification.target.executable.clone() else {
            let error = Error::new(
                ErrorCode::ProfileError,
                "Qualified executable evidence is missing",
            );
            return self.refuse_task_start(&scope, true, &error).await;
        };
        let request = match self
            .task_attempt_runtime(intent, qualification, executable, workspace)
            .await
        {
            Ok(request) => request,
            Err(error) => return self.refuse_task_start(&scope, true, &error).await,
        };
        let sending = self.inner.store.lock().await.begin_task_start(
            &scope,
            &request.qualification,
            &request.executable,
            now_ms(),
        );
        match sending {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(error) if is_task_route_failure(&error) => {
                return self.refuse_task_start(&scope, true, &error).await;
            }
            Err(error) => return Err(error),
        }
        match self.inner.plugin_host.start_task(request).await {
            Ok(receipt) if receipt.scope == scope && receipt.state == TaskRuntimeState::Ready => {
                Ok(())
            }
            Ok(_) => Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task start receipt did not match its scope",
            )),
            Err(failure) if failure.receipt.state == TaskRuntimeState::Refused => {
                let route_failure = is_task_route_failure(&failure.error);
                self.refuse_task_start(&scope, route_failure, &failure.error)
                    .await
            }
            Err(failure) => {
                let mut store = self.inner.store.lock().await;
                let change =
                    store.mark_task_start_unknown(&scope, NativeWorkEvidence::Unknown, now_ms())?;
                self.publish_locked(&change.events);
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "task.launch_unconfirmed",
                    &[],
                    Some(&failure.error),
                );
                Ok(())
            }
        }
    }

    async fn task_start_inputs(
        &self,
        intent: &TaskRuntimeIntent,
    ) -> Result<(
        RouteQualificationBinding,
        eliot_core::api::ProjectRegistrationView,
        String,
    )> {
        let task_md = self.task_card_for_intent(intent).await?;
        let (project, route) = {
            let store = self.inner.store.lock().await;
            let project = store
                .get_project_registration("owner", &intent.project_id)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::ProfileError,
                        "Task Project registration is unavailable",
                    )
                })?;
            let route = store.selected_route(&intent.attempt.route_binding.route_id)?;
            (project, route)
        };
        let qualification = self.task_route_qualification(&route, false).await?;
        if intent.qualification_binding.as_ref() != Some(&qualification)
            || accepted_task_route(intent.attempt.route_binding.routes_rev, &qualification).as_ref()
                != Some(&intent.attempt.route_binding)
            || self
                .inner
                .store
                .lock()
                .await
                .check_route_qualification(&qualification)?
                != RouteQualificationStatus::Qualified
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task route qualification is no longer current",
            ));
        }
        Ok((qualification, project, task_md))
    }

    async fn edited_start_is_superseded(&self, intent: &TaskRuntimeIntent) -> Result<bool> {
        let (task, _) = self
            .inner
            .store
            .lock()
            .await
            .task_definition(&intent.scope.task)?;
        Ok(task.rev > intent.scope.rev)
    }

    /// Render the Store definition fenced by this exact TaskAttempt revision.
    /// Initial start and revision.changed use the same card renderer, while
    /// updates additionally refuse a stale/current-definition mismatch.
    async fn task_card_for_intent(&self, intent: &TaskRuntimeIntent) -> Result<String> {
        let (task, definition) = {
            let store = self.inner.store.lock().await;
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
        let scope = intent.scope.clone();
        match self.inner.plugin_host.read_live_task_start(&scope).await {
            Ok(Some(session)) => {
                if let Err(error) = session.validate() {
                    let events = self
                        .inner
                        .store
                        .lock()
                        .await
                        .defer_edited_task_start(&scope, now_ms())?;
                    self.publish_locked(&events);
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "task.edited_start_readback_invalid",
                        &[],
                        Some(&error),
                    );
                    return Ok(());
                }
                let change = self.inner.store.lock().await.record_task_native_session(
                    &scope,
                    &session.native_scope,
                    &session.native_ref,
                    now_ms(),
                )?;
                self.publish_locked(&change.events);
            }
            Ok(None) => {
                let events = self
                    .inner
                    .store
                    .lock()
                    .await
                    .defer_edited_task_start(&scope, now_ms())?;
                self.publish_locked(&events);
            }
            Err(error) => {
                let events = self
                    .inner
                    .store
                    .lock()
                    .await
                    .defer_edited_task_start(&scope, now_ms())?;
                self.publish_locked(&events);
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "task.edited_start_readback_deferred",
                    &[],
                    Some(&error),
                );
            }
        }
        Ok(())
    }

    async fn dispatch_task_revision(&self, intent: TaskRuntimeIntent) -> Result<()> {
        let scope = intent.scope.clone();
        if intent.dispatch_state == eliot_store::TaskDispatchState::Applied {
            return self.send_task_revision_initial_turn(&scope).await;
        }
        if !matches!(
            intent.dispatch_state,
            eliot_store::TaskDispatchState::Planned
                | eliot_store::TaskDispatchState::Sending
                | eliot_store::TaskDispatchState::Unknown
        ) {
            return Ok(());
        }
        let params = if intent.dispatch_state == eliot_store::TaskDispatchState::Planned {
            match self.inner.plugin_host.task_revision_ready(&scope).await {
                Ok(true) => {}
                Ok(false) => {
                    let events = self.inner.store.lock().await.defer_task_revision(
                        &scope,
                        false,
                        now_ms(),
                    )?;
                    self.publish_locked(&events);
                    return Ok(());
                }
                Err(error) => {
                    return self
                        .defer_task_revision(
                            &scope,
                            false,
                            "task.revision_readiness_deferred",
                            &error,
                        )
                        .await;
                }
            }
            let task_md = match self.task_card_for_intent(&intent).await {
                Ok(task_md) => task_md,
                Err(error) => {
                    return self
                        .defer_task_revision(&scope, false, "task.revision_card_deferred", &error)
                        .await;
                }
            };
            if let Err(error) = self
                .inner
                .workspaces
                .refresh_task_workspace_card(&intent, &task_md)
                .await
            {
                return self
                    .defer_task_revision(&scope, false, "task.revision_workspace_deferred", &error)
                    .await;
            }
            let params = TaskRevisionChangedParams {
                scope: scope.clone(),
                task_md_digest: eliot_core::task_revision_digest(task_md.as_bytes()),
            };
            if !self
                .inner
                .store
                .lock()
                .await
                .begin_task_revision(&params, now_ms())?
            {
                return Ok(());
            }
            params
        } else {
            TaskRevisionChangedParams {
                scope: scope.clone(),
                task_md_digest: intent.revision_digest.clone().ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task revision intent has no frozen card digest",
                    )
                })?,
            }
        };

        if intent.dispatch_state == eliot_store::TaskDispatchState::Planned {
            match self.inner.plugin_host.apply_task_revision(&params).await {
                Ok(ack) => self.settle_task_revision(&params, Some(ack)).await,
                Err(error) => {
                    self.defer_task_revision(&scope, true, "task.revision_unconfirmed", &error)
                        .await
                }
            }
        } else {
            match self.inner.plugin_host.read_task_revision(&params).await {
                Ok(Some(ack)) => self.settle_task_revision(&params, Some(ack)).await,
                Ok(None) => self.settle_task_revision(&params, None).await,
                Err(error) => {
                    self.defer_task_revision(&scope, true, "task.revision_unconfirmed", &error)
                        .await
                }
            }
        }
    }

    async fn settle_task_revision(
        &self,
        params: &TaskRevisionChangedParams,
        ack: Option<TaskRevisionAck>,
    ) -> Result<()> {
        if let Some(ack) = ack.as_ref()
            && (ack.scope != params.scope || ack.task_md_digest != params.task_md_digest)
        {
            let error = Error::new(
                ErrorCode::SourceIntegrity,
                "Task revision receipt does not match its committed operation",
            );
            return self
                .defer_task_revision(&params.scope, true, "task.revision_unconfirmed", &error)
                .await;
        }
        let change =
            self.inner
                .store
                .lock()
                .await
                .settle_task_revision(params, ack.as_ref(), now_ms())?;
        self.publish_locked(&change.events);
        if change.value {
            self.send_task_revision_initial_turn(&params.scope).await?;
        }
        Ok(())
    }

    async fn send_task_revision_initial_turn(&self, scope: &CommandScope) -> Result<()> {
        let turn_op_id = format!("task-turn-{}", scope.op_id);
        if !self
            .inner
            .store
            .lock()
            .await
            .begin_task_initial_turn(scope, &turn_op_id, now_ms())?
        {
            return Ok(());
        }
        let turn_id = match self
            .inner
            .plugin_host
            .send_task_revision_turn(scope, TASK_INITIAL_INPUT)
            .await
        {
            Ok(turn_id) => turn_id,
            Err(error) => {
                self.inner
                    .store
                    .lock()
                    .await
                    .mark_task_turn_unknown(scope, now_ms())?;
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "task.revision_turn_unconfirmed",
                    &[],
                    Some(&error),
                );
                return Ok(());
            }
        };
        let change = self.inner.store.lock().await.record_task_turn(
            scope,
            &turn_op_id,
            &turn_id,
            &operation_id(),
            now_ms(),
        )?;
        self.publish_locked(&change.events);
        Ok(())
    }

    async fn defer_task_revision(
        &self,
        scope: &CommandScope,
        unknown: bool,
        log_kind: &str,
        error: &Error,
    ) -> Result<()> {
        let events = self
            .inner
            .store
            .lock()
            .await
            .defer_task_revision(scope, unknown, now_ms())?;
        self.publish_locked(&events);
        crate::logging::record(&self.secret_policy_snapshot(), log_kind, &[], Some(error));
        Ok(())
    }

    async fn task_attempt_runtime(
        &self,
        intent: TaskRuntimeIntent,
        qualification: RouteQualificationBinding,
        executable: eliot_core::api::RouteExecutableIdentity,
        workspace: std::path::PathBuf,
    ) -> Result<TaskAttemptRuntime> {
        let binding = &intent.attempt.route_binding;
        let mut profile =
            if binding.process_profile_id == crate::adhoc::adhoc_profile_name(&binding.harness) {
                crate::adhoc::adhoc_snapshot(
                    &binding.harness,
                    None,
                    None,
                    None,
                    crate::adhoc::AdhocAuth::Skip,
                    None,
                )?
            } else {
                self.resolve_profile_cached(&binding.process_profile_id)?
            };
        let digest = eliot_core::canonical_json_sha256(&profile).map_err(|_| {
            Error::new(
                ErrorCode::ProfileError,
                "Task process profile could not be fingerprinted",
            )
        })?;
        let profile_revision: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
        if profile_revision != binding.process_profile_rev {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "Task process profile changed after qualification",
            ));
        }
        profile["cmd"] = json!(executable.path);
        profile["model"] = json!(binding.model);
        profile[AcceptedRouteBinding::SNAPSHOT_FIELD] = json!(binding);
        crate::config::capture_native_store_inputs(
            &mut profile,
            self.inner.stand_store_root.as_deref(),
        )?;
        crate::config::capture_build_inputs(&mut profile, |name| std::env::var_os(name))?;
        let target_environment = Value::Object(
            crate::router::plugin_host::build_process_environment(&profile)?,
        );
        let resume_session =
            intent
                .native_scope
                .zip(intent.native_ref)
                .map(|(native_scope, native_ref)| TaskNativeSession {
                    native_scope,
                    native_ref,
                });
        crate::proxy::check_profile_ready(&profile)
            .await
            .map_err(|error| error.with_code(ErrorCode::ProfileError))?;
        let native_store = self
            .inner
            .plugin_host
            .profile_store(
                profile.clone(),
                workspace
                    .to_str()
                    .ok_or_else(|| Error::new(ErrorCode::Invalid, "Task Workspace is not UTF-8"))?,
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
        crate::config::verify_stand_native_route(
            self.inner.stand_store_root.as_deref(),
            &binding.harness,
            &profile,
            target_environment.as_object(),
        )?;
        Ok(TaskAttemptRuntime {
            scope: intent.scope,
            qualification,
            executable,
            profile,
            workspace,
            target_environment,
            initial_turn_op_id: operation_id(),
            stop_op_id: operation_id(),
            initial_input: TASK_INITIAL_INPUT.into(),
            resume_session,
        })
    }

    async fn refuse_task_start(
        &self,
        scope: &CommandScope,
        route_failure: bool,
        error: &Error,
    ) -> Result<()> {
        let mut store = self.inner.store.lock().await;
        let change = store.settle_task_launch_refused(
            scope,
            route_failure,
            NativeWorkEvidence::ConfirmedAbsent,
            &operation_id(),
            now_ms(),
        );
        match change {
            Ok(change) => self.publish_locked(&change.events),
            Err(error) if transient_admission_change(&error) => return Ok(()),
            Err(error) => return Err(error),
        }
        crate::logging::record(
            &self.secret_policy_snapshot(),
            "task.launch_refused",
            &[],
            Some(error),
        );
        Ok(())
    }

    async fn claim_ready_tasks(&self, shutdown: &watch::Receiver<bool>) -> Result<()> {
        let mut after = None;
        loop {
            let batch = self
                .inner
                .store
                .lock()
                .await
                .list_ready_direct_tasks(after.as_deref(), BATCH)?;
            if batch.is_empty() {
                return Ok(());
            }
            for task in batch {
                if *shutdown.borrow() {
                    return Ok(());
                }
                after = Some(task.task_id.clone());
                let mut input = TaskClaimInput {
                    task_id: task.task_id,
                    expected_rev: task.rev,
                    op_id: operation_id(),
                    attempt_id: operation_id(),
                    route_binding: None,
                    qualification_binding: None,
                    external_blockers: Vec::new(),
                };
                if let Some((revision, route)) = self.select_task_route(&task.project_id).await? {
                    match self.task_route_qualification(&route, true).await {
                        Ok(qualification) => {
                            input.route_binding = accepted_task_route(revision, &qualification);
                            input.qualification_binding = Some(qualification);
                        }
                        Err(error) if transient_admission_change(&error) => {
                            input.external_blockers.push(ClaimBlocker {
                                reason: ClaimBlockerReason::RouteQualification,
                                blocking_ids: vec![route.id],
                                retry_at_ms: Some(now_ms().saturating_add(1_000)),
                                detail: Some("Route qualification changed during admission".into()),
                            });
                        }
                        Err(error) => return Err(error),
                    }
                } else {
                    input.external_blockers.push(ClaimBlocker {
                        reason: ClaimBlockerReason::Definition,
                        blocking_ids: vec![task.project_id],
                        retry_at_ms: None,
                        detail: Some(
                            "The Project needs one highest-priority local executor route".into(),
                        ),
                    });
                }
                let mut store = self.inner.store.lock().await;
                match store.claim_task(&input, now_ms()) {
                    Ok(change) => self.publish_locked(&change.events),
                    Err(error) if transient_admission_change(&error) => continue,
                    Err(error) => return Err(error),
                }
            }
        }
    }

    async fn select_task_route(&self, project_id: &str) -> Result<Option<(i64, RouteDefinition)>> {
        if project_id.is_empty() {
            return Ok(None);
        }
        let store = self.inner.store.lock().await;
        let Some(project) = store.get_project_registration("owner", project_id)? else {
            return Ok(None);
        };
        let accepted = store.routes_definition()?;
        let Some(routes) = accepted.definition else {
            return Ok(None);
        };
        // Only explicit Stage 2 executor routes participate. A tie requires a
        // configuration decision so a refusal cannot silently select a fallback.
        let eligible = routes.route.into_iter().filter(|route| {
            route.legacy_profile.is_none()
                && HarnessCapabilities::of(&route.harness)
                    .task_route_minimum
                    .is_some()
                && (project.profiles.is_empty()
                    || project
                        .profiles
                        .iter()
                        .any(|profile| profile == route.qualification_profile()))
        });
        let mut selected: Option<RouteDefinition> = None;
        let mut tied = false;
        for route in eligible {
            match selected.as_ref() {
                Some(previous) if route.priority < previous.priority => {}
                Some(previous) if route.priority == previous.priority => tied = true,
                _ => {
                    selected = Some(route);
                    tied = false;
                }
            }
        }
        Ok(selected
            .filter(|_| !tied)
            .map(|route| (accepted.routes_rev, route)))
    }

    /// Reinspect file and profile identity through the selected route doctor.
    /// Store rechecks the same binding again inside the admission transaction.
    async fn task_route_qualification(
        &self,
        route: &RouteDefinition,
        requalify_stale: bool,
    ) -> Result<RouteQualificationBinding> {
        let route_id = route.id.clone();
        let saved = self
            .inner
            .store
            .lock()
            .await
            .route_qualification(&route_id)?;
        let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
        let router = self.clone();
        let route = route.clone();
        let target = crate::adhoc::blocking_discovery(deadline, move || {
            router.route_qualification_target(&route, deadline)
        })
        .await??;
        let binding = RouteQualificationBinding {
            target,
            version: saved.and_then(|record| record.binding.version),
        };
        let status = self
            .inner
            .store
            .lock()
            .await
            .check_route_qualification(&binding)?;
        if status == RouteQualificationStatus::Stale && requalify_stale {
            let request = RouteQualifyRequest {
                id: operation_id(),
                route_id,
            };
            // The claim transaction owns Task blocker notices, including refusals
            // that were already recorded by the route doctor.
            return Ok(self.requalify_route(&request, None).await?.binding);
        }
        Ok(binding)
    }
}

fn accepted_task_route(
    revision: i64,
    binding: &RouteQualificationBinding,
) -> Option<AcceptedRouteBinding> {
    let target = &binding.target;
    Some(AcceptedRouteBinding {
        route_id: target.route_id.clone(),
        routes_rev: revision,
        harness: target.harness.clone(),
        verified_version: binding.version.clone()?,
        model: target.model.clone(),
        account_id: target.account_id.clone(),
        process_profile_id: target.process_profile_id.clone(),
        process_profile_rev: target.process_profile_rev.clone()?,
    })
}

fn operation_id() -> String {
    Ulid::new().to_string()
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

fn is_task_route_failure(error: &Error) -> bool {
    matches!(
        error.code,
        ErrorCode::ProfileError | ErrorCode::AuthenticationFailed | ErrorCode::ProviderHeld
    )
}

fn task_scheduler_event(event: &Event) -> bool {
    matches!(
        event.kind.as_str(),
        "task.created"
            | "task.edited"
            | "task.cancelled"
            | "task.done"
            | "task.route_qualified"
            | "task.launch_failed"
            | "task.stop_confirmed"
            | "claim.changed"
            | "capacity.released"
            | "provider.hold_cleared"
            | "command.applied"
            | "command.refused"
            | "command.failed"
    )
}

async fn wait_for_task_scheduler(
    events: &mut broadcast::Receiver<Event>,
    configuration: &mut watch::Receiver<u64>,
    shutdown: &mut watch::Receiver<bool>,
    deadline: Option<i64>,
) -> Result<()> {
    let tick = async {
        if let Some(deadline) = deadline {
            let millis = deadline.saturating_sub(now_ms()).max(0).unsigned_abs();
            sleep_until(Instant::now() + Duration::from_millis(millis)).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::pin!(tick);
    loop {
        tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => return Ok(()),
            _ = &mut tick => return Ok(()),
            change = configuration.changed() => {
                return change.map_err(|_| Error::new(ErrorCode::Unavailable, "Task configuration signal is closed"));
            }
            event = events.recv() => match event {
                Ok(event) if task_scheduler_event(&event) => return Ok(()),
                Ok(_) => {},
                Err(broadcast::error::RecvError::Lagged(_)) => return Ok(()),
                Err(broadcast::error::RecvError::Closed) => {
                    return Err(Error::new(ErrorCode::Unavailable, "Task scheduler event bus is closed"));
                }
            }
        }
    }
}
