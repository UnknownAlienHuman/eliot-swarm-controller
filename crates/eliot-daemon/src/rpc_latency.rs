//! In-memory RPC observations and request-local Store acquisition timing.
use eliot_core::api::{
    RPC_LATENCY_SAMPLES_PER_METHOD, RPC_LATENCY_SLOW_CALLS, RPC_LATENCY_WINDOW_SECONDS,
    RpcAdmissionPercentiles, RpcLatencyPercentiles, RpcLatencyReport, RpcMethodLatency,
    RpcStoreAdmissionLatency, RpcStoreWriterHold, SlowRpcCall,
};
use eliot_plugin::sync::LockExt;
use eliot_store::Store;
use std::{
    cell::{Cell, OnceCell},
    collections::{BTreeMap, VecDeque},
    future::Future,
    panic::Location,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Mutex as AsyncMutex, MutexGuard, Notify, TryLockError, watch};

const WINDOW: Duration = Duration::from_secs(RPC_LATENCY_WINDOW_SECONDS);

tokio::task_local! {
    static STORE_TIMING: Cell<RequestTiming>;
}

// Re-read the caller's Grant after any route or journal work. This loader
// exists only in the authenticated RPC task and never reaches the Store.
tokio::task_local! {
    pub(crate) static REMOTE_GRANT: Box<dyn Fn() -> eliot_core::Result<(eliot_core::RemoteIdentity, eliot_core::RemoteAccessGrant)> + Send + Sync>;
}

struct GrantSnapshot<'a> {
    _publication: tokio::sync::RwLockReadGuard<'a, ()>,
    grant: eliot_core::Result<(
        eliot_core::RemoteIdentity,
        Arc<eliot_core::RemoteAccessGrant>,
    )>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct RequestTiming {
    method: Option<&'static str>,
    ingress: Option<Instant>,
    pub(crate) wait: Duration,
    last_acquire: Duration,
    pub(crate) admission: Option<StoreAdmissionTiming>,
}

#[derive(Clone, Copy)]
pub(crate) struct StoreAdmissionTiming {
    ingress: Instant,
    writer_wait: Duration,
    admission_writer_wait: Duration,
    ingress_to_commit: Duration,
    sqlite_commit: Duration,
    owner_ack: Option<Duration>,
}

pub(crate) async fn measure_store_wait<F: Future>(
    method: Option<&'static str>,
    ingress: Option<Instant>,
    work: F,
) -> (F::Output, RequestTiming) {
    STORE_TIMING
        .scope(
            Cell::new(RequestTiming {
                method,
                ingress,
                ..RequestTiming::default()
            }),
            async {
                let result = work.await;
                (result, STORE_TIMING.with(Cell::get))
            },
        )
        .await
}

pub(crate) fn observes_admission() -> bool {
    STORE_TIMING
        .try_with(|timing| timing.get().ingress.is_some())
        .unwrap_or(false)
}

pub(crate) fn store_wait() -> Duration {
    STORE_TIMING
        .try_with(|timing| timing.get().wait)
        .unwrap_or_default()
}

pub(crate) fn set_store_wait(wait: Duration) {
    let _ = STORE_TIMING.try_with(|timing| {
        let mut sample = timing.get();
        sample.wait = wait;
        timing.set(sample);
    });
}

pub(crate) fn measure_admission<T>(work: impl FnOnce() -> T) -> T {
    if !observes_admission() {
        return work();
    }
    let (result, commit) = eliot_store::observe_commit(work);
    if let Some(commit) = commit {
        record_admission(commit, Duration::ZERO, last_acquire_wait());
    }
    result
}

/// Record one admission with both the cumulative request wait and the wait
/// for the single writer acquisition that precedes this COMMIT. Grouped
/// callers pass their worker boundary (queueing included); single
/// acquisitions use the most recent lock wait, since no other acquisition
/// can run between the committing guard and this call.
pub(crate) fn record_admission(
    (committed, sqlite_commit): (Instant, Duration),
    worker_wait: Duration,
    admission_writer_wait: Duration,
) {
    let _ = STORE_TIMING.try_with(|timing| {
        let mut sample = timing.get();
        if let Some(ingress) = sample.ingress {
            sample.admission = Some(StoreAdmissionTiming {
                ingress,
                writer_wait: sample.wait + worker_wait,
                admission_writer_wait,
                ingress_to_commit: committed.saturating_duration_since(ingress),
                sqlite_commit,
                owner_ack: None,
            });
            timing.set(sample);
        }
    });
}

fn last_acquire_wait() -> Duration {
    STORE_TIMING
        .try_with(|timing| timing.get().last_acquire)
        .unwrap_or_default()
}

pub(crate) fn record_owner_ack() {
    let _ = STORE_TIMING.try_with(|timing| {
        let mut sample = timing.get();
        if let Some(admission) = sample.admission.as_mut() {
            admission.owner_ack = Some(admission.ingress.elapsed());
            timing.set(sample);
        }
    });
}

pub(crate) type StoreHandle = Arc<StoreLock>;

mod user_events;
pub(crate) use user_events::UserEventDispatchContext;
mod variable_writes;

// Keep both the SQL capability and the Write trait private to the writer.
// Even sibling queue workers cannot implement a callback for apply().
mod writer {
    use super::*;

    // Callers submit data. One acquisition consumes one operation.
    mod prepared {
        use eliot_core::{BatchAck, CommandScope, Event, ProcessIdentity, Result, api::OwnerWait};
        use eliot_store::{
            Change, NativeTurnProgress, PreparedTaskSourceBatch, PreparedTaskStop, RetentionBatch,
            RetentionReport, Store, TaskTurnCapture, TaskWipPlan, TurnStallEvidence,
        };
        use std::sync::{Mutex, TryLockError};

        pub trait Write {
            type Output;
            fn commit(self, store: &mut Store, now: i64) -> Result<Self::Output>;
        }

        impl Write for PreparedTaskStop {
            type Output = Change<bool>;
            fn commit(self, store: &mut Store, now: i64) -> Result<Self::Output> {
                store.record_task_stop_proof(self, now)
            }
        }

        pub(crate) struct CloudStop(pub PreparedTaskStop);

        impl Write for CloudStop {
            type Output = Change<bool>;
            fn commit(self, store: &mut Store, now: i64) -> Result<Self::Output> {
                store.settle_unstarted_cloud_stop(self.0, now)
            }
        }

        impl Write for (PreparedTaskSourceBatch<'_>, Option<TaskTurnCapture>) {
            type Output = Change<BatchAck>;
            fn commit(self, store: &mut Store, now: i64) -> Result<Self::Output> {
                store.put_prepared_task_batch(self.0, now, self.1)
            }
        }

        impl Write for (&CommandScope, &ProcessIdentity, TaskWipPlan<'_>) {
            type Output = ();
            fn commit(self, store: &mut Store, _: i64) -> Result<()> {
                store.plan_task_wip(self.0, self.1, self.2)
            }
        }

        impl Write for RetentionBatch<'_> {
            type Output = RetentionReport;
            fn commit(self, store: &mut Store, _: i64) -> Result<RetentionReport> {
                self.apply(store)
            }
        }

        pub(crate) struct RetentionWait<'a>(pub &'a str, pub Option<&'a OwnerWait>);

        pub(crate) struct PlanScratch<'a>(pub &'a eliot_store::ScratchArtifact);

        impl Write for PlanScratch<'_> {
            type Output = eliot_store::ScratchArtifact;
            fn commit(self, store: &mut Store, _: i64) -> Result<Self::Output> {
                store.plan_scratch_removal(self.0)
            }
        }

        pub(crate) struct RemovedInstance<'a>(pub &'a eliot_core::api::ArtifactView);

        impl Write for RemovedInstance<'_> {
            type Output = ();
            fn commit(self, store: &mut Store, _: i64) -> Result<()> {
                store.settle_empty_plugin_instance_removal(self.0)
            }
        }

        pub(crate) struct CreatedArtifact(pub eliot_core::api::ArtifactView);

        impl Write for CreatedArtifact {
            type Output = ();
            fn commit(self, store: &mut Store, _: i64) -> Result<()> {
                store.record_created_artifact(self.0)
            }
        }

        impl Write for RetentionWait<'_> {
            type Output = ();
            fn commit(self, store: &mut Store, now: i64) -> Result<()> {
                store.sync_runtime_retention_wait(self.0, self.1, now)
            }
        }

        pub(crate) enum ProbeWrite<'a> {
            Reconcile(&'a str),
            CloseGit(&'a str, i64),
        }

        impl Write for ProbeWrite<'_> {
            type Output = Vec<Event>;
            fn commit(self, store: &mut Store, now: i64) -> Result<Self::Output> {
                match self {
                    Self::Reconcile(agent) => store.reconcile_ended_provider_probe(agent, now),
                    Self::CloseGit(agent, generation) => {
                        store.close_ended_provider_probe_git(agent, generation, now)
                    }
                }
            }
        }

        pub(crate) enum StallSubject<'a> {
            Agent(&'a str, i64),
            Task(&'a CommandScope),
        }

        pub(crate) struct StallWrite<'a, T> {
            pub subject: StallSubject<'a>,
            pub pulse: &'a Mutex<(u64, T)>,
            pub expected: u64,
            pub turn: NativeTurnProgress,
            pub evidence: TurnStallEvidence,
            pub sampled_at: i64,
        }

        impl<T> Write for StallWrite<'_, T> {
            type Output = Vec<Event>;
            fn commit(self, store: &mut Store, _: i64) -> Result<Self::Output> {
                // A pulse can arrive while queued. Never wait on the observer
                // under the writer. A racing sample is reconsidered next tick.
                let pulse = match self.pulse.try_lock() {
                    Ok(pulse) => pulse,
                    Err(TryLockError::WouldBlock) => return Ok(Vec::new()),
                    Err(TryLockError::Poisoned(error)) => error.into_inner(),
                };
                if pulse.0 != self.expected {
                    return Ok(Vec::new());
                }
                match self.subject {
                    StallSubject::Agent(agent, generation) => store.record_agent_turn_stall(
                        agent,
                        generation,
                        self.turn,
                        self.evidence,
                        self.sampled_at,
                    ),
                    StallSubject::Task(runtime) => store.record_task_turn_stall(
                        runtime,
                        &self.turn,
                        self.evidence,
                        self.sampled_at,
                    ),
                }
            }
        }
    }
    pub(crate) use prepared::{
        CloudStop, CreatedArtifact, PlanScratch, ProbeWrite, RemovedInstance, RetentionWait,
        StallSubject, StallWrite,
    };

    // A declaration exposes exactly one Store operation. Callers supply only
    // its arguments. A semicolon in the argument list injects the commit-side
    // clock there, after queueing, so admission timestamps stay authoritative.
    mod statements {
        use super::StoreLock;
        #[cfg(windows)]
        use eliot_core::api::auth_login::AuthConsoleIdentity;
        use eliot_core::api::{
            auth_login::{
                AuthDesktopClaimResponse, AuthDesktopReportRequest, AuthDesktopReportResponse,
                AuthLoginStatus,
            },
            inference::{
                InferenceCall, InferenceCancelRequest, InferenceCredentialRequest,
                InferenceCredentialResponse, InferenceReceipt, InferenceReleaseRequest,
                InferenceRetentionRequest, InferenceState, InferenceTextRequest,
                InferenceWriteResponse,
            },
        };
        use eliot_core::{api::*, *};
        use eliot_plugin::sync::LockExt;
        use eliot_store::*;
        use serde_json::Value;
        use std::{
            collections::{BTreeMap, HashSet},
            future::Future,
            sync::Arc,
            time::Instant,
        };

        type ReservedCleanup = (
            CleanupPlan,
            CleanupApplyResponse,
            Option<std::sync::Arc<Vec<String>>>,
        );
        type AgentDeleteAttempt = (
            CleanupApplyRequest,
            CleanupApplyResponse,
            std::sync::Arc<Vec<String>>,
        );

        // The admission gate exposes explicit consistency checks, never a Store
        // reference. Shared helpers also run on an offline Store or a projection.
        // Only connection-local state and bounded durability fences require
        // the live connection. All other queries use the committed reader.
        macro_rules! check {
        ($s:ident, is_write_faulted) => { $s.store.last_write_faulted() };
        ($s:ident, ensure_committed_reads) => { $s.statement()?.current().ensure_committed_reads() };
        // Discovery coverage and retained paths live on the writer connection.
        ($s:ident, cleanup_listing_snapshot, $($arg:ident),*) => { $s.statement()?.current().cleanup_listing_snapshot($($arg),*) };
        ($s:ident, ensure_task_control_durable) => { $s.statement()?.current().ensure_task_control_durable() };
        ($s:ident, projection_revision) => { $s.statement()?.current().projection_revision() };
        ($s:ident, reserve_worktree_cache, $($arg:ident),*) => { $s.statement()?.writer().reserve_worktree_cache($($arg),*) };
        ($s:ident, reserve_worktree_scratch, $($arg:ident),*) => { $s.statement()?.writer().reserve_worktree_scratch($($arg),*) };
        // These checks require a healthy writer and autocommit. Run their
        // SQL on a pooled autocommit reader and fence both sides of the read.
        ($s:ident, require_task_workspace_creation, $($arg:ident),*) => { $s.checked_read(|reader| reader.require_task_workspace_creation($($arg),*)) };
        ($s:ident, check_task_turn_dispatch, $($arg:ident),*) => { $s.checked_read(|reader| reader.check_task_turn_dispatch($($arg),*)) };
        ($s:ident, retained_local_scan_writer, $($arg:ident),*) => { $s.checked_read(|reader| reader.retained_local_scan_writer($($arg),*)) };
        ($s:ident, local_secret_scan_retry, $($arg:ident),*) => { $s.checked_read(|reader| reader.local_secret_scan_retry($($arg),*)) };
        ($s:ident, recover_accepted_admission, $($arg:ident),*) => { $s.checked_read(|reader| reader.recover_accepted_admission($($arg),*)) };
        ($s:ident, next_task_export, $($arg:ident),*) => { $s.checked_read(|reader| reader.next_task_export($($arg),*)) };
        ($s:ident, inference_credential_preflight, $($arg:ident),*) => { $s.checked_read(|reader| reader.inference_credential_preflight($($arg),*)) };
        ($s:ident, inference_write_get, $($arg:ident),*) => { $s.checked_read(|reader| reader.inference_write_get($($arg),*)) };
        ($s:ident, inference_text_replay, $($arg:ident),*) => { $s.checked_read(|reader| reader.inference_text_replay($($arg),*)) };
        ($s:ident, $name:ident $(, $arg:ident)*) => { $s.snapshot()?.$name($($arg),*) };
    }
        macro_rules! checks {
        ($($(#[$attr:meta])* $name:ident($($arg:ident: $ty:ty),*) -> $result:ty;)*) => {
            pub(crate) trait StoreChecks {
                $( $(#[$attr])* fn $name(&self,$($arg:$ty),*) -> $result; )*
            }
            impl StoreChecks for Store {
                $( $(#[$attr])* fn $name(&self,$($arg:$ty),*) -> $result {Store::$name(self,$($arg),*)} )*
            }
            impl StoreChecks for Projection<'_> {
                $( $(#[$attr])* fn $name(&self,$($arg:$ty),*) -> $result {Store::$name(self,$($arg),*)} )*
            }
            impl StoreChecks for super::StoreAdmission<'_> {
                $( $(#[$attr])* fn $name(&self,$($arg:$ty),*) -> $result {check!(self, $name $(, $arg)*)} )*
            }
        };
    }
        checks! {
            child_worktree_branch(agent: &str, generation: i64) -> Result<Option<String>>;
            has_open_git_sources_within(worktree_path: &str) -> Result<bool>;
            inference_token_hash(client: &str, version: i64) -> Result<Option<String>>;
            render_injection(command: &Command, text: &str) -> Result<String>;
            replay_command_submission(principal: &str, request: &SubmitCommand, remote: Option<&eliot_core::RemoteCallContext>) -> Result<Option<Admission>>;
            task_result(task: &str) -> Result<Option<TaskResult>>;
            turns_with_unknown_commands(agent: &str, generation: i64, turn_ids: &[String], memory_unknown: &[String]) -> Result<HashSet<String>>;
            workflow_definition() -> Result<WorkflowGetResponse>;
            agent_in_scope(caller: &Agent, target_id: &str) -> Result<bool>;
            cleanup_job_receipt(principal: &str, id: &str) -> Result<CleanupJobReceipt>;
            direct_launch_intent(principal: &str, id: &str) -> Result<Option<LaunchIntentView>>;
            generation_start_command(agent: &str, generation: i64) -> Result<Option<Command>>;
            get_turn(agent: &str, generation: i64, turn_id: &str) -> Result<Option<Turn>>;
            handoff_predecessor_generation(successor: &str, successor_generation: i64, predecessor: &str) -> Result<Option<i64>>;
            mail_mailbox_high_water(principal: &str, agent: Option<&str>) -> Result<i64>;
            native_children_revision(manager: &str, generation: i64) -> Result<Option<i64>>;
            #[cfg(windows)]
            task_cache_workspace_quiescent(row: &TaskWorkspaceCustodyRow) -> Result<bool>;
            task_card_has_handoff(agent: &str, generation: i64) -> Result<bool>;
            work_task_command(agent: &str, generation: i64) -> Result<Option<String>>;
            worktree_branch_base(workspace: &str) -> Result<Option<(String, String)>>;
            #[cfg(windows)]
            agent_cache_workspace_quiescent(preparation: &eliot_core::WorkspacePreparation) -> Result<bool>;
            agent_has_active_stop(agent: &str, generation: i64) -> Result<bool>;
            attention_owner_input_after(agent: &str, generation: i64, turn: &str, after: i64) -> Result<bool>;
            attention_owner_notice_exists(incident_id: &str) -> Result<bool>;
            attention_turn_step(agent: &str, generation: i64, turn: &str, step: &str, reason: Option<&str>) -> Result<Option<(i64, i64)>>;
            authorize_task_runtime_dispatch(scope: &CommandScope, now: i64) -> Result<bool>;
            cargo_check_target_has_writer(cache_key: &str) -> Result<bool>;
            catalogue_auth_fingerprint() -> Result<String>;
            check_owner_decision(item: &OwnerInboxItemRef, action_id: &str, now: i64) -> Result<()>;
            check_task_turn_dispatch(admission: &TaskTurnAdmission) -> Result<()>;
            cleanup_agent_quiescent(artifact: &ArtifactView) -> Result<bool>;
            cleanup_artifact_matches_registration(artifact: &ArtifactView) -> Result<bool>;
            cleanup_authorized(principal: &str, artifact: &ArtifactView) -> Result<bool>;
            cleanup_listing_snapshot(saved_snapshot: Option<i64>, include_owner_issues: bool) -> Result<(i64, Vec<CleanupInventoryIssue>)>;
            command_still_stuck(subject: &str, reason: &str, now: i64) -> Result<bool>;
            current_workflow_policy() -> Result<AcceptedWorkflowPolicy>;
            due_task_infra_probe(task: &str, now: i64) -> Result<Option<TaskInfraProbe>>;
            ensure_committed_reads() -> Result<()>;
            ensure_task_control_durable() -> Result<()>;
            event_bounds() -> Result<eliot_core::api::EventsBoundsResponse>;
            #[cfg(windows)]
            exited_agent_job_namespace(agent: &str, generation: i64) -> Result<Option<String>>;
            failed_generation_exit_basis(agent: &str, generation: i64) -> Result<Option<String>>;
            first_work_task_send(agent: &str) -> Result<Option<Command>>;
            frozen_native_delete_artifacts(producer: &Agent, reserved: bool) -> Result<Vec<eliot_core::api::CleanupNativeChild>>;
            get_agent(id: &str) -> Result<Option<Agent>>;
            get_agent_owner_rules_delivery(id: &str) -> Result<Option<OwnerRulesDeliveryView>>;
            get_agent_token(agent: &str, generation: i64) -> Result<Option<String>>;
            get_command(id: &str) -> Result<Option<Command>>;
            get_linked_send(parent: &str) -> Result<Option<Command>>;
            get_project_registration(principal: &str, id: &str) -> Result<Option<eliot_core::api::ProjectRegistrationView>>;
            get_session_usage(agent: &str, generation: i64) -> Result<Option<SessionUsage>>;
            get_workspace(agent: &str) -> Result<Option<WorkspacePreparation>>;
            git_base_has_queued_input(agent: &str, generation: i64, workspace: &str, branch: &str) -> Result<bool>;
            git_base_notice_admitted(after: i64, seq: i64, id: &str, agent: &str, generation: i64) -> Result<bool>;
            git_base_notice_sent(thread: &str) -> Result<bool>;
            git_hint_page(agent: &str, generation: i64, after: u64, limit: usize) -> Result<GitHintPage>;
            goal_get(agent: &str, mode: &str) -> Result<Option<GoalView>>;
            harness_auth_held(harness: &str) -> Result<bool>;
            harness_check_blocks_automatic(harness: &str) -> Result<bool>;
            #[cfg(windows)]
            has_active_work() -> Result<bool>;
            has_restart_work(lossless: bool, exited: &[(String, i64)]) -> Result<bool>;
            inference_controller_id() -> Result<String>;
            inference_credential_preflight(method: &str, request: &InferenceCredentialRequest) -> Result<()>;
            inference_get(client: &str, id: &str) -> Result<InferenceCall>;
            inference_text_replay(client: &str, request: &InferenceTextRequest) -> Result<Option<InferenceReceipt>>;
            inference_write_get(client: &str, id: &str, now: i64) -> Result<InferenceWriteResponse>;
            is_restart_resume_intent(command_id: &str) -> Result<bool>;
            is_write_faulted() -> bool;
            known_artifact_path(path: &str) -> Result<Option<ArtifactView>>;
            known_native_session_artifact(agent: &str, path: &str) -> Result<Option<ArtifactView>>;
            latest_quota_observation(harness: &str, route_identity: &str, snapshot: &Value, now: i64) -> Result<Option<eliot_core::api::harness::QuotaObservation>>;
            launch_task_receipt(launch: &SubmitCommand) -> Result<Option<TaskMutationResponse>>;
            list_source_states(agent: &str, generation: i64) -> Result<Vec<Value>>;
            local_check_receipt(run: &TaskCheckRun) -> Result<Option<TaskCheckReceipt>>;
            task_check_is_current(run: &TaskCheckRun) -> Result<bool>;
            local_secret_scan_retry(task: &str) -> Result<Option<LocalSecretScanRetry>>;
            matches_agent_runtime_start(agent: &str, generation: i64, start_op_id: &str, process: &ProcessIdentity, native_session: (&str, &str)) -> Result<bool>;
            native_child_generation(parent: &str, parent_generation: i64, child: &str) -> Result<Option<i64>>;
            next_task_control(after: i64) -> Result<Option<(i64, String, String)>>;
            next_task_done_submission(task: &str, now: i64) -> Result<Option<TaskDoneSubmission>>;
            next_task_export(after: &str, retry_blocked: bool) -> Result<TaskExportReadiness>;
            owned_exit_proof(agent: &str, generation: i64) -> Result<OwnedExitProof>;
            owner_task_action_receipt(id: &str, action: &OwnerAction) -> Result<Option<Value>>;
            owns_native_session(artifact: &ArtifactView) -> Result<bool>;
            pending_remote_task_import(task: &str, now: i64) -> Result<Option<TaskRemoteImportBinding>>;
            pending_task_control(id: Option<&str>) -> Result<Option<i64>>;
            pending_var_write_tail(through: Option<i64>) -> Result<Option<i64>>;
            preflight_workspace_launch_resolution(principal: &str, request: &CommandResolveRequest, preparation: &WorkspacePreparation, now: i64) -> Result<Option<CommandResolveResponse>>;
            process_loss_resume_evidence(agent: &str, generation: i64, event_seq: i64) -> Result<bool>;
            process_loss_send_held(id: &str) -> Result<bool>;
            projection_revision() -> Result<(i64, u64)>;
            provider_holds_for_scopes(scopes: &[String]) -> Result<BTreeMap<String, ProviderHold>>;
            read_native_child_source_state(producer: &str, producer_generation: i64, child: &str, generation: i64, source: &str) -> Result<Value>;
            read_source_state(agent: &str, generation: i64, source: &str) -> Result<serde_json::Value>;
            recover_accepted_admission(id: &str) -> Result<Option<Admission>>;
            refused_initial_model_workspace(agent: &Agent, turn_id: &str, allowed_stop: Option<&str>) -> Result<Option<WorkspacePreparation>>;
            refused_launch_cleanup_workspace(agent: &Agent, command_id: &str) -> Result<Option<WorkspacePreparation>>;
            replay_handoff(principal: &str, request: &HandoffRequest) -> Result<Option<HandoffResponse>>;
            replay_project_transfer(request: &ProjectTransferRequest, now: i64) -> Result<Option<ProjectTransferResult>>;
            replay_switch(principal: &str, request: &SwitchRequest) -> Result<Option<SwitchResponse>>;
            require_project_manager_task(principal: &str, task_id: &str) -> Result<()>;
            require_task_workspace_creation(scope: &CommandScope, now: i64) -> Result<()>;
            #[cfg(windows)]
            reserve_worktree_cache(path: &str, scope: &eliot_core::ExecutionScope, expected_identity: &str) -> Result<Option<Arc<String>>>;
            #[cfg(windows)]
            reserve_worktree_scratch(workspace: &eliot_core::WorkspacePreparation, expected: &WorktreeScratchBinding) -> Result<Option<Arc<String>>>;
            restart_command_blockers(limit: i64) -> Result<Vec<RestartCommandBlocker>>;
            restart_exited_agents(owned: &[(String, i64)]) -> Result<Vec<(String, i64)>>;
            restart_send_parked(id: &str) -> Result<bool>;
            restore_agent_source_ack(prepared: &PreparedSourceBatch, native_producer: Option<(&str, i64)>) -> Result<Option<BatchAck>>;
            retained_local_scan_writer(task: &str) -> Result<Option<LocalScanWriter>>;
            retained_owner_pause_for_stop(scope: &CommandScope, rev: i64) -> Result<bool>;
            prove_task_stop_turn(scope: &CommandScope) -> Result<()>;
            session_ready_event(agent: &str, generation: i64) -> Result<Option<Event>>;
            superseded_check_writer(task: &str) -> Result<Option<TaskCheckRun>>;
            swarm_mail_receipt_matches_thread(id: &str, thread: &str) -> Result<bool>;
            swarm_mail_thread_exists(thread: &str, recipient: &str) -> Result<bool>;
            task_adoption_receipt(principal: &str, request: &TaskAdoptRequest, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Option<TaskAdoptResponse>>;
            task_check_work(task: &str) -> Result<Option<TaskCheckWork>>;
            task_control_watermark() -> Result<(i64, String)>;
            task_definition(task_id: &str) -> Result<(TaskSummary, TaskDefinition)>;
            task_request_history(task: &str, rev: i64) -> Result<Option<eliot_store::TaskRequestHistory>>;
            task_execution_projection(task_id: &str) -> Result<(Option<TaskAttempt>, Option<ClaimBlocker>)>;
            task_input_uses_current_source(scope: &CommandScope) -> Result<bool>;
            task_remote_runtime(scope: &CommandScope) -> Result<Option<TaskRemoteRuntime>>;
            task_runtime_intent(scope: &CommandScope) -> Result<Option<TaskRuntimeIntent>>;
            task_source_runtime(scope: &CommandScope) -> Result<Option<CommandScope>>;
            task_launch_binding(task: &str) -> Result<Option<TaskLaunchBinding>>;
            trigger_definition_at(trigger_id: &str, rev: i64) -> Result<TriggerDefinition>;
            verify_child_cleanup_manager(expected: &ChildCleanupJob) -> Result<()>;
            work_task_ref(agent: &str, generation: i64) -> Result<Option<String>>;
            work_task_send(agent: &str, id: &str) -> Result<Option<Command>>;
            workspace_removal_eligibility(agent: &str, now: i64) -> Result<WorkspacePreparation>;
        }
        impl super::StoreAdmission<'_> {
            /// Check the current binding and publish the observation in one
            /// statement so a newly bound catalogue is not reported as orphaned.
            pub(crate) fn report_model_catalogue(
                &mut self,
                path: &str,
                reason: &str,
                observed_identity: Option<&str>,
            ) -> Result<()> {
                self.change(|store| {
                    if let Some(identity) = observed_identity
                        && store.model_catalogue_bound(path, identity)?
                    {
                        return Ok(());
                    }
                    store.report_model_catalogue(path, reason);
                    Ok(())
                })
            }

            pub(crate) fn cleanup_apply_replay(
                &self,
                principal: &str,
                id: &str,
                method: &str,
                payload: &Value,
            ) -> Result<Option<CleanupApplyResponse>> {
                self.snapshot()?
                    .cleanup_replay(principal, id, method, payload)
            }
            pub(crate) fn cleanup_bulk_replay(
                &self,
                principal: &str,
                id: &str,
                method: &str,
                payload: &Value,
            ) -> Result<Option<CleanupJobStatus>> {
                self.snapshot()?
                    .cleanup_replay(principal, id, method, payload)
            }
        }

        /// The only accepted first input is the one prepared for this exact
        /// generation's retained rules and the command's original text.
        pub(crate) struct PreparedInput<'a> {
            pub rules: OwnerRulesSnapshot,
            pub original: &'a str,
            pub rendered: String,
        }

        impl super::StoreAdmission<'_> {
            // A competing source can settle an effect after dispatch. Keep
            // the terminal-key recheck and its settlement in one statement.
            pub(crate) fn settle_pending(
                &mut self,
                id: &str,
                state: CommandState,
                outcome: Option<Value>,
            ) -> Result<Change<Command>> {
                self.change(|store| match store.get_command(id)? {
                    Some(command) if command.state.is_terminal() => Ok(Change {
                        value: command,
                        events: Vec::new(),
                    }),
                    _ => store.settle(id, state, outcome, crate::common::now_ms()),
                })
            }

            pub(crate) fn commit_user_event(
                &mut self,
                id: &str,
                secrets: &crate::redaction::SecretSet,
                now: i64,
            ) -> Result<UserEventDispatch> {
                let secrets = secrets.lock_recover().iter().cloned().collect::<Vec<_>>();
                self.change(|store| {
                    store.commit_user_event(
                        id,
                        |value| crate::redaction::redact_outcome(value, &secrets),
                        now,
                    )
                })
            }

            pub(in crate::rpc_latency) fn dispatch_user_event_group(
                &mut self,
                ids: &[String],
                secrets: &crate::redaction::SecretSet,
                now: i64,
            ) -> Vec<GroupedUserEventOutcome> {
                let secrets = secrets.lock_recover().iter().cloned().collect::<Vec<_>>();
                self.change(|store| {
                    Ok(store.dispatch_user_event_group(
                        ids,
                        |value| crate::redaction::redact_outcome(value, &secrets),
                        now,
                    ))
                })
                .unwrap_or_else(|error| {
                    ids.iter()
                        .map(|_| GroupedUserEventOutcome {
                            dispatch: Err(error.clone()),
                            effect: None,
                        })
                        .collect()
                })
            }

            pub(crate) fn dispatch_with_context(
                &mut self,
                id: &str,
                now: i64,
                prepared: Result<Option<PreparedInput<'_>>>,
            ) -> Result<Change<ContextDispatch>> {
                self.change(|store| {
                    store.dispatch_with_context(id, now, |view, frozen, input| {
                        let plan = prepared
                            .as_ref()
                            .map_err(Clone::clone)?
                            .as_ref()
                            .filter(|plan| {
                                plan.rules.view().revision == view.revision
                                    && plan.rules.view().digest == view.digest
                                    && plan.rules.first_input() == frozen
                                    && plan.original == input
                            })
                            .ok_or_else(|| {
                                Error::new(
                                    ErrorCode::OwnerRulesUnavailable,
                                    "Owner rules or input changed before dispatch",
                                )
                            })?;
                        Ok(plan.rendered.clone())
                    })
                })
            }

            pub(crate) fn dispatch_resume(
                &mut self,
                id: &str,
                now: i64,
                prepared: Result<(String, Option<OwnerRulesSnapshot>)>,
            ) -> Result<Change<Command>> {
                self.change(|store| {
                    store.dispatch_resume(id, now, |harness| {
                        let (expected, rules) = prepared.as_ref().map_err(Clone::clone)?;
                        if harness != expected {
                            return Err(Error::new(
                                ErrorCode::StaleGeneration,
                                "Resume harness changed before dispatch",
                            ));
                        }
                        Ok(rules.clone())
                    })
                })
            }
        }

        // Each operation binds the complete argument list before the private
        // statement acquires the writer. A rejected group still answers every ID.
        macro_rules! change {
        ($s:ident, $name:ident, $items:ident, $now:ident; group) => {{
            let count = $items.len();
            $s.change(|store| Ok(store.$name($items, $now)))
                .unwrap_or_else(|error| (0..count).map(|_| Err(error.clone())).collect())
        }};
        ($s:ident, put_tool_batch_group, $items:ident, $now:ident) => {
            change!($s, put_tool_batch_group, $items, $now; group)
        };
        ($s:ident, record_owner_submission_group, $items:ident, $now:ident) => {
            change!($s, record_owner_submission_group, $items, $now; group)
        };
        ($s:ident, submit_command_group, $items:ident, $now:ident) => {
            change!($s, submit_command_group, $items, $now; group)
        };
        ($s:ident, $name:ident $(, $(#[$cfg:meta])* $arg:ident)*) => {
            $s.change(|store| store.$name($($(#[$cfg])* $arg,)*))
        };
    }
        macro_rules! compound {
        ($($(#[$attr:meta])* $name:ident( $($(#[$cfg:meta])* $arg:ident: $ty:ty),* ) -> $result:ty;)*) => {
            impl super::StoreAdmission<'_> {
                $(
                    $(#[$attr])*
                    #[allow(clippy::too_many_arguments, reason = "Forward the existing Store operation with its original typed inputs")]
                    pub(crate) fn $name(&mut self, $($(#[$cfg])* $arg: $ty,)*) -> $result {
                        change!(self, $name $(, $(#[$cfg])* $arg)*)
                    }
                )*
            }
        };
    }

        // Only these statements may act for a delegated principal. The caller
        // supplies a binding and data, never code to run with Owner authority.
        macro_rules! delegated {
        ($($name:ident(principal: &str, $($arg:ident: $ty:ty),* $(; $now:ident)?) -> $result:ty;)*) => {
            impl super::StoreAdmission<'_> {
                $(
                    pub(crate) fn $name(&mut self, caller: &super::AdmissionCaller, $($arg: $ty,)*) -> $result {
                        self.authorized(caller, |store, principal| {
                            $(let $now = crate::common::now_ms();)?
                            store.$name(principal, $($arg,)* $($now)?)
                        })
                    }
                )*
            }
        };
    }
        delegated! {
            admit_task_interrupt(principal: &str, request: &TaskInterruptRequest, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskTurnAdmission>>;
            admit_task_steer(principal: &str, request: &TaskSteerRequest, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskTurnAdmission>>;
            cancel_task(principal: &str, request: &TaskCancelRequest, policy: &eliot_core::SecretPolicy; now) -> Result<Change<TaskMutationResponse>>;
            decide_task_gate(principal: &str, request: &TaskGateDecisionRequest, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskMutationResponse>>;
            edit_task(principal: &str, request: &TaskEditRequest, scope_admission: Result<()>, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskMutationResponse>>;
            mail_send(principal: &str, request: &MailSendRequest, limits: MailLimits, now: i64) -> Result<MailSendResult>;
            resume_task(principal: &str, request: &TaskResumeRequest, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskControlResponse>>;
            move_task(principal: &str, request: &TaskMoveRequest, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskControlResponse>>;
            stop_task(principal: &str, request: &TaskStopRequest, secrets: &eliot_core::SecretPolicy; now) -> Result<Change<TaskControlResponse>>;
        }

        pub(crate) enum ManagerStart {
            Replay(Box<TaskManagerStartResponse>),
            Ready(Option<(TaskClaimCandidate, bool)>),
        }

        impl super::StoreAdmission<'_> {
            pub(crate) fn create_task(
                &mut self,
                caller: &super::AdmissionCaller,
                request: &TaskCreateRequest,
                scope_admission: Result<()>,
                secrets: &eliot_core::SecretPolicy,
                now: i64,
            ) -> Result<Change<TaskMutationResponse>> {
                // Recheck the control boundary in the creation statement.
                // Project managers do not use the owner control journal.
                self.authorized(caller, |store, principal| {
                    if !matches!(caller, super::AdmissionCaller::ProjectManager(_)) {
                        store.ensure_task_control_durable()?;
                    }
                    store.create_task(principal, request, scope_admission, secrets, now)
                })
            }

            // A release can arrive while a fallback is being inspected, before
            // this Task has a receipt to wake it. Recheck only those bindings
            // in the same writer statement that installs the claim receipt.
            pub(crate) fn claim_task(
                &mut self,
                mut input: TaskClaimInput,
                blocked: Vec<AcceptedRouteBinding>,
                now: i64,
            ) -> Result<Change<TaskClaimOutcome>> {
                self.change(|store| {
                    store.ensure_task_control_durable()?;
                    for binding in blocked {
                        if let Some(blocker) = store.task_route_blocker(&binding)? {
                            input.prior_routes.push(binding);
                            input.external_blockers.push(blocker);
                        } else {
                            input
                                .external_blockers
                                .retain(|blocker| blocker.reason == ClaimBlockerReason::Definition);
                            input.route_binding = Some(binding);
                            break;
                        }
                    }
                    store.claim_task(&input, now)
                })
            }

            pub(crate) fn manager_start(
                &mut self,
                caller: &super::AdmissionCaller,
                request: &TaskManagerStartRequest,
            ) -> Result<ManagerStart> {
                self.authorized(caller, |store, name| {
                    match store.task_manager_start_receipt(name, request)? {
                        Some(receipt) => Ok(ManagerStart::Replay(Box::new(receipt))),
                        None => Ok(ManagerStart::Ready(
                            store.ready_task_manager(&request.task_id, Some(name))?,
                        )),
                    }
                })
            }

            pub(crate) fn admit_task_manager(
                &mut self,
                caller: Option<&super::AdmissionCaller>,
                request: &TaskManagerStartRequest,
                input: &TaskClaimInput,
                now: i64,
            ) -> Result<Change<TaskManagerStartResponse>> {
                match caller {
                    Some(caller) => self.authorized(caller, |store, name| {
                        store.admit_task_manager(Some(name), request, input, now)
                    }),
                    None => {
                        self.change(|store| store.admit_task_manager(None, request, input, now))
                    }
                }
            }
        }
        compound! {
            acknowledge_task_control(seq: i64, hash: &str) -> Result<()>;
            activate_task_manager_provider_wait(task: &str, now: i64) -> Result<bool>;
            activate_task_provider_wait(task: &str, now: i64) -> Result<Vec<Event>>;
            admit_enqueued_launch(principal: &str, original: &LaunchQueueRequest, submission: CommandSubmission, preparation: Option<WorkspacePreparationInput>, context: SubmissionContext<'_>, now: i64) -> Result<(LaunchIntentView, Option<Admission>)>;
            admit_folder_intake(request: &TriggerFolderIntakeRequest, input: FolderTaskInput, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskMutationResponse>>;
            admit_folder_trigger(trigger: TriggerAdmission<'_>, input: FolderTaskInput, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskMutationResponse>>;
            admit_launch_intent(intent: &PendingLaunch, submission: CommandSubmission, preparation: Option<WorkspacePreparationInput>, now: i64) -> Result<Admission>;
            admit_provider_attention_notices(now: i64, policy: &eliot_core::SecretPolicy) -> Result<Vec<eliot_store::Admission>>;
            admit_switch_launch(brief: &PreparedSwitchBrief, submission: CommandSubmission, preparation: Option<WorkspacePreparationInput>, checkout: SwitchLaunchCheckout<'_>, policy: &eliot_core::SecretPolicy, now: i64) -> Result<Admission>;
            adopt_external_task(principal: &str, request: &TaskAdoptRequest, claim: &TaskClaimInput, accepted_project: &ProjectRegistrationView, scope_admission: Result<()>, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskAdoptResponse>>;
            advance_context_notes_cursor(seq: i64) -> Result<()>;
            advance_task_infra_retry(task: &str, now: i64) -> Result<Vec<Event>>;
            apply_drained_task_plan(task_id: &str, now: i64) -> Result<Vec<Event>>;
            apply_task_config(scope: &CommandScope, request: &eliot_core::api::CommandSubmitRequest, qualified_effort: &str, now: i64) -> Result<Change<eliot_core::api::CommandSubmitResponse>>;
            attach_chats(principal: &str, request: &ChatAttachRequest, now: i64) -> Result<Change<ChatOrganizationMutationResponse>>;
            background_wake_finish(id: &str, generation: i64, command_id: Option<&str>, final_state: &str, now: i64) -> Result<bool>;
            background_wake_mark_delivery_pending(id: &str, generation: i64, command_id: &str, verb: &str) -> Result<bool>;
            begin_automatic_cleanup_apply(request: &CleanupApplyRequest, now: i64) -> Result<ReservedCleanup>;
            begin_cleanup_apply(principal: &str, request: &CleanupApplyRequest, now: i64, job: bool) -> Result<ReservedCleanup>;
            reconcile_cleanup_receipt(principal: &str, request: &CleanupApplyRequest) -> Result<Option<(CleanupPlan, CleanupApplyResponse)>>;
            begin_integration_check(id: &str, run: &TaskCheckRun, environment_digest: &str, diagnostic_digest: &str, receipt: &mut TaskCheckReceipt, now: i64) -> Result<Option<String>>;
            begin_integration_push(id: &str, qualified: TaskPushTarget<'_>, scan: &SecretScanKey, sender_boot: &str, ci_observed_at: Option<i64>, now: i64) -> Result<TaskPushAdmission>;
            begin_remote_task_start(scope: &CommandScope, vendor: &str, repository_owner: &str, repository_name: &str, repository_id: u64, forge_binding: &str, launch_marker: &str, now: i64) -> Result<bool>;
            #[cfg(any(windows, target_os = "linux"))]
            arm_detached_task_check(run: &TaskCheckRun, process: &ProcessIdentity) -> Result<()>;
            arm_local_secret_scan(launch: &ScanLaunch, key: &SecretScanKey, publication: Option<&TaskCheckReceipt>) -> Result<()>;
            begin_secret_scan(scope: &CommandScope, key: &SecretScanKey, receipt: &TaskCheckReceipt, now: i64) -> Result<Option<SecretScanWork>>;
            begin_task_check(task: &str, run: &mut TaskCheckRun, environment_digest: &str, diagnostic_digest: &str, receipt: TaskCheckReceipt, now: i64) -> Result<bool>;
            begin_task_detector_steer(steer: &TaskDetectorSteer, text: Result<String>, disk_blocker: Option<String>, now: i64) -> Result<Change<Option<eliot_core::TaskAttemptInitialSendParams>>>;
            begin_task_initial_turn(scope: &CommandScope, turn_op_id: &str, text: Result<String>, now: i64) -> Result<Option<(String, eliot_core::TaskAttemptInitialSendParams)>>;
            begin_task_start(scope: &CommandScope, now: i64) -> Result<bool>;
            begin_task_stop(scope: &CommandScope, now: i64) -> Result<Option<CommandState>>;
            begin_workspace_git_effect(command_id: &str, expected: &WorkspacePreparation, removal_tip: Option<&str>, now: i64) -> Result<WorkspaceGitReservation>;
            bind_harness_auth_hold(harness: &str, scope: &str, updated_at: i64) -> Result<()>;
            cancel_handoff_input(principal: &str, request: &CommandCancelRequest, now: i64) -> Result<Change<CommandCancelResponse>>;
            claim_harness_check(harness: &str, version: &str, profile: &str, now: i64) -> Result<bool>;
            claim_harness_login(harness: &str, revision: &str, now: i64) -> Result<AuthDesktopClaimResponse>;
            claim_project_manager(principal: &str, request: &ProjectAssignmentClaimRequest, now: i64) -> Result<Change<ProjectAssignmentResult>>;
            claim_remote_project_manager(principal: &str, request: &ProjectAssignmentClaimRequest, now: i64) -> Result<Change<ProjectAssignmentResult>>;
            claim_timed_attention_step(agent: &str, generation: i64, reason: Option<&str>, reaction: &AttentionStep, after_question: Option<i64>, now: i64) -> Result<Option<Event>>;
            claim_turn_safe_point_context(agent_id: &str, generation: i64, turn_id: &str, consumer_id: &str, callback: (&str, &Value), now: i64) -> Result<Change<Vec<ContextItem>>>;
            clear_provider_hold(principal: &str, request: &ProviderClearHoldRequest, now: i64) -> Result<Change<ProviderClearHoldResponse>>;
            clear_retired_text_quota_holds(harness: &str, now: i64) -> Result<Vec<eliot_core::Event>>;
            close_native_sources(agent: &str, generation: i64, now: i64) -> Result<Vec<Event>>;
            commit_acl_repair_notice(notice: &eliot_core::api::NotifyDefinitionArgs, now: i64) -> Result<Event>;
            commit_observe_event(agent: Option<&str>, generation: Option<i64>, kind: &str, data: Value, now: i64) -> Result<Event>;
            continue_due_provider_task(task: &str, hold: Option<&str>, reactions_enabled: bool, now: i64) -> Result<Vec<Event>>;
            create_task_from_launch(launch: &SubmitCommand, definition: TaskDefinition, expected_revisions: (i64, i64), binding: Option<TaskLaunchBinding>, check_binding: Option<TaskLaunchCheckBinding>, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskMutationResponse>>;
            create_task_from_trigger(trigger: eliot_store::TriggerAdmission<'_>, request: &TaskCreateRequest, scope_admission: Result<()>, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskMutationResponse>>;
            detach_chats(principal: &str, request: &ChatDetachRequest, now: i64) -> Result<Change<ChatOrganizationMutationResponse>>;
            dispatch(id: &str, now: i64) -> Result<Change<Command>>;
            dispatch_stop_interrupt(stop_id: &str, now: i64) -> Result<Change<Command>>;
            dispatch_with_native_store_binding(id: &str, now: i64, expected_agent: &Agent, binding: &eliot_core::ProfileStoreResult) -> Result<Change<Command>>;
            drain_var_write_group(now: i64) -> Result<Vec<VarSetGroupOutcome>>;
            enqueue_launch(principal: &str, original: &SubmitCommand, request: SubmitCommand, project: &str, context: SubmissionContext<'_>, direct: bool, reason: LaunchWaitReason, now: i64) -> Result<LaunchIntentView>;
            enqueue_var_set(write: &GroupedVarSet, now: i64) -> Result<VarSetAdmission>;
            ensure_git_source(agent: &str, generation: i64, workspace: &str, now: i64) -> Result<Vec<Event>>;
            ensure_process_source(agent: &str, generation: i64, now: i64) -> Result<Vec<Event>>;
            expire_parked_restart(restart_id: &str, now: i64) -> Result<Change<Option<Error>>>;
            fail_switch_preparation(id: &str, error: &Error, policy: &eliot_core::SecretPolicy, now: i64) -> Result<Change<Command>>;
            fence_refused_runtime(agent: &str, generation: i64, namespace: &str) -> Result<bool>;
            finish_local_check_cleanup(run: &TaskCheckRun) -> Result<()>;
            finish_switch(id: &str, policy: &eliot_core::SecretPolicy, brief: &PreparedSwitchBrief, now: i64) -> Result<Change<SwitchResponse>>;
            group_by_content(principal: &str, request: &ChatGroupRequest, now: i64) -> Result<Change<ChatOrganizationMutationResponse>>;
            handoff(principal: &str, request: &HandoffRequest, policy: &eliot_core::SecretPolicy, owner_process: Option<&OwnerProcess>, facts: &BriefFacts, now: i64) -> Result<HandoffAdmission>;
            hold_task_provider_auth(scope: &CommandScope, now: i64) -> Result<Vec<Event>>;
            import_update_commit(attempt: &str, now: i64) -> Result<Option<Event>>;
            inference_credential(method: &str, request: &InferenceCredentialRequest, hash: &str, result: &InferenceCredentialResponse, now: i64) -> Result<Value>;
            inference_recover() -> Result<()>;
            inference_rotation_read(client: &str, version: i64, seq: i64) -> Result<()>;
            inference_text(client: &str, version: i64, request: &InferenceTextRequest, route: &Value, now: i64) -> Result<(InferenceReceipt, bool)>;
            launch_project_manager(request: &ProjectAssignmentLaunchRequest, prepared: Result<(CommandSubmission, Option<WorkspacePreparationInput>)>, owner_process: Option<&OwnerProcess>, now: i64) -> Result<(Change<ProjectAssignmentResult>, Option<String>)>;
            mail_send_as_swarm(request: &MailSendRequest, limits: MailLimits, now: i64) -> Result<MailSendResult>;
            mail_send_from_trigger(trigger: eliot_store::TriggerAdmission<'_>, request: &MailSendRequest, limits: MailLimits, now: i64) -> Result<MailSendResult>;
            maintain_task_provider_holds(now: i64, after: Option<String>) -> Result<Change<Option<String>>>;
            mark_lost_with_exit(agent: &str, generation: i64, now: i64, reason: &str, evidence: &AgentLossEvidence) -> Result<Vec<Event>>;
            mark_native_children_unavailable(producer: &str, producer_generation: i64, reason: &str, reader_closed: bool, now: i64) -> Result<Vec<Event>>;
            mark_remote_task_orphan(scope: &CommandScope, detail: &str, next_poll_at_ms: i64, now: i64) -> Result<Change<()>>;
            mark_task_custody_unknown(scope: &CommandScope, kind: TaskIntentKind, now: i64) -> Result<Vec<Event>>;
            mark_task_infra_fixed(principal: &str, request: &TaskInfraFixedRequest, secrets: &eliot_core::SecretPolicy, now: i64) -> Result<Change<TaskMutationResponse>>;
            mark_task_start_unknown(scope: &CommandScope, native_work: NativeWorkEvidence, now: i64) -> Result<Change<bool>>;
            note_harness_installed(harness: &str, version: Option<&str>, now: i64) -> Result<bool>;
            note_launch_wait(intent: &PendingLaunch, reason: LaunchWaitReason, route: Option<&str>, rejected: bool) -> Result<()>;
            note_task_turn_send_failure(input: &eliot_core::TaskAttemptInitialSendParams, turn_op_id: &str, not_dispatched: bool, now: i64) -> Result<bool>;
            notice_claim(recipient: &str, notice_command: &str, now: i64) -> Result<Option<NoticeClaim>>;
            observe_processes(agent: &str, generation: i64, records: &[ProcessRecord], now: i64) -> Result<Vec<Event>>;
            observe_workspace_processes(agent: &str, target_generation: i64, snapshot: &ProcessSnapshot, now: i64) -> Result<Vec<Event>>;
            pause_unresolved_launch_probes(now: i64) -> Result<Vec<eliot_core::Event>>;
            begin_integration_preparation(id: &str, now: i64) -> Result<()>;
            cancel_unpublished_integration(id: &str, now: i64) -> Result<Option<(Vec<Event>, bool)>>;
            finish_integration_rebuild(id: &str, scan: &SecretScanKey, now: i64) -> Result<(Vec<Event>, Option<String>)>;
            plan_task_checkpoint(input: &eliot_store::TaskCheckpointInput, transport: &FrozenGitFetch, tip: &str, now: i64) -> Result<bool>;
            prepare_task_checkpoint_send(id: &str, expected_old: Option<&str>, scan_key: &SecretScanKey, paths: &[String], limits: MailLimits, now: i64) -> Result<Option<Change<MailSendResponse>>>;
            plan_task_integration(id: &str, candidate: &TaskPublicationCandidate, transport: &FrozenGitFetch, wake_ticket: Option<i64>, now: i64) -> Result<Option<Event>>;
            recheck_publication_inputs(task: &str, now: i64) -> Result<Vec<Event>>;
            record_integration_current_base(id: &str, next: &str, observed: &str, now: i64) -> Result<(Vec<Event>, Option<String>)>;
            record_integration_squash(id: &str, push_id: &str, new_oid: &str, now: i64) -> Result<(Vec<Event>, Option<String>)>;
            release_expired_integration_review_reservation(task: &str, now: i64) -> Result<Option<Event>>;
            refresh_merge_gates(now: i64) -> Result<Vec<Event>>;
            plan_task_start_readback(start: &CommandScope, readback_op_id: &str, now: i64) -> Result<TaskRuntimeIntent>;
            prepare_provider_hold_recovery(plan: &ProviderHoldRecovery, now: i64) -> Result<Vec<eliot_core::Event>>;
            edit_project_owner_decision(principal: &str, request: &eliot_core::api::ProjectOwnerDecisionEdit, policy: &eliot_core::SecretPolicy, now: i64) -> Result<eliot_core::api::ProjectOwnerDecisionRevision>;
            project_transfer(request: &ProjectTransferRequest, launch: Option<Result<CommandSubmission>>, policy: &eliot_core::SecretPolicy, mail_limits: eliot_core::api::MailLimits, owner_process: Option<&OwnerProcess>, now: i64) -> Result<Change<ProjectTransferResult>>;
            put_batch(batch: PreparedSourceBatch, now: i64) -> Result<BatchCommit>;
            put_native_child_batch(producer: &str, producer_generation: i64, batch: PreparedSourceBatch, now: i64) -> Result<BatchCommit>;
            put_session_usage_sample(agent: &str, generation: i64, turn_id: Option<&str>, usage: eliot_core::SessionUsage, now: i64) -> Result<eliot_core::SessionUsage>;
            put_tool_batch_group(batches: Vec<ReadyToolBatch>, now: i64) -> Vec<Result<BatchCommit>>;
            queue_fact_note(event: &Event, kind: &str, text: &str, id: Option<&str>, now: i64) -> Result<Change<Option<String>>>;
            recognize_registered_cargo_target(existing: &ArtifactView, discovered: &ArtifactView) -> Result<()>;
            reconcile_cleanup_artifact(observed: &ArtifactView, request: &ArtifactReconcileRequest, absent: bool, now: i64) -> Result<ArtifactView>;
            reconcile_remote_input_terminal(scope: &CommandScope, now: i64) -> Result<Change<bool>>;
            reconcile_command_evidence(ids: &[String], now: i64) -> Result<Vec<Event>>;
            reconcile_task_replacement(input: &TaskClaimInput, now: i64) -> Result<Vec<Event>>;
            record_automatic_cleanup(data: Value, now: i64) -> Result<Event>;
            record_cleanup_sweep_decisions(total: usize, entries: &[(String, i64, String)], now: i64) -> Result<Option<Event>>;
            record_controlled_source_gap(gap: SourceGap, can_continue: bool, now: i64) -> Result<Change<SourceGapAck>>;
            record_git_observation(agent: &str, generation: i64, snapshot: &GitSnapshot, hints: &[FileChangeHint], through: u64, now: i64, checkpoint: bool) -> Result<Vec<Event>>;
            record_harness_check_passed(harness: &str, version: &str, profile: &str, now: i64) -> Result<()>;
            record_integration_rebuild(prepared: PreparedIntegrationRebuild, now: i64) -> Result<Vec<Event>>;
            record_known_artifact(artifact: ArtifactView) -> Result<()>;
            create_model_catalogue(row: &mut ModelCatalogueArtifact, create: impl FnOnce() -> Result<String>) -> Result<()>;
            plan_model_catalogue_removal(row: &ModelCatalogueArtifact) -> Result<bool>;
            settle_model_catalogue(row: &ModelCatalogueArtifact, confirm: fn(&ModelCatalogueArtifact) -> Result<()>) -> Result<ModelCatalogueSettlement>;
            record_launch_owner_rules_delivery(command_id: &str, view: &OwnerRulesDeliveryView) -> Result<bool>;
            record_local_check_outcome(run: &TaskCheckRun, outcome: TaskCheckOutcome, now: i64) -> Result<()>;
            record_native_child_source_gap(producer: &str, producer_generation: i64, gap: SourceGap, now: i64) -> Result<Change<SourceGapAck>>;
            record_native_exit_gaps(agent: &str, generation: i64, reason: &str, preserve_pending: bool, now: i64) -> Result<Vec<Event>>;
            record_native_reader_unavailable(agent: &str, generation: i64, reason: &str, reader_closed: bool, now: i64) -> Result<Vec<Event>>;
            record_owned_reader_drained(agent: &str, generation: i64, now: i64) -> Result<Vec<Event>>;
            record_owner_submission(method: &str, mutation_id: Option<&str>, process: &OwnerProcess, now: i64) -> Result<Event>;
            record_owner_submission_group(submissions: &[(String, Option<String>, OwnerProcess)], now: i64) -> Vec<Result<Event>>;
            record_rejected_batch_gap(gap: SourceGap, producer: (&str, i64), now: i64) -> Result<Change<SourceGapAck>>;
            record_remote_task_observation(scope: &CommandScope, task_id: Option<&str>, session_id: Option<&str>, poll_cursor: i64, last_observation: Option<&str>, provider_state: Option<&str>, state_class: RemoteProviderStateClass, next_poll_at_ms: i64, now: i64) -> Result<Change<bool>>;
            record_restart_and_seal(id: &str, principal: &str, semantic_payload: &Value, result: &Value, now: i64, sources: RestartSources<'_>) -> Result<(WriteAdmission, Vec<Event>)>;
            record_restart_capacity_retained(agent: &str, generation: i64, missing: &str, now: i64) -> Result<Vec<Event>>;
            record_source_gap(gap: SourceGap, now: i64) -> Result<Change<SourceGapAck>>;
            record_source_handoff(handoff: SourceHandoff, now: i64) -> Result<Change<SourceHandoffAck>>;
            record_swarm_mcp_tool_completed(agent: Option<(&str, i64)>, call_id: &str, status: SwarmMcpToolStatus, now: i64) -> Result<Vec<Event>>;
            record_swarm_mcp_tool_started(agent: Option<(&str, i64)>, call_id: &str, method: &str, now: i64) -> Result<(bool, Option<String>, Vec<Event>)>;
            record_task_control_notice(message: &str, now: i64) -> Result<()>;
            record_unreplayable_child_gap(producer: (&str, i64), subject: (&str, i64), source: &str, now: i64) -> Result<Vec<Event>>;
            record_write(id: &str, principal: &str, method: &str, semantic_payload: &Value, result: &Value, now: i64) -> Result<WriteAdmission>;
            #[cfg(windows)]
            recover_harness_logins(now: i64, gone: &[AuthConsoleIdentity]) -> Result<Vec<Event>>;
            record_daemon_restart_failure(incident: ulid::Ulid, wait: &OwnerWait, occurred_at: i64) -> Result<()>;
            recover_writer(now: i64) -> Result<bool>;
            refuse_remote_task_start(scope: &CommandScope, reason: &str, now: i64) -> Result<Change<()>>;
            register_artifact(principal: &str, request: &ArtifactRegisterRequest, path: &str, identity: &str, now: i64) -> Result<ArtifactView>;
            register_native_child(producer: &str, producer_generation: i64, request: ChildRegistration, now: i64) -> Result<Change<ChildRegistrationAck>>;
            reject_workspace_resume(command_id: &str, error_outcome: &Value, now: i64) -> Result<Change<Command>>;
            release_expired_provider_holds(now: i64, limit: usize) -> Result<Vec<eliot_core::Event>>;
            release_restart_closed_generation(agent: &str, generation: i64, evidence: &str, orphan_possible: bool, now: i64) -> Result<Vec<Event>>;
            release_unsent_task_mail(admission: &TaskTurnAdmission) -> Result<()>;
            replan_after_child_change(task_id: &str, now: i64) -> Result<Vec<Event>>;
            request_harness_login(harness: &str, revision: Option<&str>, manual: bool, supported: bool, now: i64) -> Result<AuthLoginStatus>;
            request_workspace_cancel(stop_command: &str, start_command: &str, target_generation: i64, now: i64) -> Result<Change<WorkspacePreparation>>;
            reserve_automatic_handoff(candidate: &AutomaticHandoff, withheld_fresh_session: bool, policy: &eliot_core::SecretPolicy, now: i64) -> Result<Change<Option<SwitchResponse>>>;
            reserve_native_recovery(principal: &str, request: &CleanupApplyRequest, plan: &CleanupPlan, response: &CleanupApplyResponse) -> Result<Option<Arc<Vec<String>>>>;
            reserve_switch(principal: &str, request: &SwitchRequest, policy: &eliot_core::SecretPolicy, reservation: SwitchReservation<'_>, now: i64) -> Result<Change<SwitchResponse>>;
            reserve_task_workspace(scope: &CommandScope, input: &WorkspacePreparationInput, handoff: Option<&TaskWorkspaceHandoff>, now: i64) -> Result<TaskWorkspaceCustody>;
            resolve_command_with_absent_removal(request: &CommandResolveRequest, preparation: &WorkspacePreparation, outcome: &eliot_core::WorkspaceRemovalOutcome, now: i64) -> Result<Change<CommandResolveResponse>>;
            resolve_command_with_readback(principal: &str, request: &CommandResolveRequest, readback: Option<&ConfigureReadback>, now: i64) -> Result<Change<CommandResolveResponse>>;
            resolve_command_with_workspace_launch_cleanup(principal: &str, request: &CommandResolveRequest, preparation: &WorkspacePreparation, cleanup: &WorkspaceLaunchCleanup, now: i64) -> Result<Change<CommandResolveResponse>>;
            resolve_turn(principal: &str, request: &TurnResolveRequest, proof: Option<&TurnInactiveProof>, now: i64) -> Result<Change<TurnResolveResponse>>;
            retain_cleanup_plan(principal: &str, plan: &CleanupPlan) -> Result<()>;
            retire_observer_sources(now: i64) -> Result<Vec<Event>>;
            select_work_task(agent: &str, generation: i64, command: &str, now: i64) -> Result<Option<String>>;
            set_check_cleanup_wait(run: &TaskCheckRun, detail: &str, now: i64) -> Result<()>;
            set_check_custody_wait(id: &str, waiting: bool, now: i64) -> Result<()>;
            set_git_source_status(agent: &str, generation: i64, health: &str, closed: bool, now: i64) -> Result<Vec<Event>>;
            set_hierarchy_limits(limits: eliot_core::api::HierarchyLimits) -> Result<()>;
            set_process_source_status(agent: &str, generation: i64, health: &str, closed: bool, now: i64) -> Result<Vec<Event>>;
            set_source_health(update: SourceHealthUpdate, now: i64) -> Result<Change<SourceHealthUpdate>>;
            set_workspace_process_source_status(agent: &str, target_generation: i64, health: &str, closed: bool, now: i64) -> Result<Vec<Event>>;
            settle(id: &str, state: CommandState, outcome: Option<Value>, now: i64) -> Result<Change<Command>>;
            settle_cleanup_item(principal: &str, request: &CleanupApplyRequest, response: &mut CleanupApplyResponse, artifact: &ArtifactView, outcome: &CleanupItemOutcome, preserved_archive: Option<&str>) -> Result<()>;
            settle_pending_aux_report(task_id: &str, now: i64) -> Result<Vec<Event>>;
            settle_historical_turn(captured: &HistoricalTurn, status: TurnResolveStatus, now: i64) -> Result<Vec<Event>>;
            settle_local_secret_scan_retry(retry: &LocalSecretScanRetry, key: Option<&SecretScanKey>, outcome: SecretScanOutcome, diagnostic: Option<(&str, &str)>, now: i64) -> Result<Vec<Event>>;
            settle_native_session_readback(observed: &ArtifactView, present: bool, now: i64) -> Result<()>;
            settle_missing_generation_directory(observed: &ArtifactView, now: i64) -> Result<ArtifactView>;
            settle_observe_detach(command_id: &str, result: Value, now: i64) -> Result<Change<Command>>;
            settle_recovered_turn(captured: &Agent, binding: &ActiveTurnRecovery, outcome: RecoveredTurn, now: i64) -> Result<Vec<Event>>;
            settle_remote_task_terminal(scope: &CommandScope, task_id: &str, session_id: &str, terminal_id: &str, state_class: RemoteProviderStateClass, branch: Option<&str>, oid: Option<&str>, now: i64) -> Result<Change<()>>;
            settle_secret_scan(scope: &CommandScope, key: &SecretScanKey, id: &str, outcome: SecretScanOutcome, now: i64) -> Result<(bool, Vec<Event>)>;
            settle_stop_after_proven_exit(id: &str, outcome: Value, now: i64) -> Result<Change<Command>>;
            settle_stopped(request: &SettleStoppedRequest, now: i64) -> Result<Change<SettleStoppedResponse>>;
            settle_task_launch_refused(scope: &CommandScope, refusal: TaskLaunchRefusal<'_>, pre_native_exit: Option<(&ProcessIdentity, i64, bool)>, native_work: NativeWorkEvidence, stop_op_id: &str, now: i64) -> Result<Change<bool>>;
            settle_task_start_recovery(start: &CommandScope, prepared: Option<PreparedTaskStop>, resume_op_id: &str, stop_op_id: &str, now: i64) -> Result<Change<bool>>;
            settle_unspawned_start(id: &str, outcome: Value, now: i64) -> Result<Change<Command>>;
            settle_workspace_cancel(stop_command: &str, start_command: &str, target_generation: i64, outcome: WorkspaceCancelOutcome, now: i64) -> Result<Change<WorkspacePreparation>>;
            settle_workspace_creation(command: &str, target_generation: i64, outcome: WorkspaceCreationOutcome, now: i64) -> Result<Change<WorkspacePreparation>>;
            settle_workspace_removal(command: &str, target_generation: i64, outcome: WorkspaceRemovalOutcome, now: i64) -> Result<Change<WorkspacePreparation>>;
            skip_context_notes(after: i64, through: i64, message: &str, now: i64) -> Result<Event>;
            submit(principal: &str, request: SubmitCommand, now: i64) -> Result<Admission>;
            submit_claimed_attention_command(principal: &str, request: SubmitCommand, preparation: Option<WorkspacePreparationInput>, restart_send: Option<&str>, agent: &str, generation: i64, reaction: &AttentionStep, now: i64) -> Result<Option<(Admission, Event)>>;
            submit_command_group(items: Vec<CommandSubmitGroupItem>, now: i64) -> Vec<Result<Admission>>;
            submit_manager_worktree_cleanup(principal: &str, apply_id: &str, artifact_id: &str, request: &SubmitCommand, now: i64) -> Result<Admission>;
            submit_restart_resume(request: SubmitCommand, continuation_brief: bool, now: i64) -> Result<Admission>;
            submit_task_fact(scope: &CommandScope, credential_digest: &str, kind: TaskFactKind, request: &TaskFactRequest, committed_diff: Result<()>, now: i64) -> Result<Change<TaskFactReceipt>>;
            submit_task_verdict(scope: &CommandScope, credential_digest: &str, request: &TaskVerdictRequest, now: i64) -> Result<Change<TaskMutationResponse>>;
            submit_with_context(principal: &str, request: CommandSubmission, preparation: Option<WorkspacePreparationInput>, context: SubmissionContext<'_>, now: i64) -> Result<Admission>;
            supersede_stale_task_checks(task: &str, now: i64) -> Result<()>;
            sync_disk_reserve_wait(volume: u64, wait: Option<&eliot_core::api::OwnerWait>, now: i64) -> Result<()>;
            sync_runtime_journal_wait(scope: &eliot_core::ExecutionScope, blocked: bool, now: i64) -> Result<()>;
            tag_agents(principal: &str, request: &ChatTagRequest, now: i64) -> Result<Change<ChatOrganizationMutationResponse>>;
            trigger_firing_needs_dispatch(trigger: TriggerAdmission<'_>) -> Result<bool>;
            update_cleanup_job(principal: &str, id: &str, method: &str, result: Value, finished_at: Option<i64>) -> Result<()>;
        }

        macro_rules! writes {
        (@control $s:ident, $name:ident($($arg:expr,)*)) => {{
            let admission = $s.control_record();
            async move {
                admission.await.change(|store| store.$name($($arg,)*))
            }
        }};
        (@ordinary $s:ident, $name:ident($($arg:expr,)*)) => {{
            let acquire = $s.acquire(stringify!($name));
            async move {
                let mut guard = acquire.await;
                guard.writer().$name($($arg,)*)
            }
        }};
        ($lane:ident; $($(#[$attr:meta])* $name:ident( $($arg:ident: $ty:ty),* $(; $($rest:ident: $other:ty),*)? ) -> $result:ty;)*) => {
            impl StoreLock {
                $(
                    $(#[$attr])*
                    #[track_caller]
                    pub(crate) fn $name(&self, $($arg: $ty,)* $($($rest: $other,)*)?)
                        -> impl Future<Output = eliot_core::Result<$result>>
                    {
                        writes!(@$lane self, $name($($arg,)* $(crate::common::now_ms(), $($rest,)*)?))
                    }
                )*
            }
        };
    }
        writes! { control;
            // Only Store can resolve an Inbox choice (including a recommendation) to a Stop.
            admit_owner_decision(request: &OwnerDecideRequest, action_id: String; confirmed: &StuckStates) -> OwnerDecisionAdmission;
            bind_owner_decision_batch(id: &str, payload: &Value, decisions: &[OwnerDecideRequest];) -> Vec<OwnerDecideRequest>;
            // The Windows launch callback still holds journal admission.
            record_local_secret_scan_process(launch: &ScanLaunch, key: &SecretScanKey, process: &ProcessIdentity) -> ();
        }
        writes! { ordinary;
            begin_command_retention(days: i64, now: i64) -> eliot_store::CommandRetention;
            settle_integration_check(id: &str, run: &TaskCheckRun, outcome: TaskCheckOutcome;) -> (Vec<Event>, bool);
            hold_unsent_publication(id: &str, reason: &str, error: &Error;) -> Vec<Event>;
            wait_for_integration_origin(id: &str, reason: &str;) -> Vec<Event>;
            release_interrupted_harness_checks(now: i64) -> Vec<String>;
            record_known_artifact(artifact: ArtifactView) -> ();
            admit_live_task_mail(attached: &CommandScope, delivery: &str;) -> Option<(TaskTurnAdmission, TaskTurnAction)>;
            update_cleanup_job(principal: &str, id: &str, method: &str, result: Value, finished_at: Option<i64>) -> ();
            edit_extension_config(request: &ConfigEditRequest;) -> ConfigGetResponse;
            prepare_settings_history(previous_revision: Option<&str>, current_revision: &str, changed_sections: &[SettingsSection], author: &str; route_update: Option<SettingsRouteUpdate>) -> i64;
            reconcile_project_registrations(principal: &str, inputs: &[ProjectRegistrationInput];) -> Change<(Vec<ProjectRegistrationView>, bool)>;
            reconcile_settings_history(current_revision: Option<&str>) -> ();
            remove_project_registrations(ids: &[String]) -> ();
            settle_project_cleanup(request: &CleanupApplyRequest, response: &CleanupApplyResponse) -> ();
            settle_settings_history(revision: i64, status: SettingsHistoryStatus) -> ();
            upsert_project_registration(principal: &str, input: &ProjectRegistrationInput;) -> Change<(ProjectRegistrationView, bool)>;
            inference_retirement_complete(client: &str, id: &str) -> ();
            ensure_background_wake_indexes() -> ();
            #[cfg(windows)]
            commit_failed_generation_job_exit(snapshot: &FailedGenerationExitSnapshot;) -> Vec<Event>;
            resolve_failed_custody(request: &FailedCustodyResolveRequest, observed: &FailedGenerationExitSnapshot;) -> Change<FailedCustodyResolveResponse>;
            arm_task_integration_sender(id: &str) -> ();
            #[cfg(any(windows, target_os = "linux"))]
            arm_checkpoint_pin(id: &str, boot: &str;) -> bool;
            #[cfg(any(windows, target_os = "linux"))]
            record_checkpoint_pin_process(id: &str, boot: &str, process: &ProcessIdentity;) -> bool;
            #[cfg(any(windows, target_os = "linux"))]
            settle_checkpoint_pin(id: &str, boot: &str, process: &ProcessIdentity, observed_tip: &str;) -> bool;
            #[cfg(any(windows, target_os = "linux"))]
            refuse_checkpoint_pin(id: &str, boot: &str, closed_process: Option<&ProcessIdentity>;) -> bool;
            #[cfg(any(windows, target_os = "linux"))]
            arm_task_checkpoint_release(id: &str, boot: &str;) -> bool;
            #[cfg(any(windows, target_os = "linux"))]
            record_task_checkpoint_release_process(id: &str, boot: &str, process: &ProcessIdentity;) -> bool;
            #[cfg(any(windows, target_os = "linux"))]
            reset_unspawned_task_checkpoint_release(id: &str, boot: &str;) -> bool;
            #[cfg(any(windows, target_os = "linux"))]
            settle_task_checkpoint_release(id: &str, boot: &str, process: &ProcessIdentity;) -> bool;
            retain_task_checkpoint(expected: &eliot_store::TaskCheckpointStep, closed_sender: Option<&ProcessIdentity>, reason: eliot_store::TaskCheckpointDisposition;) -> Vec<Event>;
            record_checkpoint_lease_rejection(expected: &eliot_store::TaskCheckpointStep;) -> bool;
            refresh_task_checkpoint_lease(expected: &eliot_store::TaskCheckpointStep, prefix: &str;) -> bool;
            settle_task_checkpoint_tip(expected: &eliot_store::TaskCheckpointStep, observed_tip: &str, already_present: bool;) -> bool;
            arm_task_checkpoint_send(id: &str, boot: &str, installed_scan_key: &eliot_core::api::SecretScanKey;) -> bool;
            record_task_checkpoint_send_process(id: &str, boot: &str, process: &ProcessIdentity;) -> bool;
            reset_unspawned_task_checkpoint_send(id: &str, boot: &str;) -> bool;
            arm_integration_process(id: &str) -> ();
            record_task_integration_sender(id: &str, process: &ProcessIdentity) -> ();
            record_integration_process(id: &str, process: &ProcessIdentity) -> ();
            close_task_integration_sender(id: &str) -> ();
            clear_integration_process(id: &str) -> ();
            integration_cleanup(id: &str;) -> Option<(IntegrationCustody, ScratchArtifact)>;
            retain_integration_cleanup(id: &str, cause: &Error;) -> ();
            complete_integration_cleanup(row: &ScratchArtifact;) -> ();
            record_task_workspace_process(scope: &CommandScope, process: &ProcessIdentity;) -> ();
            acknowledge_interrupt(id: &str, reported_command: Option<&str>, reported_turn: Option<&str>, still_queued: Option<&Value>;) -> Vec<Event>;
            acknowledge_task_export_notice(notice: &TaskExportNotice) -> ();
            admit_task_aggregate_reviewer(candidate: &eliot_store::TaskAggregateReview, choices: &[TaskAnalysisRoute], attempt_id: &str, start_op_id: &str;) -> Vec<Event>;
            admit_task_analyst(subject: &eliot_core::AnalysisSubject, scan: &SecretScanKey, choices: &[TaskAnalysisRoute], attempt_id: &str, start_op_id: &str;) -> Change<bool>;
            admit_task_reviewer(scope: &CommandScope, subject: &TaskVerdictSubject, choices: &[TaskAnalysisRoute];) -> Vec<Event>;
            advance_work_truth_cursor(event: &Event, skip: Option<&str>;) -> Vec<Event>;
            apply_agent_config(command_id: &str;) -> AgentConfig;
            apply_agent_config_native(command_id: &str; native_model: Option<String>, native_effort: Option<String>) -> AgentConfig;
            apply_unknown_native_configure(proof: &ConfigureReadback;) -> eliot_store::AgentConfig;
            archive_agent_tree(id: &str, agent: &str, archived: bool;) -> Change<AgentTreeResponse>;
            background_wake_admit_inject(wake: &BackgroundWakeRecord, active_turn: &str, text: &str, now: i64) -> Change<Option<String>>;
            background_wake_arm(input: &BackgroundWakeArmInput, now: i64) -> Option<BackgroundWakeRecord>;
            background_wake_begin_delivery(id: &str, generation: i64, outcome_kind: &str, exit_code: Option<i32>, output_tail: Option<&str>, note_text: &str) -> bool;
            background_wake_delivery_pre_admission_failure(id: &str, generation: i64, now: i64) -> bool;
            background_wake_finish(id: &str, generation: i64, command_id: Option<&str>, final_state: &str, now: i64) -> bool;
            background_wake_prune(now: i64, limit: usize) -> usize;
            begin_cleanup_apply(principal: &str, request: &CleanupApplyRequest; job: bool) -> ReservedCleanup;
            begin_integration_forge(id: &str, intent: &TaskForgeIntent, observed_main: &str, scan: &SecretScanKey, sender_boot: &str;) -> ();
            begin_local_secret_scan_retry(retry: &LocalSecretScanRetry, key: &SecretScanKey, receipt: &TaskCheckReceipt, now: i64) -> bool;
            begin_task_cleanup_effect(id: &str, effect: TaskCleanupEffect, tip: (&str, Option<&str>, bool), boot: &str; update_accepted: bool) -> Change<bool>;
            begin_task_stop(scope: &CommandScope;) -> Option<CommandState>;
            begin_git_removal(row: &GitResource, op: &str, boot: &str) -> ();
            bind_git_sender(op: &str, armed: bool, process: Option<&ProcessIdentity>) -> ();
            begin_workspace_git_effect(command_id: &str, expected: &WorkspacePreparation, removal_tip: Option<&str>;) -> WorkspaceGitReservation;
            begin_workspace_setup(command: &str, target_generation: i64, index: usize;) -> Change<WorkspacePreparation>;
            bind_startup_recovery(resume: bool) -> ();
            #[cfg(windows)]
            startup_recovery_through() -> Option<i64>;
            bind_task_credential(scope: &CommandScope, digest: &str, instance: Option<&eliot_store::TaskInstanceBinding>) -> ();
            #[cfg(windows)]
            settle_task_instance_removal(scope: &CommandScope, binding: &eliot_store::TaskInstanceBinding) -> ();
            block_task_export(task_id: &str, rev: i64, reason: &str, notice_id: &str) -> ();
            claim_release(principal: &str, request: &ClaimReleaseRequest;) -> Change<ClaimReleaseResponse>;
            claim_set(principal: &str, request: &ClaimSetRequest;) -> Change<ClaimSetResponse>;
            clear_changed_model_hold(expected: &ProviderHold, revision: &str;) -> Vec<eliot_core::Event>;
            clear_observed_quota_hold(expected: &ProviderHold, observed_at_ms: i64, now: i64) -> Vec<eliot_core::Event>;
            clear_task_check_stall(id: &str;) -> ();
            clear_task_workspace_process(scope: &CommandScope, identity: &ProcessIdentity;) -> ();
            clear_workspace_removal_write_guard(expected: &WorkspacePreparation, command_id: &str) -> WorkspacePreparation;
            close_observed_pr_sender(id: &str, boot: &str, process: Option<&ProcessIdentity>) -> bool;
            commit_observe_event(agent: Option<&str>, generation: Option<i64>, kind: &str, data: Value, now: i64) -> Event;
            commit_rule_coordination(prepared: PreparedRuleCoordination<'_>, limits: MailLimits;) -> RuleCoordinationDispatch;
            confirm_revoked_task_workspace(stop: &CommandScope, workspace_process: Option<&ProcessIdentity>, present: bool;) -> ();
            confirm_task_workspace(scope: &CommandScope, worktree_identity: Option<&str>;) -> ();
            confirm_branch_retirement(row: &GitResource, artifact: &ArtifactView) -> ();
            confirm_cloud_pin(scope: &CommandScope, oid: &str) -> ();
            continue_task_retained_route(refused: &CommandScope;) -> Vec<Event>;
            decide_task_stop_callback(callback: &TaskStopCallback, live_until: Instant, capture: Option<&TaskTurnCapture>) -> Change<TaskStopDecision>;
            decide_task_stop_without_capture(callback: &TaskStopCallback, live_until: Instant) -> Option<Change<TaskStopDecision>>;
            defer_git_resource(id: &str, wait: &OwnerWait;) -> ();
            defer_harness_check_profile(harness: &str, reason: &str, now: i64) -> ();
            defer_provider_probe(expected: &ProviderHold; reason: &str) -> Vec<eliot_core::Event>;
            defer_remote_task_import(binding: &TaskRemoteImportBinding, error: Option<ErrorCode>;) -> Vec<Event>;
            defer_task_cleanup(id: &str, reason: &str;) -> Vec<Event>;
            defer_task_done(task: &str, seq: i64, detail: &str;) -> ();
            defer_task_runtime_intent(scope: &CommandScope, work: TaskIntentWork, detail: &str;) -> Vec<Event>;
            dispatch_interrupt_stop(interrupt_id: &str, runtime_unavailable: bool;) -> Option<Change<(Agent, Command)>>;
            edit_routes(request: &RoutesEditRequest;) -> Change<RoutesGetResponse>;
            edit_triggers(request: &TriggersEditRequest;) -> TriggersEditResponse;
            edit_workflow(request: &WorkflowEditRequest;) -> WorkflowGetResponse;
            ensure_workspace_process_source(agent: &str, target_generation: i64;) -> Vec<Event>;
            expire_next_input_contexts(;) -> Vec<Event>;
            external_ci_work(id: &str;) -> TaskExternalCiWork;
            fail_agent_delete(id: &str, agent: &str, native_subtree_generation: Option<i64>, error: &Error) -> ();
            fail_switch_preparation(id: &str, error: &Error, policy: &eliot_core::SecretPolicy;) -> Change<Command>;
            finish_agent_delete(id: &str, agent: &str, native_subtree_generation: Option<i64>;) -> Change<AgentTreeResponse>;
            finish_child_cleanup(child: &str, generation: i64, outcome: ChildCleanupOutcome, reason: &str, detail: Option<&str>) -> ();
            finish_unsent_origin_wait(id: &str, observed: &str;) -> Vec<Event>;
            hold_task_secret_scan(scope: &CommandScope, outcome: SecretScanOutcome, preparation_error: Option<&str>;) -> Vec<Event>;
            hold_trigger_event_gap(checkpoint: &TriggerCheckpointView;) -> ();
            inference_cancel(client: &str, version: i64, request: &InferenceCancelRequest;) -> Value;
            inference_claim(client: &str, id: &str) -> bool;
            inference_cleanup_complete(client: &str, id: &str) -> ();
            inference_finish(client: &str, id: &str, state: InferenceState, result: Option<(&str, usize)>) -> ();
            inference_release(client: &str, version: i64, request: &InferenceReleaseRequest;) -> Value;
            inference_retention_advance(client: &str, version: i64, request: &InferenceRetentionRequest;) -> Value;
            inference_success(client: &str, id: &str, digest: &str, bytes: usize, session: &str) -> ();
            inspect_agent_delete(id: &str, agent: &str, native_subtree_generation: Option<i64>;) -> Change<(Option<AgentTreeResponse>, Vec<Agent>)>;
            install_plugin_sources(agent: &str, generation: i64, start_command_id: &str, plan: &BTreeMap<String, String>;) -> ();
            mail_ack(principal: &str, request: &MailAckRequest;) -> Change<MailAckResponse>;
            mark_child_cleanup_notice_delivered(child: &str, generation: i64) -> ();
            mark_integration_ref_pending(id: &str, pending: bool) -> ();
            mark_task_custody_unknown(scope: &CommandScope, kind: TaskIntentKind;) -> Vec<Event>;
            notice_release(recipient: &str, notice_command: &str) -> ();
            observe_processes(agent: &str, generation: i64, records: &[ProcessRecord], now: i64) -> Vec<Event>;
            open_task_source(runtime: &CommandScope) -> ();
            plan_task_cleanup(candidate: &CommandScope; update_accepted: bool, cleanup_root: &str) -> Option<String>;
            park_task_cleanup_outside_root(id: &str, scope: &CommandScope, root: &str, path: &str;) -> Change<bool>;
            park_missing_task_repository(observed: &eliot_store::TaskCleanupStep;) -> Change<bool>;
            park_origin_sweep_project(project: &str;) -> ();
            plan_task_cleanup_wip(id: &str, wip: TaskWip) -> ();
            project_broadcast(principal: &str, request: &ProjectBroadcastRequest, owner_process: Option<&OwnerProcess>, admission_mode: Result<()>;) -> Change<ProjectBroadcastResponse>;
            prune_owner_inbox_snoozes(rows: &[OwnerInboxItemRef];) -> ();
            put_batch(batch: PreparedSourceBatch;) -> BatchCommit;
            queue_worktree_edit_note(event: &Event, paths: &[ContextEditPath];) -> Change<Option<String>>;
            rearm_task_planned_claims_on_boot(;) -> usize;
            reconcile_no_write_removal(workspace: &WorkspacePreparation, id: &str, proof: RemovalEvidence;) -> Change<bool>;
            reconcile_remote_terminal_controls(scope: &CommandScope;) -> ();
            reconcile_switch_checkout_fences(;) -> Vec<Event>;
            #[cfg(windows)]
            record_automatic_cache_cleanup(items: &[CleanupWorktreeCache];) -> Event;
            record_cleanup_discovery_slice(issues: Vec<CleanupInventoryIssue>, complete: bool) -> ();
            record_external_ci(id: &str, probe: &TaskExternalCiProbe, repository_id: Option<u64>, observations: &BTreeMap<String, ExternalCiObservation>;) -> (Option<i64>, Vec<Event>);
            record_handoff_waiting(candidate: &AutomaticHandoff, message: &str, withheld_routes_blocked: bool, fallback_empty: bool;) -> Vec<Event>;
            record_harness_check_failure(harness: &str, version: &str, profile: &str, failure: HarnessCheckFailure<'_>;) -> ();
            record_launch_instruction_delivery(command_id: &str, facts: &InstructionDeliveryView, expected_text: Option<&str>, delivered_text: Option<&str>;) -> bool;
            record_local_check_outcome(run: &TaskCheckRun, outcome: TaskCheckOutcome;) -> ();
            #[allow(clippy::too_many_arguments, reason = "Stall evidence is a flat Owner-visible fact row.")]
            record_task_check_stall(id: &str, check_id: &str, quiet_ms: u64, cpu_time_ns: u64, read_bytes: u64, written_bytes: u64, output_bytes: u64;) -> ();
            record_publication_failure(id: &str, reason: Option<&str>, error: &Error;) -> Vec<Event>;
            #[expect(clippy::too_many_arguments, reason = "One SQL operation binds all seven frozen remote result inputs")]
            record_remote_task_result(binding: &TaskRemoteImportBinding, base: &str, tree: &str, commit: &str, detector_fingerprint: &str, verification_rejection: Option<&str>, scan_key: &SecretScanKey;) -> Change<bool>;
            record_retired_native_store(artifact: ArtifactView, expected: &Agent) -> ();
            record_retirement_refs(workspace: &WorkspacePreparation, op: &str, refs: Vec<(String, String)>) -> ();
            record_startup_native_session(command_id: &str, artifact: ArtifactView) -> ();
            record_task_detector_after_exit(scope: &CommandScope, original: &CommandScope, exited: &ProcessIdentity, steer: &TaskDetectorSteer, turn_id: &str;) -> Vec<Event>;
            record_task_done_observation(submission: &TaskDoneSubmission, observation: TaskDoneObservation;) -> Vec<Event>;
            record_task_export(task_id: &str, rev: i64, oid: &str) -> ();
            record_task_native_session(scope: &CommandScope, native_scope: &str, native_ref: &str, ready: bool;) -> Change<bool>;
            record_task_resume(scope: &CommandScope, native_scope: &str, native_ref: &str;) -> Change<bool>;
            record_task_runtime_process(scope: &CommandScope, identity: &ProcessIdentity;) -> ();
            record_task_start_recovery_exit(start: &CommandScope, readback: &CommandScope, proof: &TaskStopProof) -> ();
            record_task_terminal_after_exit(scope: &CommandScope, process: &ProcessIdentity, readback: &TaskTerminalReadback, native_outcome: Option<eliot_core::api::TurnResolveStatus>;) -> Option<Event>;
            record_task_turn(scope: &CommandScope, turn_op_id: &str, turn_id: &str, stop_op_id: &str;) -> Change<bool>;
            record_work_task(agent: &str, generation: i64, task_ref: &str, command: &Command, select: bool;) -> ();
            recover_on_restart(runtime_readbacks: &[AgentRuntimeReadback];) -> Vec<Event>;
            refresh_cleanup_branch_tip(expected: &ArtifactView, tip: &str) -> ();
            reject_conflicting_follower(head_id: &str, ticket: i64, candidate: &TaskPublicationCandidate, main: &str, detail: &str;) -> Vec<Event>;
            release_project_manager(principal: &str, request: &ProjectAssignmentReleaseRequest;) -> Change<ProjectAssignmentResult>;
            release_unsent_task_mail(admission: &TaskTurnAdmission) -> ();
            reparent(principal: &str, request: &ReparentRequest;) -> Change<ReparentResponse>;
            report_harness_login(report: &AuthDesktopReportRequest;) -> (AuthDesktopReportResponse, bool, Vec<Event>);
            requalify_unpublished_integration(id: &str, reason: &str;) -> Vec<Event>;
            request_harness_login(harness: &str, revision: Option<&str>, manual: bool, supported: bool;) -> AuthLoginStatus;
            require_task_cleanup_effect(id: &str) -> ();
            reserve_agent_delete(id: &str, agent: &str, native_subtree_generation: Option<i64>, expected: &[Agent], plan: &CleanupPlan;) -> Option<AgentDeleteAttempt>;
            reserve_child_cleanup_ids(child: &str, generation: i64) -> ChildCleanupJob;
            reserve_integration_custody(record: &IntegrationCustody;) -> ScratchArtifact;
            reserve_scratch(owner: ScratchOwner, path: &std::path::Path;) -> ScratchArtifact;
            #[cfg(windows)]
            import_runtime_scratch(owner: ScratchOwner, path: &std::path::Path, identity: &str;) -> ();
            #[cfg(windows)]
            record_foreign_runtime_scratch(journal: &str;) -> ();
            bind_scratch(row: &ScratchArtifact, identity: &str) -> ScratchArtifact;
            settle_scratch(row: &ScratchArtifact, outcome: ScratchOutcome<'_>;) -> ();
            reserve_branch_retirement(op: &str, artifact: &ArtifactView, creating: bool, remote: Option<(&str, &str)>;) -> ();
            reserve_cloud_pin(scope: &CommandScope, input: &WorkspacePreparationInput, reference: &str, oid: &str) -> ();
            retain_cleanup_plan(principal: &str, plan: &CleanupPlan) -> ();
            retain_cleanup_plan_page(principal: &str, plan: &CleanupPlan, listing: Option<&str>) -> ();
            retain_launch_source_snapshot(id: &str, candidate: &serde_json::Value) -> serde_json::Value;
            retain_task_stop_exit(scope: &CommandScope, proof: &TaskStopProof) -> ();
            retire_owner_batch(id: &str) -> ();
            retry_child_cleanup_after(child: &str, generation: i64, retry_after: i64, detail: &str) -> ();
            select_trigger_slot(checkpoint: &TriggerCheckpointView, cursor: i64, source: TriggerSlotSource, matches: bool) -> Option<TriggerFiringView>;
            set_check_custody_wait(id: &str, waiting: bool;) -> ();
            set_git_source_status(agent: &str, generation: i64, health: &str, closed: bool;) -> Vec<Event>;
            set_workspace_process_source_status(agent: &str, target_generation: i64, health: &str, closed: bool;) -> Vec<Event>;
            settle_cleanup_item(principal: &str, request: &CleanupApplyRequest, response: &mut CleanupApplyResponse, artifact: &ArtifactView, outcome: &CleanupItemOutcome, preserved_archive: Option<&str>) -> ();
            settle_git_removal(row: &GitResource, outcome: &GitRemovalOutcome;) -> Option<Event>;
            rearm_parked_git_resources(common: Option<&str>, parked: GitParkReason;) -> usize;
            settle_integration_forge(id: &str, outcome: TaskForgeOutcome;) -> (Vec<Event>, Option<String>);
            settle_interrupted_local_scan(writer: &LocalScanWriter;) -> Vec<Event>;
            settle_journal_turn(agent: &str, generation: i64, command: Option<&str>, expected_task_ref: &str, completed_at: i64) -> bool;
            settle_local_secret_scan_retry(retry: &LocalSecretScanRetry, key: Option<&SecretScanKey>, outcome: SecretScanOutcome, diagnostic: Option<(&str, &str)>;) -> Vec<Event>;
            settle_task_check(task: &str, completed: Option<(&TaskCheckRun, TaskCheckOutcome)>, scan: Option<&SecretScanKey>;) -> Vec<Event>;
            settle_task_cleanup_effect(id: &str, applied: bool;) -> Vec<Event>;
            settle_task_detector_steer(steer: &TaskDetectorSteer, outcome: TaskDispatchState, turn_id: Option<&str>;) -> Vec<Event>;
            settle_task_infra_probe(probe: &TaskInfraProbe, failure: Option<&str>;) -> Vec<Event>;
            settle_task_integration(id: &str, outcome: IntegrationOutcome, observed_oid: Option<&str>, detail: Option<&str>;) -> Vec<Event>;
            settle_task_launch_refused(scope: &CommandScope, refusal: TaskLaunchRefusal<'_>, pre_native_exit: Option<(&ProcessIdentity, i64, bool)>, native_work: NativeWorkEvidence, stop_op_id: &str;) -> Change<bool>;
            settle_task_revision(request: &eliot_core::TaskRevisionChangedParams;) -> ();
            settle_task_start_adoption(start: &CommandScope, readback: &CommandScope, identity: &ProcessIdentity, session: &eliot_core::TaskNativeSession;) -> Change<bool>;
            settle_trigger(trigger_id: &str, firing: &TriggerFiringView, settlement: TriggerSettlement;) -> ();
            settle_unsent_task_revision_input(runtime: &CommandScope, scope: &CommandScope, operation: &str, exited: bool;) -> bool;
            settle_work_commit(request: &WorkCommitRequest, item: &OwnerInboxItemRef, proof: &WorkCommitProof;) -> Value;
            settle_workspace_creation(command: &str, target_generation: i64, outcome: WorkspaceCreationOutcome;) -> Change<WorkspacePreparation>;
            settle_workspace_removal(command: &str, target_generation: i64, outcome: WorkspaceRemovalOutcome;) -> Change<WorkspacePreparation>;
            settle_workspace_setup(command: &str, target_generation: i64, index: usize, outcome: WorkspaceSetupOutcome;) -> Change<WorkspacePreparation>;
            start_switch(id: &str;) -> Change<Option<SwitchWork>>;
            submit_task_plan(scope: &CommandScope, credential_digest: &str, request: &TaskPlanRequest, secrets: &eliot_core::SecretPolicy;) -> Change<TaskPlanResponse>;
            sync_runtime_custody_wait(scope: &eliot_core::ExecutionScope, wait: Option<&eliot_core::api::OwnerWait>;) -> ();
            sync_task_dispatch_wait(task: &str, wait: Option<&eliot_core::api::OwnerWait>;) -> ();
            sync_runtime_journal_wait(scope: &eliot_core::ExecutionScope, blocked: bool;) -> ();
            sync_update_stop_wait(stop: &str, wait: Option<&eliot_core::api::OwnerWait>;) -> ();
            wait_for_publication_preflight(task: &str, attempted: Option<(&TaskPublicationCandidate, i64)>, ticket: Option<i64>, reason: &str, error: &Error;) -> Option<Vec<Event>>;
        }
    }

    pub(crate) use statements::{ManagerStart, PreparedInput, StoreChecks};

    pub(crate) struct StoreLock {
        writer: AsyncMutex<Store>,
        mode_fence: tokio::sync::RwLock<()>,
        /// File publication excludes changes to project use and policy-dependent
        /// admission only. Always acquire before queueing for the SQL writer.
        pub(crate) settings: tokio::sync::RwLock<()>,
        readers: Arc<eliot_store::ProjectionReaders>,
        last_write_faulted: AtomicBool,
        released: Notify,
        active: Mutex<Option<(Instant, WriterSite)>>,
        holds: Mutex<BTreeMap<WriterSite, WriterHolds>>,
        log_holds: bool,
        pub(super) user_events: user_events::UserEventQueue,
        pub(super) var_writes: Mutex<variable_writes::VarWriteQueue>,
        pub(super) var_worker: AsyncMutex<Option<tokio::task::JoinHandle<()>>>,
        pub(crate) task_control_journal: TaskControlJournal,
    }

    #[derive(Default)]
    pub(crate) struct TaskControlJournal {
        pub(crate) admission: AsyncMutex<()>,
        /// Separate from the Store writer. Held through the file witnesses and
        /// the matching Store acknowledgement of their exact prefix.
        pub(crate) append: Arc<AsyncMutex<()>>,
        pub(crate) failed: AtomicBool,
        /// Wake pre-native Task readers after a Stop commits in Store, even while
        /// its separate file witness is pending. This never authorizes dispatch.
        pub(crate) stop_committed: watch::Sender<()>,
        pub(crate) progress: watch::Sender<()>,
    }

    // Both dimensions are fixed by the binary. Never key on request data.
    type WriterSite = (&'static str, &'static Location<'static>);

    #[derive(Default)]
    struct WriterHolds {
        duration: Histogram,
        total_us: u64,
    }

    // Caller-owned preparation state. No writer lease, exclusive queue slot or
    // reference to the writable connection can escape a statement. A read pins
    // a committed projection until the next mutation. Each write transaction
    // rechecks its exact inputs, so an unrelated write never invalidates it.
    type ManagerPolicy = Arc<eliot_core::Result<Vec<eliot_core::RemoteManagerGrant>>>;

    pub(crate) struct StoreAdmission<'a> {
        store: &'a StoreLock,
        site: &'static Location<'static>,
        snapshot: OnceCell<eliot_core::Result<eliot_store::Projection<'a>>>,
        remote: Option<GrantSnapshot<'a>>,
        managers: Option<ManagerPolicy>,
        // Ordinary admissions share this fence. Only shutdown changes mode.
        _mode: Option<tokio::sync::RwLockReadGuard<'a, ()>>,
        wait: WriterWait,
    }

    enum WriterWait {
        Immediate,
        Ordinary,
        Control,
    }

    impl StoreAdmission<'_> {
        fn snapshot(&self) -> eliot_core::Result<&Store> {
            self.snapshot
                .get_or_init(|| self.store.readers.snapshot())
                .as_deref()
                .map_err(Clone::clone)
        }

        fn checked_read<T>(
            &self,
            read: impl FnOnce(&Store) -> eliot_core::Result<T>,
        ) -> eliot_core::Result<T> {
            {
                let lease = self.statement()?;
                lease.current().ensure_committed_reads()?;
                if lease.current().is_write_faulted() {
                    return Err(eliot_core::Error::new(
                        eliot_core::ErrorCode::Unavailable,
                        "Store writer recovery is pending; retry with the original operation ID",
                    )
                    .with_where(eliot_core::STORE_WRITER_RECOVERING));
                }
            }
            let result = self.store.readers.with_reader(read);
            drop(self.statement()?);
            result
        }

        fn statement(&self) -> eliot_core::Result<WriterLease<'_>> {
            self.statement_for("Store consistency check")
        }

        fn statement_for(&self, operation: &'static str) -> eliot_core::Result<WriterLease<'_>> {
            let store = self.store;
            let raw = match store.writer.try_lock() {
                Ok(raw) => {
                    let _ = STORE_TIMING.try_with(|timing| {
                        let mut sample = timing.get();
                        sample.last_acquire = Duration::ZERO;
                        timing.set(sample);
                    });
                    raw
                }
                Err(_) => {
                    let _wait = STORE_TIMING.try_with(|_| StoreWait(Instant::now())).ok();
                    match self.wait {
                        WriterWait::Immediate => None,
                        _ => store.queue_writer(),
                    }
                    .ok_or_else(|| {
                        eliot_core::Error::new(
                            eliot_core::ErrorCode::Busy,
                            "Store writer is busy; retry with the original operation ID",
                        )
                    })?
                }
            };
            Ok(store.guard(raw, self.site, operation))
        }

        fn change<T>(
            &mut self,
            apply: impl FnOnce(&mut Store) -> eliot_core::Result<T>,
        ) -> eliot_core::Result<T> {
            // Release the pinned WAL reader before queueing for the mutation.
            self.snapshot.take();
            let mut lease = self.statement_for(std::any::type_name_of_val(&apply))?;
            // An Inbox choice must still be current after the writer wait.
            if matches!(self.wait, WriterWait::Control) {
                command_submissions::check_binding(lease.current())?;
            }
            // The policy is fixed before admission and cleared on release.
            lease
                .writer()
                .set_remote_manager_policy(self.managers.clone());
            let result = apply(lease.writer());
            drop(lease);
            result
        }

        fn authorized<T>(
            &mut self,
            caller: &AdmissionCaller,
            commit: impl FnOnce(&mut Store, &str) -> eliot_core::Result<T>,
        ) -> eliot_core::Result<T> {
            let (caller, rev) = match caller {
                AdmissionCaller::Local(name) => return self.change(|store| commit(store, name)),
                AdmissionCaller::ProjectManager(actor) => {
                    return self.change(|store| store.as_project_task_manager(actor, commit));
                }
                AdmissionCaller::Remote {
                    call,
                    grant_revision,
                } => (call, *grant_revision),
            };
            let grant = self
                .remote
                .as_ref()
                .ok_or_else(eliot_core::remote_scope_refusal)?;
            let (identity, current) = grant.grant.as_ref().map_err(Clone::clone)?;
            if identity != &caller.identity {
                return Err(eliot_core::remote_scope_refusal());
            }
            let current = Arc::clone(current);
            self.change(|store| store.as_remote_manager(caller, rev, current, commit))
        }
    }

    pub(crate) enum AdmissionCaller {
        Local(String),
        ProjectManager(String),
        Remote {
            call: Box<eliot_core::RemoteCallContext>,
            grant_revision: u64,
        },
    }

    struct WriterLease<'a> {
        _local: std::marker::PhantomData<std::rc::Rc<()>>,
        guard: Option<MutexGuard<'a, Store>>,
        store: &'a StoreLock,
        site: &'static Location<'static>,
        acquired: Instant,
        method: &'static str,
    }

    impl WriterLease<'_> {
        fn writer(&mut self) -> &mut Store {
            self.guard.as_deref_mut().expect("live Store guard")
        }

        fn current(&self) -> &Store {
            self.guard.as_deref().expect("live Store guard")
        }
    }

    impl Drop for WriterLease<'_> {
        fn drop(&mut self) {
            // A prepared legacy manager policy belongs to this admission only.
            self.guard
                .as_mut()
                .expect("live writer")
                .set_remote_manager_policy(None);
            self.store.last_write_faulted.store(
                self.guard.as_ref().expect("live writer").is_write_faulted(),
                Ordering::Release,
            );
            let hold = self.acquired.elapsed();
            // Keep aggregation and logging outside the writer.
            *self.store.active.lock_recover() = None;
            drop(self.guard.take());
            self.store.released.notify_waiters();
            {
                let mut sites = self.store.holds.lock_recover();
                let sample = sites.entry((self.method, self.site)).or_default();
                sample.duration.record(hold);
                sample.total_us = sample.total_us.saturating_add(micros(hold));
            }
            if hold >= Duration::from_millis(10) {
                crate::logging::record_slow_writer(self.method, self.site, micros(hold));
            }
        }
    }

    impl StoreLock {
        #[track_caller]
        pub(crate) fn apply<W: prepared::Write>(
            &self,
            write: W,
        ) -> impl Future<Output = eliot_core::Result<W::Output>> {
            let pending = self.apply_timed(write);
            async move { pending.await.0 }
        }

        #[track_caller]
        pub(crate) fn apply_timed<W: prepared::Write>(
            &self,
            write: W,
        ) -> impl Future<Output = (eliot_core::Result<W::Output>, Duration, Duration)> {
            let queued = Instant::now();
            let acquire = self.acquire(std::any::type_name::<W>());
            async move {
                let mut guard = acquire.await;
                let result = write.commit(guard.writer(), crate::common::now_ms());
                let lease = &guard;
                let wait = lease.acquired.saturating_duration_since(queued);
                (result, wait, lease.acquired.elapsed())
            }
        }

        #[cfg(windows)]
        #[track_caller]
        pub(crate) fn try_apply<W: prepared::Write>(
            &self,
            write: W,
        ) -> Result<eliot_core::Result<W::Output>, TryLockError> {
            let mut guard = self.guard(
                self.writer.try_lock()?,
                Location::caller(),
                std::any::type_name::<W>(),
            );
            Ok(write.commit(guard.writer(), crate::common::now_ms()))
        }

        pub(crate) fn new(store: Store, readers: eliot_store::ProjectionReaders) -> Self {
            Self {
                settings: tokio::sync::RwLock::new(()),
                readers: Arc::new(readers),
                last_write_faulted: AtomicBool::new(store.is_write_faulted()),
                writer: AsyncMutex::new(store),
                mode_fence: tokio::sync::RwLock::new(()),
                released: Notify::new(),
                active: Mutex::default(),
                holds: Mutex::default(),
                log_holds: std::env::var_os("SWARM_STORE_HOLD_TIMING").is_some_and(|v| v == "1"),
                user_events: user_events::UserEventQueue::default(),
                task_control_journal: TaskControlJournal::default(),
                var_writes: Mutex::default(),
                var_worker: AsyncMutex::default(),
            }
        }

        pub(crate) fn readers(&self) -> &Arc<eliot_store::ProjectionReaders> {
            &self.readers
        }

        /// A borrowed projection cannot outlive its SQLite snapshot. Hand the
        /// worker back to Tokio for its duration on the daemon's thread pool.
        pub(crate) fn read<T>(
            &self,
            read: impl FnOnce(&Store) -> eliot_core::Result<T>,
        ) -> eliot_core::Result<T> {
            let project = || self.readers.read(read);
            if tokio::runtime::Handle::try_current().is_ok_and(|handle| {
                handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
            }) {
                tokio::task::block_in_place(project)
            } else {
                project()
            }
        }

        pub(crate) fn stalled_writer(&self) -> Option<(Instant, WriterSite)> {
            (*self.active.lock_recover())
                .filter(|(start, _)| start.elapsed() >= Duration::from_secs(60))
        }

        pub(crate) fn last_write_faulted(&self) -> bool {
            self.last_write_faulted.load(Ordering::Acquire) || self.stalled_writer().is_some()
        }

        fn guard<'a>(
            &'a self,
            guard: MutexGuard<'a, Store>,
            site: &'static Location<'static>,
            operation: &'static str,
        ) -> WriterLease<'a> {
            let acquired = Instant::now();
            let method = STORE_TIMING
                .try_with(|timing| timing.get().method)
                .ok()
                .flatten();
            *self.active.lock_recover() = Some((acquired, (method.unwrap_or(operation), site)));
            WriterLease {
                _local: std::marker::PhantomData,
                guard: Some(guard),
                store: self,
                site,
                acquired,
                method: method.unwrap_or("background"),
            }
        }

        async fn prepare_remote(&self) -> Option<GrantSnapshot<'_>> {
            REMOTE_GRANT.try_with(|_| ()).ok()?;
            let publication = self.settings.read().await;
            let grant = REMOTE_GRANT
                .with(|load| load().map(|(identity, grant)| (identity, Arc::new(grant))));
            Some(GrantSnapshot {
                _publication: publication,
                grant,
            })
        }

        /// A project move also excludes admissions that do not consult the
        /// settings file (notably direct Task creation). Never queue for
        /// this fence while holding settings publication or the SQL writer.
        pub(crate) fn fence_project_move(
            &self,
        ) -> eliot_core::Result<tokio::sync::RwLockWriteGuard<'_, ()>> {
            self.mode_fence.try_write().map_err(|_| {
                eliot_core::Error::new(
                    eliot_core::ErrorCode::Busy,
                    "admission in progress; retry the project move",
                )
            })
        }

        #[track_caller]
        pub(crate) fn admission(&self) -> impl Future<Output = StoreAdmission<'_>> {
            self.admission_with_managers(None)
        }

        #[track_caller]
        pub(crate) fn admission_with_managers(
            &self,
            managers: Option<eliot_core::Result<Vec<eliot_core::RemoteManagerGrant>>>,
        ) -> impl Future<Output = StoreAdmission<'_>> {
            let site = Location::caller();
            async move {
                let remote = self.prepare_remote().await;
                let mut admission = self.prepare_admission(site, true).await;
                admission.remote = remote;
                admission.managers = managers.map(Arc::new);
                admission
            }
        }

        #[track_caller]
        pub(crate) fn control_admission(&self) -> impl Future<Output = StoreAdmission<'_>> {
            let record = self.control_record();
            async move {
                let remote = self.prepare_remote().await;
                let mut admission = record.await;
                admission.wait = WriterWait::Control;
                admission.remote = remote;
                admission
            }
        }

        // Binding an Inbox choice or acknowledging a committed control does
        // not act on the caller's behalf. Skip the ordinary availability
        // probe, but don't reauthorize the action for a journal ACK.
        #[track_caller]
        pub(crate) fn control_record(&self) -> impl Future<Output = StoreAdmission<'_>> {
            let site = Location::caller();
            async move {
                let mode = self.mode_fence.read().await;
                self.preparation(site, Some(mode), WriterWait::Ordinary)
            }
        }

        #[track_caller]
        pub(crate) fn group_admission(&self) -> impl Future<Output = StoreAdmission<'_>> {
            self.prepare_admission(Location::caller(), false)
        }

        async fn prepare_admission(
            &self,
            site: &'static Location<'static>,
            timed: bool,
        ) -> StoreAdmission<'_> {
            let mode = self.mode_fence.read().await;
            let _wait = timed.then(|| STORE_TIMING.try_with(|_| StoreWait(Instant::now())).ok());
            // Ordinary preparation yields to ready controls. One release is
            // enough: requiring a successful probe here could starve Runtime
            // receipts indefinitely behind back-to-back FIFO handoffs.
            let released = self.released.notified();
            if self.probe().is_err() {
                released.await;
            }
            self.preparation(site, Some(mode), WriterWait::Ordinary)
        }

        fn preparation<'a>(
            &'a self,
            site: &'static Location<'static>,
            mode: Option<tokio::sync::RwLockReadGuard<'a, ()>>,
            wait: WriterWait,
        ) -> StoreAdmission<'a> {
            StoreAdmission {
                store: self,
                site,
                snapshot: OnceCell::new(),
                remote: None,
                managers: None,
                _mode: mode,
                wait,
            }
        }

        #[track_caller]
        pub(crate) fn try_admission(&self) -> Result<StoreAdmission<'_>, TryLockError> {
            let mode = self.mode_fence.try_read()?;
            self.probe()?;
            let _ = STORE_TIMING.try_with(|timing| {
                let mut sample = timing.get();
                sample.last_acquire = Duration::ZERO;
                timing.set(sample);
            });
            Ok(self.preparation(Location::caller(), Some(mode), WriterWait::Immediate))
        }

        /// Only the FIFO fast-path selection is nonblocking. The probe drops
        /// the writer before preflight, so a competing write can still win.
        /// Acquire for the actual statement as in grouped command admission.
        #[track_caller]
        pub(super) fn try_command_admission(&self) -> Result<StoreAdmission<'_>, TryLockError> {
            let mut admission = self.try_admission()?;
            admission.wait = WriterWait::Ordinary;
            Ok(admission)
        }

        #[track_caller]
        pub(crate) fn mode_change(
            &self,
        ) -> impl Future<Output = (StoreAdmission<'_>, tokio::sync::RwLockWriteGuard<'_, ()>)>
        {
            let site = Location::caller();
            async move {
                let mode = self.mode_fence.write().await;
                drop(self.available().await);
                self.released.notify_waiters();
                (self.preparation(site, None, WriterWait::Ordinary), mode)
            }
        }

        // Queue only synchronous work. A suspended future in a stream may
        // need its driver to finish another statement before polling again;
        // handing it the mutex on wake would deadlock that driver.
        fn queue_writer(&self) -> Option<MutexGuard<'_, Store>> {
            match tokio::runtime::Handle::try_current() {
                Ok(handle)
                    if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread =>
                {
                    Some(tokio::task::block_in_place(|| self.writer.blocking_lock()))
                }
                Err(_) => Some(self.writer.blocking_lock()),
                _ => None,
            }
        }

        // Wait asynchronously for the in-flight write, not for a gap in
        // traffic. If another write won the handoff, join the same FIFO
        // synchronously when polled, just like a prepared statement.
        async fn available(&self) -> MutexGuard<'_, Store> {
            loop {
                let released = self.released.notified();
                if let Ok(guard) = self.writer.try_lock() {
                    return guard;
                }
                released.await;
                if let Some(guard) = self.queue_writer() {
                    return guard;
                }
            }
        }

        fn probe(&self) -> Result<(), TryLockError> {
            drop(self.writer.try_lock()?);
            self.released.notify_waiters();
            Ok(())
        }

        #[track_caller]
        fn acquire(&self, operation: &'static str) -> impl Future<Output = WriterLease<'_>> {
            let site = Location::caller();
            async move {
                let _wait = STORE_TIMING.try_with(|_| StoreWait(Instant::now())).ok();
                self.guard(self.available().await, site, operation)
            }
        }

        pub(super) fn writer_holds(&self) -> Vec<RpcStoreWriterHold> {
            let mut report: Vec<_> = self
                .holds
                .lock_recover()
                .iter()
                .map(|(&(method, site), sample)| RpcStoreWriterHold {
                    method: method.to_owned(),
                    site: site.to_string(),
                    hold_us: sample.duration.percentiles(),
                    max_us: sample.duration.max_us,
                    total_us: sample.total_us,
                })
                .collect();
            report.sort_by_key(|row| std::cmp::Reverse(row.max_us));
            report
        }

        pub(crate) fn log_writer_holds(
            &self,
            policy: &eliot_core::SecretPolicy,
            report: &RpcLatencyReport,
        ) {
            if self.log_holds {
                crate::logging::record_writer_holds(policy, &report.store_writer_holds);
            }
        }
    }
}
pub(crate) use writer::{
    AdmissionCaller, CloudStop, CreatedArtifact, ManagerStart, PlanScratch, PreparedInput,
    ProbeWrite, RemovedInstance, RetentionWait, StallSubject, StallWrite, StoreAdmission,
    StoreChecks, StoreLock,
};
pub(crate) mod command_submissions;

struct StoreWait(Instant);

impl Drop for StoreWait {
    fn drop(&mut self) {
        let _ = STORE_TIMING.try_with(|timing| {
            let mut sample = timing.get();
            let waited = self.0.elapsed();
            sample.wait += waited;
            sample.last_acquire = waited;
            timing.set(sample);
        });
    }
}

#[derive(Clone, Copy)]
struct Sample {
    finished: Instant,
    duration_us: u64,
    store_wait_us: u64,
}

#[derive(Default)]
pub(crate) struct RpcLatencies {
    // The only keys are static names from the daemon's method manifest.
    methods: Mutex<BTreeMap<&'static str, VecDeque<Sample>>>,
    admissions: Mutex<BTreeMap<&'static str, AdmissionHistograms>>,
}

impl RpcLatencies {
    pub(crate) fn record_admission(
        &self,
        method: &'static str,
        sample: StoreAdmissionTiming,
        response_encode: Duration,
    ) {
        let mut admissions = self.admissions.lock_recover();
        let method = admissions.entry(method).or_default();
        method.writer_wait.record(sample.writer_wait);
        method
            .admission_writer_wait
            .record(sample.admission_writer_wait);
        method.ingress_to_commit.record(sample.ingress_to_commit);
        method.sqlite_commit.record(sample.sqlite_commit);
        method.response_encode.record(response_encode);
        if let Some(ack) = sample.owner_ack {
            method
                .owner_ack
                .get_or_insert_with(Histogram::default)
                .record(ack);
        }
    }

    pub(crate) fn record(&self, method: &'static str, duration: Duration, store_wait: Duration) {
        let mut methods = self.methods.lock_recover();
        let sample = Sample {
            finished: Instant::now(),
            duration_us: micros(duration),
            store_wait_us: micros(store_wait),
        };
        let window = methods.entry(method).or_default();
        while window.front().is_some_and(|old| {
            sample.finished.saturating_duration_since(old.finished) > WINDOW
                || window.len() == RPC_LATENCY_SAMPLES_PER_METHOD
        }) {
            window.pop_front();
        }
        window.push_back(sample);
    }

    pub(crate) fn report(&self, store: &StoreLock) -> RpcLatencyReport {
        let now = Instant::now();
        // Release the shared lock before percentile calculation and ordering.
        let samples: Vec<_> = self
            .methods
            .lock_recover()
            .iter()
            .map(|(&method, window)| {
                (
                    method,
                    window
                        .iter()
                        .copied()
                        .filter(|sample| now.saturating_duration_since(sample.finished) <= WINDOW)
                        .collect::<Vec<_>>(),
                )
            })
            .filter(|(_, samples)| !samples.is_empty())
            .collect();
        let mut methods = Vec::with_capacity(samples.len());
        let mut slowest = Vec::new();
        for (method, samples) in samples {
            let mut duration: Vec<_> = samples.iter().map(|sample| sample.duration_us).collect();
            let mut wait: Vec<_> = samples.iter().map(|sample| sample.store_wait_us).collect();
            duration.sort_unstable();
            wait.sort_unstable();
            methods.push(RpcMethodLatency {
                method: method.to_owned(),
                count: samples.len(),
                duration_us: percentiles(&duration),
                store_wait_us: percentiles(&wait),
            });
            slowest.extend(
                duration
                    .into_iter()
                    .rev()
                    .take(RPC_LATENCY_SLOW_CALLS)
                    .map(|duration_us| (method, duration_us)),
            );
        }
        slowest.sort_unstable_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(right.0)));
        RpcLatencyReport {
            window_seconds: RPC_LATENCY_WINDOW_SECONDS,
            samples_per_method: RPC_LATENCY_SAMPLES_PER_METHOD,
            store_writer_holds: store.writer_holds(),
            methods,
            slowest: slowest
                .into_iter()
                .take(RPC_LATENCY_SLOW_CALLS)
                .map(|(method, duration_us)| SlowRpcCall {
                    method: method.to_owned(),
                    duration_us,
                })
                .collect(),
            store_admission: self
                .admissions
                .lock_recover()
                .iter()
                .map(|(&method, samples)| RpcStoreAdmissionLatency {
                    method: method.to_owned(),
                    writer_wait_us: samples.writer_wait.percentiles(),
                    admission_writer_wait_us: samples.admission_writer_wait.percentiles(),
                    ingress_to_commit_us: samples.ingress_to_commit.percentiles(),
                    sqlite_commit_us: samples.sqlite_commit.percentiles(),
                    response_encode_us: samples.response_encode.percentiles(),
                    ingress_to_owner_ack_us: samples.owner_ack.as_ref().map(Histogram::percentiles),
                })
                .collect(),
        }
    }
}

fn percentiles(sorted: &[u64]) -> RpcLatencyPercentiles {
    let rank = |percent: usize| (percent * sorted.len()).div_ceil(100) - 1;
    RpcLatencyPercentiles {
        p50: sorted[rank(50)],
        p95: sorted[rank(95)],
        p99: Some(sorted[rank(99)]),
        max: sorted[sorted.len() - 1],
    }
}

#[derive(Default)]
struct AdmissionHistograms {
    writer_wait: Histogram,
    admission_writer_wait: Histogram,
    ingress_to_commit: Histogram,
    sqlite_commit: Histogram,
    response_encode: Histogram,
    owner_ack: Option<Histogram>,
}

// Fixed 100µs buckets through 100ms and 5ms buckets through 10s. A percentile
// in the overflow bucket reports the observed maximum as its upper bound.
const FINE_BUCKETS: usize = 1000;
const COARSE_BUCKETS: usize = 1980;
const OVERFLOW: usize = FINE_BUCKETS + COARSE_BUCKETS + 1;

#[derive(Default)]
struct Histogram {
    count: u64,
    max_us: u64,
    // Grow only through the highest observed bucket, capped at OVERFLOW.
    // Most lock sites use only the first few buckets.
    buckets: Vec<u64>,
}

impl Histogram {
    fn record(&mut self, duration: Duration) {
        let us = micros(duration);
        let bucket = if us <= 100_000 {
            us.div_ceil(100) as usize
        } else if us <= 10_000_000 {
            FINE_BUCKETS + (us - 100_000).div_ceil(5_000) as usize
        } else {
            OVERFLOW
        };
        self.count += 1;
        self.max_us = self.max_us.max(us);
        if bucket >= self.buckets.len() {
            self.buckets.resize(bucket + 1, 0);
        }
        self.buckets[bucket] += 1;
    }

    fn percentiles(&self) -> RpcAdmissionPercentiles {
        let mut values = [0; 3];
        let mut ranks = [50, 95, 99]
            .map(|p| (self.count * p).div_ceil(100))
            .into_iter();
        let mut rank = ranks.next();
        let mut found = 0;
        let mut seen = 0;
        for (bucket, count) in self.buckets.iter().enumerate() {
            seen += count;
            while rank.is_some_and(|target| seen >= target) {
                values[found] = if bucket <= FINE_BUCKETS {
                    bucket as u64 * 100
                } else if bucket < OVERFLOW {
                    100_000 + (bucket - FINE_BUCKETS) as u64 * 5_000
                } else {
                    self.max_us
                }
                .min(self.max_us);
                found += 1;
                rank = ranks.next();
            }
            if rank.is_none() {
                break;
            }
        }
        let [p50, p95, p99] = values;
        RpcAdmissionPercentiles {
            count: self.count,
            p50,
            p95,
            p99,
        }
    }
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().try_into().unwrap_or(u64::MAX)
}
