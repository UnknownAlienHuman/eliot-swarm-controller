//! Authenticated source-request intake.
//!
//! Owns serve_plugin_requests: credential-checked events.put,
//! source.* and process.put serving with Store transactions,
//! redaction and event publication. Shared ordering and generation
//! ownership stay with super; actor lifecycle lives in actor.

use super::{
    AgentKey, Bus, EventSource, HostState, PluginConnection, RPC_GRACE, StoreHandle, deadline,
    fence_runtime_generation, late_batch_error, record_source_gap, record_store_batch_rejection,
    redact_native_error, redact_source_gap, safe_cause_code, signal_progress, source_state_binding,
};
use super::{native_children, observation, source_handoff};
use eliot_core::ErrorCode;

use crate::command_guard::{CommandGuardPolicy, CommandGuardRequest, REQUEST_FIELD};
use crate::common::{now_ms, secure_eq};
use crate::git_monitor::GitProbe;
use crate::monitor::Monitoring;

use eliot_core::limits::{
    MAX_TOOL_BATCHES_PER_GROUP, MAX_TOOL_EVENTS_PER_BATCH, MAX_TOOL_GROUP_BYTES,
};
use eliot_core::{
    CommandScope, Error, PermissionRefusal, Result, SecretPolicy, SourceBatch, SourceGap,
    TaskSourceBatch,
};
use eliot_plugin::RpcRequest;
use eliot_plugin::peer::journal;
use eliot_plugin::protocol::{
    HookEvent, HookResponse, SessionUsageSampleAck, SessionUsageSampleRequest,
};
use eliot_plugin::sync::LockExt;
use eliot_plugin::turn_preview::{PUT as PUT_PREVIEW, TurnPreviewChunk};
use eliot_store::{
    BatchCommit, PreparedSourceBatch, ReadyToolBatch, TaskTurnCapture, family_for_kind,
};
use serde_json::{Value, json};

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use tokio::time::{Instant, timeout_at};
use ulid::Ulid;

struct BatchIntake<'a> {
    host: &'a std::sync::Weak<HostState>,
    monitoring: &'a Monitoring,
    policy: &'a CommandGuardPolicy,
    credentials: &'a [String],
    journal: Option<&'a journal::Journal>,
}

struct RejectedBatchGap {
    gap: SourceGap,
    retained_frame: bool,
}

#[derive(Default)]
pub(super) struct ReadyToolBatches {
    queue: Mutex<Vec<QueuedToolBatch>>,
    streams: Mutex<HashMap<AgentKey, Weak<AsyncMutex<()>>>>,
}

struct QueuedToolBatch {
    ticket: Arc<()>,
    batch: ReadyToolBatch,
    queued: Instant,
    deadline: Instant,
    reply: oneshot::Sender<ToolBatchOutcome>,
}

enum ToolBatchOutcome {
    Direct(PreparedSourceBatch),
    Committed {
        result: Result<BatchCommit>,
        wait: Duration,
        write_timing: Option<SourceWriteTiming>,
        batches: usize,
        group_bytes: usize,
    },
    RestartCutoff(String),
    Unsettled(Error),
}

#[derive(Clone, Copy)]
struct SourceWriteTiming {
    elapsed: Duration,
    held: Duration,
}

impl ReadyToolBatches {
    /// Keep one FIFO admission lock shared by any overlapping connections for
    /// this controlled stream. A connection holds it through commit or gap.
    fn stream_order(&self, key: &AgentKey) -> Arc<AsyncMutex<()>> {
        let mut streams = self.streams.lock_recover();
        if let Some(order) = streams.get(key).and_then(Weak::upgrade) {
            return order;
        }
        streams.retain(|_, order| order.strong_count() > 0);
        let order = Arc::new(AsyncMutex::new(()));
        streams.insert(key.clone(), Arc::downgrade(&order));
        order
    }

    /// A caller that acquires the existing Store lock serves the bounded
    /// ready queue. Other callers join through their own result channels.
    /// A full queue uses the original single-batch path.
    async fn try_submit(
        &self,
        host: &HostState,
        store: &StoreHandle,
        bus: &Bus,
        batch: ReadyToolBatch,
        until: Instant,
    ) -> ToolBatchOutcome {
        let (reply, mut received) = oneshot::channel();
        let ticket = Arc::new(());
        {
            let mut queue = self.queue.lock_recover();
            queue.retain(|job| !job.reply.is_closed());
            let queued_bytes: usize = queue.iter().map(|job| job.batch.encoded_bytes()).sum();
            if queue.len() >= MAX_TOOL_BATCHES_PER_GROUP
                || batch.encoded_bytes() > MAX_TOOL_GROUP_BYTES - queued_bytes
            {
                return ToolBatchOutcome::Direct(batch.into_batch());
            }
            queue.push(QueuedToolBatch {
                ticket: Arc::clone(&ticket),
                batch,
                queued: Instant::now(),
                deadline: until,
                reply,
            });
        }
        match timeout_at(until, async {
            tokio::select! {
                biased;
                result = &mut received => result,
                mut writer = store.lock() => {
                    let queued = std::mem::take(&mut *self.queue.lock_recover());
                    let acquired = Instant::now();
                    let mut batches = Vec::with_capacity(queued.len());
                    let mut replies = Vec::with_capacity(queued.len());
                    let cutoff = host.planned_restart_cutoff.lock_recover().clone();
                    for job in queued {
                        if let Some(cutoff) = &cutoff {
                            let _ = job.reply.send(ToolBatchOutcome::RestartCutoff(cutoff.clone()));
                        } else if job.deadline <= acquired {
                            let _ = job.reply.send(ToolBatchOutcome::Unsettled(Error::new(
                                ErrorCode::Busy,
                                "Store lock deadline elapsed for events.put",
                            )));
                        } else if !job.reply.is_closed() {
                            batches.push(job.batch);
                            replies.push((job.queued, job.reply));
                        }
                    }
                    if batches.is_empty() {
                        drop(writer);
                        return received.await;
                    }
                    let count = batches.len();
                    let group_bytes = batches.iter().map(ReadyToolBatch::encoded_bytes).sum();
                    let now = now_ms();
                    let started = Instant::now();
                    let results = if count == 1 {
                        vec![writer.put_batch(batches.pop().expect("one ready batch").into_batch(), now)]
                    } else {
                        writer.put_tool_batch_group(batches, now)
                    };
                    let elapsed = started.elapsed();
                    for commit in results.iter().filter_map(|result| result.as_ref().ok()) {
                        bus.publish(&commit.events);
                    }
                    let timing = SourceWriteTiming { elapsed, held: acquired.elapsed() };
                    drop(writer);
                    for ((queued_at, reply), result) in replies.into_iter().zip(results) {
                        let _ = reply.send(ToolBatchOutcome::Committed {
                            result,
                            wait: acquired - queued_at,
                            write_timing: (count == 1).then_some(timing),
                            batches: count,
                            group_bytes,
                        });
                    }
                    if count > 1 && crate::logging::is_debug() {
                        crate::logging::record_debug(
                            &SecretPolicy::default(),
                            "store.source_batch_group",
                            &[],
                            &[
                                ("store_elapsed_us", timing.elapsed.as_micros() as u64),
                                ("lock_hold_us", timing.held.as_micros() as u64),
                                ("commit_batches", count as u64),
                                ("commit_batch_bytes", group_bytes as u64),
                            ],
                        );
                    }
                    received.await
                }
            }
        })
        .await
        {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => ToolBatchOutcome::Unsettled(Error::new(
                ErrorCode::Unknown,
                "tool group acknowledgement was not delivered",
            )),
            Err(_) => {
                let mut queue = self.queue.lock_recover();
                if let Some(index) = queue.iter().position(|job| Arc::ptr_eq(&job.ticket, &ticket)) {
                    queue.remove(index);
                    ToolBatchOutcome::Unsettled(Error::new(
                        ErrorCode::Busy,
                        "Store lock deadline elapsed for events.put",
                    ))
                } else {
                    ToolBatchOutcome::Unsettled(Error::new(
                        ErrorCode::Unknown,
                        "tool group acknowledgement deadline elapsed after dequeue",
                    ))
                }
            }
        }
    }
}

/// The authenticated source owned by a TaskAttempt. Unlike the legacy Agent
/// source, a Task runtime has no Agent-generation fallback.
pub(super) struct TaskEventSource {
    pub(super) store: StoreHandle,
    pub(super) bus: Bus,
    pub(super) source_credentials: Arc<[String]>,
    pub(super) state: Weak<HostState>,
    pub(super) runtime: CommandScope,
    pub(super) expected_credential: String,
    pub(super) journal: journal::Journal,
    pub(super) drained: tokio::sync::watch::Sender<bool>,
}

pub(super) enum IntakeSource {
    Agent(Box<EventSource>),
    Task(TaskEventSource),
}

impl From<EventSource> for IntakeSource {
    fn from(source: EventSource) -> Self {
        Self::Agent(Box::new(source))
    }
}

impl From<TaskEventSource> for IntakeSource {
    fn from(source: TaskEventSource) -> Self {
        Self::Task(source)
    }
}

pub(super) async fn serve_plugin_requests<S>(mut connection: PluginConnection, source: S)
where
    S: Into<IntakeSource>,
{
    let source = source.into();
    let stream_order = match &source {
        IntakeSource::Agent(source) => source
            .state
            .upgrade()
            .map(|host| host.tool_batches.stream_order(&source.key)),
        IntakeSource::Task(_) => None,
    };
    let client = connection.client();
    let mut unsettled_source = false;
    while let Some(request) = connection.next_request().await {
        let request_id = request.id.clone();
        let reply_deadline = deadline();
        let (result, unsettled) = match &source {
            IntakeSource::Agent(source) => {
                dispatch_agent_request(source, request, reply_deadline, stream_order.as_deref())
                    .await
            }
            IntakeSource::Task(source) => {
                dispatch_task_request(source, request, reply_deadline).await
            }
        };
        let credentials = match &source {
            IntakeSource::Agent(source) => source.source_credentials.as_ref(),
            IntakeSource::Task(source) => source.source_credentials.as_ref(),
        };
        let result = result.map_err(|error| redact_native_error(error, credentials));
        let replied = client.respond(request_id, result, reply_deadline).await;
        if unsettled || (replied.is_err() && !client.reader_closed()) {
            unsettled_source = true;
            let _ = client.close_input(Instant::now() + RPC_GRACE).await;
            break;
        }
    }
    if let IntakeSource::Task(source) = &source {
        if let Some(state) = source.state.upgrade() {
            state.monitoring.detach_task_progress(&source.runtime);
        }
        source
            .drained
            .send_replace(!unsettled_source && client.reader_drained());
    }
    if let IntakeSource::Agent(source) = &source
        && let Some(state) = source.state.upgrade()
    {
        if source.observation.is_none() {
            fence_runtime_generation(&state, &source.key);
        }
        signal_progress(&state);
    }
}

async fn dispatch_agent_request(
    source: &EventSource,
    request: RpcRequest,
    reply_deadline: Instant,
    stream_order: Option<&AsyncMutex<()>>,
) -> (Result<Value>, bool) {
    let EventSource {
        store,
        bus,
        monitoring,
        source_credentials,
        state,
        key,
        agent_id,
        generation,
        expected_credential,
        observation,
        command_guard_policy,
        journal,
    } = source;
    let generation = *generation;
    let agent_id = agent_id.as_str();
    let binding = source_handoff::SourceBinding {
        agent_id,
        generation,
        observation: observation.as_ref(),
    };
    let request_id = request.id.clone();
    let method = request.method.clone();
    // A Store lock timeout must leave time to transmit the proven rejection.
    let request_deadline = match method.as_str() {
        "events.put" => reply_deadline - RPC_GRACE,
        "usage.sample" => Instant::now() + std::time::Duration::from_millis(150),
        _ => reply_deadline,
    };
    let mut rejected_batch = None;
    let mut stream_guard = None;
    let result = if !matches!(
        method.as_str(),
        "events.put"
            | "usage.sample"
            | PUT_PREVIEW
            | "runtime.progress"
            | "source.gap"
            | "source.handoff"
            | "source.health"
            | "source.state"
            | "process.put"
            | "child"
            | "hook.event"
    ) {
        Err(Error::new(
            ErrorCode::Unsupported,
            "plugin host request method is unsupported",
        ))
    } else {
        let params = request.params;
        let child_wire = if method == "child" {
            Some(params.clone())
        } else {
            None
        };
        let params = match authenticate_plugin_params(params, expected_credential) {
            Ok(params) => params,
            Err(error) => return (Err(error), false),
        };
        if let Some(error) = observation::callback_error(
            store,
            observation.as_ref(),
            &method,
            &params,
            request_deadline,
        )
        .await
        {
            Err(error)
        } else {
            match method.as_str() {
                "runtime.progress" if observation.is_none() => {
                    runtime_progress_turn(&params).map(|turn| {
                        monitoring.note_agent_turn_progress(agent_id, generation, turn);
                        Value::Bool(true)
                    })
                }
                PUT_PREVIEW => {
                    let current = state
                        .upgrade()
                        .is_some_and(|state| state.running.lock_recover().contains_key(key));
                    match serde_json::from_value::<TurnPreviewChunk>(params) {
                        Ok(chunk)
                            if observation.is_none()
                                && current
                                && chunk.agent_id == agent_id
                                && chunk.generation == generation
                                && chunk.valid() =>
                        {
                            monitoring.note_agent_turn_progress(
                                agent_id,
                                generation,
                                &chunk.turn_id,
                            );
                            bus.previews.put(chunk, Arc::clone(source_credentials));
                            Ok(Value::Bool(true))
                        }
                        _ => Err(Error::new(
                            ErrorCode::Invalid,
                            "preview chunk or source binding is invalid",
                        )),
                    }
                }
                "process.put" => {
                    let current = state
                        .upgrade()
                        .is_some_and(|state| state.running.lock_recover().contains_key(key));
                    if !current
                        || params.get("agent_id").and_then(Value::as_str) != Some(agent_id)
                        || params.get("generation").and_then(Value::as_i64) != Some(generation)
                    {
                        Err(Error::new(
                            ErrorCode::StaleGeneration,
                            "process.put does not match the current plugin generation",
                        ))
                    } else {
                        match (
                            params
                                .get("pid")
                                .and_then(Value::as_u64)
                                .and_then(|pid| u32::try_from(pid).ok())
                                .filter(|pid| *pid > 0),
                            params.get("role").and_then(Value::as_str),
                        ) {
                            (Some(pid), Some("harness")) => {
                                match timeout_at(
                                    request_deadline,
                                    monitoring.process_put(agent_id, generation, pid, "harness"),
                                )
                                .await
                                {
                                    Ok(result) => result,
                                    Err(_) => Err(Error::new(
                                        ErrorCode::Unknown,
                                        "process.put acknowledgement deadline elapsed",
                                    )),
                                }
                            }
                            _ => Err(Error::new(
                                ErrorCode::Invalid,
                                "process.put requires a nonzero PID and the harness role",
                            )),
                        }
                    }
                }
                "usage.sample" => {
                    let current = state
                        .upgrade()
                        .is_some_and(|state| state.running.lock_recover().contains_key(key));
                    if observation.is_some()
                        || !current
                        || params.get("agent_id").and_then(Value::as_str) != Some(agent_id)
                        || params.get("generation").and_then(Value::as_i64) != Some(generation)
                    {
                        Err(Error::new(
                            ErrorCode::StaleGeneration,
                            "usage.sample does not match the current plugin generation",
                        ))
                    } else {
                        put_usage_sample(
                            store,
                            monitoring,
                            params,
                            agent_id,
                            generation,
                            source_credentials,
                            request_deadline,
                        )
                        .await
                    }
                }
                "events.put" => {
                    if let Some(order) = stream_order
                        && params["source"].as_str() == Some("stream")
                        && params["agent_id"].as_str() == Some(agent_id)
                        && params["generation"].as_i64() == Some(generation)
                    {
                        match timeout_at(request_deadline, order.lock()).await {
                            Ok(guard) => stream_guard = Some(guard),
                            Err(_) => {
                                // Coverage is unresolved while the earlier batch owns the
                                // stream. Retirement settles the missing suffix in order.
                                return (
                                    Err(late_batch_error(
                                        state,
                                        agent_id,
                                        generation,
                                        "stream_order",
                                    )),
                                    true,
                                );
                            }
                        }
                    }
                    let result = put_events(
                        store,
                        bus,
                        params,
                        binding,
                        BatchIntake {
                            host: state,
                            monitoring,
                            credentials: source_credentials,
                            policy: command_guard_policy,
                            journal: journal.as_ref(),
                        },
                        request_deadline,
                        &mut rejected_batch,
                    )
                    .await;
                    match result {
                        Err(error) if error.code == ErrorCode::Unknown => Err(late_batch_error(
                            state,
                            agent_id,
                            generation,
                            "store_commit",
                        )),
                        result => result,
                    }
                }
                "source.gap" => {
                    let is_producer = params.get("agent_id").and_then(Value::as_str)
                        == Some(agent_id)
                        && params.get("generation").and_then(Value::as_i64) == Some(generation);
                    if is_producer {
                        record_source_gap(
                            store,
                            bus,
                            params,
                            binding,
                            source_credentials,
                            request_deadline,
                        )
                        .await
                    } else if observation.is_some() {
                        Err(Error::new(
                            ErrorCode::NotAllowed,
                            "source.gap binding does not match this Agent generation",
                        ))
                    } else {
                        native_children::record_child_gap(
                            store,
                            bus,
                            params,
                            agent_id,
                            generation,
                            source_credentials,
                            request_deadline,
                        )
                        .await
                    }
                }
                "source.handoff" => {
                    source_handoff::record_source_handoff(
                        store,
                        bus,
                        params,
                        binding,
                        source_credentials,
                        request_deadline,
                    )
                    .await
                }
                "source.health" => {
                    source_handoff::record_source_health(
                        store,
                        bus,
                        params,
                        binding,
                        source_credentials,
                        request_deadline,
                    )
                    .await
                }
                "source.state" => {
                    let is_producer = params.get("agent_id").and_then(Value::as_str)
                        == Some(agent_id)
                        && params.get("generation").and_then(Value::as_i64) == Some(generation);
                    if is_producer {
                        match source_state_binding(&params, agent_id, generation) {
                            Ok(source_name) => {
                                match timeout_at(request_deadline, store.lock()).await {
                                    Ok(store) => {
                                        match store.read_source_state(
                                            agent_id,
                                            generation,
                                            &source_name,
                                        ) {
                                            Ok(mut source_state) => {
                                                crate::redaction::redact_value(
                                                    &mut source_state,
                                                    source_credentials,
                                                );
                                                Ok(source_state)
                                            }
                                            Err(error) => {
                                                Err(redact_native_error(error, source_credentials))
                                            }
                                        }
                                    }
                                    Err(_) => Err(Error::new(
                                        ErrorCode::Busy,
                                        "Store lock deadline elapsed for source.state",
                                    )),
                                }
                            }
                            Err(error) => Err(error),
                        }
                    } else if observation.is_some() {
                        Err(Error::new(
                            ErrorCode::NotAllowed,
                            "source.state is outside this plugin's Agent binding",
                        ))
                    } else {
                        native_children::read_child_state(
                            store,
                            &params,
                            agent_id,
                            generation,
                            source_credentials,
                            request_deadline,
                        )
                        .await
                    }
                }
                "child" => {
                    let wire = child_wire.unwrap_or(Value::Null);
                    drop(params);
                    if observation.is_some() {
                        Err(Error::new(
                            ErrorCode::NotAllowed,
                            "observer callbacks cannot register native children",
                        ))
                    } else {
                        native_children::register_child(
                            store,
                            bus,
                            wire,
                            agent_id,
                            generation,
                            source_credentials,
                            request_deadline,
                        )
                        .await
                    }
                }
                "hook.event" => {
                    if observation.is_some() {
                        Err(Error::new(
                            ErrorCode::NotAllowed,
                            "observer callbacks cannot claim turn context",
                        ))
                    } else {
                        match serde_json::from_value::<HookEvent>(params) {
                            Err(_) => Err(Error::new(
                                ErrorCode::Invalid,
                                "hook.event params are malformed",
                            )),
                            Ok(event)
                                if !matches!(
                                    event.hook.as_str(),
                                    "before_tool" | "after_tool" | "before_model"
                                ) || event.turn_id.trim().is_empty()
                                    || event.consumer_id.trim().is_empty() =>
                            {
                                Err(Error::new(
                                    ErrorCode::Invalid,
                                    "hook.event requires before_tool or before_model with an exact turn and consumer",
                                ))
                            }
                            Ok(event) => match timeout_at(request_deadline, store.lock()).await {
                                Ok(mut store) => match store.claim_turn_safe_point_context(
                                    agent_id,
                                    generation,
                                    &event.turn_id,
                                    &event.consumer_id,
                                    (&event.hook, &request_id),
                                    now_ms(),
                                ) {
                                    Ok(change) => {
                                        bus.publish(&change.events);
                                        serde_json::to_value(HookResponse {
                                            context: change.value,
                                        })
                                        .map_err(|_| {
                                            Error::new(
                                                ErrorCode::Internal,
                                                "hook context response could not be encoded",
                                            )
                                        })
                                    }
                                    Err(error) => Err(error),
                                },
                                Err(_) => Err(Error::new(
                                    ErrorCode::Busy,
                                    "hook context claim Store deadline elapsed",
                                )),
                            },
                        }
                    }
                }
                _ => Err(Error::new(
                    ErrorCode::Unsupported,
                    "plugin request method is not implemented",
                )),
            }
        }
    };
    let result = if let Some(RejectedBatchGap {
        gap,
        retained_frame,
    }) = rejected_batch
    {
        let child_rejection =
            gap.agent_id != binding.agent_id || gap.generation != binding.generation;
        let gap_deadline = if child_rejection {
            request_deadline
        } else {
            // The producer's rejected batch may need the full reply grace to
            // record its gap before the connection is retired.
            reply_deadline
        };
        if persist_rejected_batch_gap(store, bus, binding, gap, gap_deadline).await {
            result
        } else if child_rejection && retained_frame {
            // The rejected child batch is still retained by the producer. A
            // failed gap write cannot settle that frame, even when the batch
            // itself got a definite no-write refusal such as SQLite Busy.
            // Keep the parent connection available for exact-frame retry only
            // when the Runtime proved ownership of that journal frame.
            Err(Error::new(
                ErrorCode::Unknown,
                "native child batch gap outcome is unknown",
            )
            .with_where(eliot_plugin::peer::CHILD_GAP_PENDING_LOCATION))
        } else {
            Err(late_batch_error(
                state,
                agent_id,
                generation,
                "rejected_gap",
            ))
        }
    } else {
        result
    };
    drop(stream_guard);
    let unsettled = matches!(
        method.as_str(),
        "events.put" | "source.gap" | "source.handoff" | "source.health"
    ) && result.as_ref().is_err_and(|error| {
        (error.code == ErrorCode::Unknown
            && error.failure_where.as_deref()
                != Some(eliot_plugin::peer::CHILD_GAP_PENDING_LOCATION))
            || error.failure_where.as_deref() == Some(journal::CAPACITY_LOCATION)
    });
    (result, unsettled)
}

async fn dispatch_task_request(
    source: &TaskEventSource,
    request: RpcRequest,
    reply_deadline: Instant,
) -> (Result<Value>, bool) {
    let method = request.method.clone();
    let request_deadline = if method == "events.put" {
        reply_deadline - RPC_GRACE
    } else {
        reply_deadline
    };
    let params = authenticate_plugin_params(request.params, &source.expected_credential);
    let result = match params {
        Err(error) => Err(error),
        Ok(_) if method == journal::CAPACITY_REPORT => {
            report_task_journal_full(source, request_deadline).await
        }
        Ok(params) if method == "runtime.progress" => note_task_runtime_progress(source, &params),
        Ok(_) if method != "events.put" => Err(Error::new(
            ErrorCode::Unsupported,
            "Task plugin host callback is unsupported",
        )),
        Ok(params) => {
            let mut exact_secrets = source.source_credentials.to_vec();
            if let Some(state) = source.state.upgrade() {
                exact_secrets.extend(state.secrets.lock_recover().iter().cloned());
            }
            put_task_events(source, params, &exact_secrets, request_deadline).await
        }
    };
    let unsettled = result
        .as_ref()
        .is_err_and(|error| error.code == ErrorCode::Unknown);
    (result, unsettled)
}

fn runtime_progress_turn(params: &Value) -> Result<&str> {
    params["turn_id"]
        .as_str()
        .filter(|turn| eliot_core::api::valid_preview_id(turn))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "Runtime progress requires an exact native turn",
            )
        })
}

fn note_task_runtime_progress(source: &TaskEventSource, params: &Value) -> Result<Value> {
    let turn = runtime_progress_turn(params)?;
    let scope: CommandScope = serde_json::from_value(params["scope"].clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "Task progress has no command scope"))?;
    scope.validate()?;
    if scope.execution_scope() != source.runtime.execution_scope() {
        return Err(Error::new(
            ErrorCode::ScopeMismatch,
            "Task progress is outside the Runtime execution scope",
        ));
    }
    if let Some(state) = source.state.upgrade() {
        state
            .monitoring
            .note_task_turn_progress(&source.runtime, scope, turn);
    }
    Ok(Value::Bool(true))
}

async fn report_task_journal_full(source: &TaskEventSource, until: Instant) -> Result<Value> {
    if !source.journal.near_capacity().await? {
        return Err(Error::new(
            ErrorCode::Conflict,
            "Task Runtime journal has capacity",
        ));
    }
    record_journal_full(&source.store, &source.runtime.execution_scope(), until).await?;
    Ok(Value::Bool(true))
}

async fn record_journal_full(
    store: &StoreHandle,
    scope: &eliot_core::ExecutionScope,
    until: Instant,
) -> Result<()> {
    let mut store = timeout_at(until, store.lock()).await.map_err(|_| Error::new(
        ErrorCode::Unknown,
        "Runtime journal is full and the Owner Envelope could not be recorded before the Store deadline",
    ))?;
    store
        .sync_runtime_journal_wait(scope, true, now_ms())
        .map_err(|error| error.with_where(journal::CAPACITY_LOCATION))
}

fn authenticate_plugin_params(params: Value, expected_credential: &str) -> Result<Value> {
    let mut params = params;
    let credential = params
        .as_object_mut()
        .and_then(|object| object.remove("credential"))
        .and_then(|value| value.as_str().map(ToOwned::to_owned));
    if credential
        .as_deref()
        .is_some_and(|credential| secure_eq(credential, expected_credential))
    {
        Ok(params)
    } else {
        Err(Error::new(
            ErrorCode::NotAllowed,
            "plugin credential is invalid",
        ))
    }
}

async fn put_task_events(
    source: &TaskEventSource,
    params: Value,
    exact_secrets: &[String],
    until: Instant,
) -> Result<Value> {
    let runtime = &source.runtime;
    runtime.validate()?;
    let digest = journal::digest(&params)?;
    let batch: TaskSourceBatch = serde_json::from_value(params)
        .map_err(|_| Error::new(ErrorCode::Invalid, "Task events.put params are malformed"))?;
    batch.scope.validate()?;
    if batch.scope.task != runtime.task
        || batch.scope.r#gen != runtime.r#gen
        || batch.scope.attempt_id != runtime.attempt_id
    {
        return Err(Error::new(
            ErrorCode::ScopeMismatch,
            "Task events.put scope does not match the retained runtime",
        ));
    }
    if !source
        .journal
        .proves_task_source(runtime.into(), digest)
        .await?
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task events.put does not match a pending batch in the retained Runtime journal",
        ));
    }

    // Freeze F at the authenticated live boundary.  The Store lookup is
    // intentionally completed before Git I/O so the writer lock is never held
    // across the bounded probe.  Any unavailable or unrecoverable capture is
    // incomplete evidence; the native batch still commits through the normal
    // journal path.
    let turn_capture = if let Some(turn_id) = batch
        .events
        .iter()
        .find(|event| event.kind == "turn.completed")
        .and_then(|event| event.data.get("turn_id").and_then(Value::as_str))
    {
        let data_root = source.state.upgrade().map(|state| state.data_root.clone());
        task_turn_capture(
            &source.store,
            data_root.as_deref(),
            runtime,
            &batch.scope,
            turn_id,
            until - RPC_GRACE,
        )
        .await
    } else {
        None
    };
    let change = match timeout_at(until, source.store.lock()).await {
        Ok(mut store) => store.put_task_batch_with_turn_capture(
            runtime,
            batch,
            exact_secrets,
            now_ms(),
            turn_capture,
        ),
        Err(_) => Err(Error::new(
            ErrorCode::Busy,
            "Store lock deadline elapsed for Task events.put",
        )),
    }
    .map_err(|error| {
        if error.failure_where.as_deref() == Some(eliot_core::STORE_WRITER_RECOVERING) {
            error.with_code(ErrorCode::Unavailable)
        } else {
            error
        }
    })?;
    source.bus.publish(&change.events);
    batch_ack(change.value, digest)
}

/// F for one exact admitted turn of the current executor. The Store boundary
/// is read before Git I/O, so the writer lock is never held across the bounded
/// probe. Any unavailable or late capture is incomplete evidence.
pub(crate) async fn task_turn_capture(
    store: &StoreHandle,
    data_root: Option<&std::path::Path>,
    runtime: &eliot_core::CommandScope,
    scope: &eliot_core::CommandScope,
    turn_id: &str,
    until: Instant,
) -> Option<TaskTurnCapture> {
    let (turn_op_id, path, project) = timeout_at(until, store.lock())
        .await
        .ok()?
        .task_turn_capture_boundary(runtime, scope, turn_id)
        .ok()
        .flatten()?;
    let projects = crate::config::load_project_registration_config(data_root?).ok()?;
    let project_check_required = projects
        .iter()
        .find(|configured| configured.id == project)?
        .policy
        .as_ref()
        .is_some_and(|policy| policy.check.is_some());
    let probe = GitProbe::new().ok()?;
    let fingerprint = timeout_at(until, probe.task_turn_fingerprint(&path))
        .await
        .ok()?
        .ok()??;
    Some(TaskTurnCapture {
        turn_id: turn_id.to_owned(),
        turn_op_id,
        fingerprint,
        project_check_required,
    })
}

fn batch_ack(ack: eliot_core::BatchAck, digest: [u8; 32]) -> Result<Value> {
    let mut value = serde_json::to_value(ack).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "events.put acknowledgement could not be encoded",
        )
    })?;
    value["batch_digest"] = json!(digest);
    Ok(value)
}

async fn completion_capture(
    state: &std::sync::Weak<HostState>,
    store: &StoreHandle,
    batch: &SourceBatch,
    until: Instant,
) -> (Option<eliot_store::CompletionWorktreeCapture>, Option<bool>) {
    if batch.source != "stream"
        || !batch
            .events
            .iter()
            .any(|event| event.kind == "turn.completed")
    {
        return (None, None);
    }
    let Some(host) = state.upgrade() else {
        return (None, None);
    };
    // Both lookups and Git capture leave the native lifecycle commit its own budget.
    let capture_until = until - RPC_GRACE;
    let (agent, registered) = {
        let Ok(store) = timeout_at(capture_until, store.lock()).await else {
            return (None, None);
        };
        let Some(agent) = store
            .get_agent(&batch.agent_id)
            .ok()
            .flatten()
            .filter(|agent| agent.generation == batch.generation)
        else {
            return (None, None);
        };
        let registered = if agent.project.is_empty() {
            Some(false)
        } else {
            store
                .get_project_registration("owner", &agent.project)
                .ok()
                .map(|registration| registration.is_some())
        };
        (agent, registered)
    };
    let Some(turn_id) = agent.active_turn.as_deref() else {
        return (None, None);
    };
    if !batch.events.iter().any(|event| {
        event.kind == "turn.completed"
            && event.data.get("turn_id").and_then(Value::as_str) == Some(turn_id)
    }) {
        return (None, None);
    }

    let project_check = if agent.parent.is_some() || agent.policy_opt_out_reason.is_some() {
        None
    } else {
        match registered {
            Some(false) => Some(false),
            Some(true) => crate::config::load_project_registration_config(&host.data_root)
                .ok()
                .and_then(|projects| {
                    projects
                        .into_iter()
                        .find(|project| project.id == agent.project)
                })
                .map(|project| {
                    project
                        .policy
                        .as_ref()
                        .and_then(|policy| policy.check.as_ref())
                        .is_some()
                }),
            None => None,
        }
    };
    let capture = match project_check {
        Some(true) => match (
            GitProbe::new(),
            agent.workspace.as_deref(),
            agent.base_oid.as_deref(),
        ) {
            (Ok(probe), Some(workspace), Some(base_oid)) => {
                if crate::logging::is_debug() {
                    crate::logging::record_debug(
                        &SecretPolicy::new(host.secrets.lock_recover().iter()),
                        "project.worktree.capture",
                        &[("agent", &agent.id), ("turn_id", turn_id)],
                        &[],
                    );
                }
                match timeout_at(
                    capture_until,
                    probe.capture_worktree(workspace, base_oid, now_ms()),
                )
                .await
                {
                    Ok(Ok(capture)) => Some(capture),
                    _ => None,
                }
            }
            _ => None,
        },
        Some(false) | None => None,
    };
    let capture = capture.map(|capture| eliot_store::CompletionWorktreeCapture {
        base: capture.base,
        fingerprint: capture.fingerprint,
        files: capture.files,
        lines: capture.lines,
    });
    (capture, project_check)
}

async fn put_usage_sample(
    store: &StoreHandle,
    monitoring: &Monitoring,
    params: Value,
    bound_agent: &str,
    bound_generation: i64,
    credentials: &[String],
    until: Instant,
) -> Result<Value> {
    let mut request: SessionUsageSampleRequest = serde_json::from_value(params)
        .map_err(|_| Error::new(ErrorCode::Invalid, "usage.sample params are malformed"))?;
    request.validate()?;
    if request.agent_id != bound_agent || request.generation != bound_generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "usage.sample binding does not match the current plugin generation",
        ));
    }
    let mut usage = serde_json::to_value(&request.usage).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "usage.sample payload could not be encoded",
        )
    })?;
    SecretPolicy::new(credentials.iter()).redact_values(&mut usage);
    request.usage = serde_json::from_value(usage).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "usage.sample payload is invalid after redaction",
        )
    })?;
    request.validate()?;

    let latest = match timeout_at(until, store.lock()).await {
        Ok(mut store) => store.put_session_usage_sample(
            bound_agent,
            bound_generation,
            request.turn_id.as_deref(),
            request.usage,
            now_ms(),
        ),
        Err(_) => Err(Error::new(
            ErrorCode::Busy,
            "Store lock deadline elapsed for usage.sample",
        )),
    }?;
    monitoring.record_session_usage(bound_agent, bound_generation, latest);
    serde_json::to_value(SessionUsageSampleAck { accepted: true }).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "usage.sample acknowledgement could not be encoded",
        )
    })
}

async fn put_events(
    store: &StoreHandle,
    bus: &Bus,
    mut params: Value,
    binding: source_handoff::SourceBinding<'_>,
    intake: BatchIntake<'_>,
    until: Instant,
    rejected: &mut Option<RejectedBatchGap>,
) -> Result<Value> {
    let invalid_batch = || Error::new(ErrorCode::Invalid, "events.put params are malformed");
    let runtime_source_frame = params
        .as_object_mut()
        .and_then(|params| params.remove("runtime_source_frame"))
        .map(|value| {
            value
                .as_u64()
                .filter(|frame| *frame > 0)
                .ok_or_else(invalid_batch)
        })
        .transpose()?;
    let digest = journal::digest(&params)?;
    let credentials = intake.credentials;
    let monitoring = intake.monitoring;
    let guard_policy = intake.policy;
    let gap = batch_gap(&params).ok_or_else(invalid_batch)?;
    let is_child = gap.agent_id != binding.agent_id || gap.generation != binding.generation;
    let subject = binding.expected_subject()?;
    if let Some(frame) = runtime_source_frame {
        let proved = match intake.journal {
            Some(journal) if subject.is_none() => {
                journal
                    .proves_agent_source(
                        frame,
                        digest,
                        eliot_core::ExecutionScope::AgentGeneration {
                            agent_id: binding.agent_id.to_owned(),
                            generation: binding.generation,
                        },
                        eliot_core::ExecutionScope::AgentGeneration {
                            agent_id: gap.agent_id.clone(),
                            generation: gap.generation,
                        },
                    )
                    .await?
            }
            _ => false,
        };
        if !proved {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Runtime source frame does not match its retained Agent event batch",
            ));
        }
    }
    let retained_frame = runtime_source_frame.is_some();
    // An exact retained child frame must retry the same secondary gap after
    // an uncertain write. Its batch digest is fixed across reattachments.
    let stable_child_gap_id = (is_child && retained_frame).then(|| {
        let bytes = digest[..16].try_into().expect("fixed batch digest prefix");
        Ulid::from_bytes(bytes).to_string()
    });
    if is_child && subject.is_some() {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "events.put generation does not match this Agent generation",
        ));
    }
    let mut permission_refusal = None;
    let batch = serde_json::from_value(params)
        .map_err(|_| invalid_batch())
        .and_then(|mut batch| {
            permission_refusal = apply_command_guard(&mut batch, guard_policy, credentials)?;
            PreparedSourceBatch::new(batch, credentials)
        });
    let batch = match batch {
        Ok(batch) => batch,
        Err(error) => {
            *rejected = rejection_gap(
                gap,
                error.code.as_str(),
                credentials,
                stable_child_gap_id.as_deref(),
            )
            .map(|gap| RejectedBatchGap {
                gap,
                retained_frame,
            });
            return Err(error);
        }
    };
    let ready = batch.as_batch();
    permission_refusal = permission_refusal.filter(|refusal| {
        ready.events.iter().any(|event| {
            event.kind == "request.opened"
                && event.data["request_id"] == refusal.request_id
                && event.data["turn_id"] == refusal.turn_id
        })
    });
    let (completion_worktree, project_check) = if !is_child && subject.is_none() {
        completion_capture(intake.host, store, ready, until).await
    } else {
        (None, None)
    };
    let batch_id = ready.batch_id.clone();
    let event_kinds = ready
        .events
        .iter()
        .take(4)
        .map(|event| event.kind.chars().take(48).collect::<String>())
        .collect::<Vec<_>>()
        .join(",");
    let contains_session_usage = ready
        .events
        .iter()
        .any(|event| event.kind == "session.usage");
    let native_events = ready.events.len() as u64;
    if let Some(cutoff) = planned_restart_cutoff(intake.host) {
        record_planned_restart_cutoff(credentials, &gap, &batch_id, &event_kinds, &cutoff);
        return Err(planned_restart_cutoff_error(&cutoff));
    }
    let journaled = if runtime_source_frame.is_none()
        && !is_child
        && subject.is_none()
        && let Some(journal) = intake.journal
    {
        let (batch, refused) = batch.journal_source();
        let frame = match journal
            .source(journal::Batch::Agent { batch, refused }, digest)
            .await
        {
            Err(error) if error.failure_where.as_deref() == Some(journal::CAPACITY_LOCATION) => {
                let scope = eliot_core::ExecutionScope::AgentGeneration {
                    agent_id: gap.agent_id.clone(),
                    generation: gap.generation,
                };
                record_journal_full(store, &scope, until).await?;
                return Err(error);
            }
            result => result?,
        };
        Some((journal, frame))
    } else {
        None
    };
    let ready_group = if !is_child
        && subject.is_none()
        && ready.source == "stream"
        && (1..=MAX_TOOL_EVENTS_PER_BATCH).contains(&ready.events.len())
        && ready
            .events
            .iter()
            .all(|event| matches!(event.kind.as_str(), "tool.started" | "tool.completed"))
        && let Some(host) = intake.host.upgrade()
    {
        match ReadyToolBatch::new(batch) {
            Ok(batch) => {
                host.tool_batches
                    .try_submit(&host, store, bus, batch, until)
                    .await
            }
            Err(error) => {
                *rejected = rejection_gap(
                    gap,
                    error.code.as_str(),
                    credentials,
                    stable_child_gap_id.as_deref(),
                )
                .map(|gap| RejectedBatchGap {
                    gap,
                    retained_frame,
                });
                return Err(error);
            }
        }
    } else {
        ToolBatchOutcome::Direct(batch)
    };
    let result = match ready_group {
        ToolBatchOutcome::Committed {
            result,
            wait,
            write_timing,
            batches,
            group_bytes,
        } => {
            if crate::logging::is_debug()
                && let Ok(commit) = &result
            {
                let mut fields = vec![
                    ("lock_wait_us", wait.as_micros() as u64),
                    ("events", commit.events.len() as u64),
                    ("native_events", native_events),
                    ("replayed", u64::from(commit.replayed)),
                    ("commit_batches", batches as u64),
                    ("commit_batch_bytes", group_bytes as u64),
                ];
                if let Some(timing) = write_timing {
                    fields.extend([
                        ("lock_hold_us", timing.held.as_micros() as u64),
                        ("store_elapsed_us", timing.elapsed.as_micros() as u64),
                    ]);
                }
                crate::logging::record_debug(
                    &SecretPolicy::new(credentials),
                    "store.source_batch",
                    &[("agent", &gap.agent_id), ("source", &gap.source)],
                    &fields,
                );
            }
            result
        }
        ToolBatchOutcome::RestartCutoff(cutoff) => {
            record_planned_restart_cutoff(credentials, &gap, &batch_id, &event_kinds, &cutoff);
            return Err(planned_restart_cutoff_error(&cutoff));
        }
        ToolBatchOutcome::Unsettled(error) => Err(error),
        ToolBatchOutcome::Direct(batch) => {
            let queued = Instant::now();
            match timeout_at(until, store.lock()).await {
                Ok(mut store) => {
                    let acquired = Instant::now();
                    if let Some(cutoff) = planned_restart_cutoff(intake.host) {
                        drop(store);
                        record_planned_restart_cutoff(
                            credentials,
                            &gap,
                            &batch_id,
                            &event_kinds,
                            &cutoff,
                        );
                        return Err(planned_restart_cutoff_error(&cutoff));
                    }
                    let now = now_ms();
                    let started = Instant::now();
                    let result = if is_child {
                        store.put_native_child_batch(
                            binding.agent_id,
                            binding.generation,
                            batch,
                            now,
                        )
                    } else if let Some(subject) = subject {
                        store.put_observed_batch(batch, subject, now)
                    } else {
                        store.put_batch_with_completion_capture(
                            batch,
                            completion_worktree,
                            project_check,
                            now,
                        )
                    };
                    let store_elapsed = started.elapsed();
                    if let Ok(commit) = &result {
                        bus.publish(&commit.events);
                    }
                    let latest_usage = if result.is_ok() && contains_session_usage {
                        store
                            .get_session_usage(&gap.agent_id, gap.generation)
                            .unwrap_or(None)
                    } else {
                        None
                    };
                    let held = acquired.elapsed();
                    drop(store);
                    if let Some(usage) = latest_usage {
                        monitoring.record_session_usage(&gap.agent_id, gap.generation, usage);
                    }
                    if crate::logging::is_debug()
                        && let Ok(commit) = &result
                    {
                        crate::logging::record_debug(
                            &SecretPolicy::new(credentials),
                            "store.source_batch",
                            &[("agent", &gap.agent_id), ("source", &gap.source)],
                            &[
                                ("lock_wait_us", (acquired - queued).as_micros() as u64),
                                ("lock_hold_us", held.as_micros() as u64),
                                ("events", commit.events.len() as u64),
                                ("native_events", native_events),
                                ("replayed", u64::from(commit.replayed)),
                                ("store_elapsed_us", store_elapsed.as_micros() as u64),
                            ],
                        );
                    }
                    result
                }
                Err(_) => {
                    if let Some(cutoff) = planned_restart_cutoff(intake.host) {
                        record_planned_restart_cutoff(
                            credentials,
                            &gap,
                            &batch_id,
                            &event_kinds,
                            &cutoff,
                        );
                        return Err(planned_restart_cutoff_error(&cutoff));
                    }
                    Err(Error::new(
                        ErrorCode::Busy,
                        "Store lock deadline elapsed for events.put",
                    ))
                }
            }
        }
    };
    match result {
        Ok(commit) => {
            let mut ack = commit.ack;
            ack.permission_refusal = permission_refusal;
            if let Some((journal, frame)) = journaled {
                journal
                    .ack(frame, digest, &ack)
                    .await
                    .map_err(|error| error.with_code(ErrorCode::Unknown))?;
            }
            batch_ack(ack, digest)
        }
        Err(error) => {
            if error.failure_where.as_deref() == Some(eliot_core::STORE_WRITER_RECOVERING) {
                // The detached producer owns this exact journal frame and can
                // retry it without recording a gap or retiring the peer.
                let code = if runtime_source_frame.is_some() {
                    ErrorCode::Unavailable
                } else {
                    ErrorCode::Unknown
                };
                return Err(error.with_code(code));
            }
            let cause = safe_cause_code(error.code.as_str());
            record_store_batch_rejection(
                credentials,
                &AgentKey {
                    id: gap.agent_id.clone(),
                    generation: gap.generation,
                },
                &gap.source,
                &batch_id,
                &event_kinds,
                &cause,
                &error,
            );
            if let Some((journal, frame)) = journaled
                && matches!(
                    error.code,
                    ErrorCode::Invalid
                        | ErrorCode::StaleGeneration
                        | ErrorCode::NotAllowed
                        | ErrorCode::SourceIntegrity
                        | ErrorCode::BadState
                        | ErrorCode::NotFound
                        | ErrorCode::FrameTooLarge
                )
            {
                journal
                    .reject(frame, digest)
                    .await
                    .map_err(|error| error.with_code(ErrorCode::Unknown))?;
            }
            if !matches!(
                error.code.as_str(),
                "not_allowed" | "stale_generation" | "not_found" | "unknown"
            ) {
                // A closed native-child source is already terminal. The
                // producer's Runtime journal retains the exact rejected
                // frame, while trying to persist a second gap against that
                // closed child would turn a definite rejection into an
                // unknown parent transport outcome.
                let closed_child_source = is_child
                    && error.failure_where.as_deref()
                        == Some(eliot_store::CLOSED_SOURCE_BATCH_LOCATION);
                if !closed_child_source {
                    *rejected =
                        rejection_gap(gap, &cause, credentials, stable_child_gap_id.as_deref())
                            .map(|gap| RejectedBatchGap {
                                gap,
                                retained_frame,
                            });
                }
            }
            match error.code.as_str() {
                "unknown" | "busy" | "not_allowed" | "stale_generation" => Err(error),
                _ => Err(Error::new(
                    ErrorCode::Rejected,
                    format!("events.put rejected: {cause}"),
                )),
            }
        }
    }
}

fn planned_restart_cutoff(host: &std::sync::Weak<HostState>) -> Option<String> {
    host.upgrade()
        .and_then(|state| state.planned_restart_cutoff.lock_recover().clone())
}

fn planned_restart_cutoff_error(cutoff: &str) -> Error {
    Error::new(
        ErrorCode::Unavailable,
        format!("planned restart native input cutoff {cutoff}; no new batch write was attempted"),
    )
}

fn record_planned_restart_cutoff(
    credentials: &[String],
    gap: &SourceGap,
    batch_id: &str,
    event_kinds: &str,
    cutoff: &str,
) {
    let policy = SecretPolicy::new(credentials.iter());
    let generation = gap.generation.to_string();
    crate::logging::record(
        &policy,
        "events_put_planned_restart_cutoff",
        &[
            ("agent_id", &gap.agent_id),
            ("generation", &generation),
            ("source", &gap.source),
            ("batch_id", batch_id),
            ("event_kind", event_kinds),
            ("coverage_ref", cutoff),
            ("outcome", "unacknowledged"),
        ],
        None,
    );
}

pub(super) fn apply_command_guard(
    batch: &mut SourceBatch,
    policy: &CommandGuardPolicy,
    credentials: &[String],
) -> Result<Option<PermissionRefusal>> {
    for event in &mut batch.events {
        if event.kind == "request.opened"
            && let Some(details) = event.data.get_mut("details").and_then(Value::as_object_mut)
        {
            details.remove("guard_refusal");
        }
    }
    if !batch
        .events
        .iter()
        .any(|event| event.data.get(REQUEST_FIELD).is_some())
    {
        return Ok(None);
    }
    if batch.source != "stream" {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "command guard context is valid only on the live stream source",
        ));
    }
    let mut refusal = None;
    for event in &mut batch.events {
        let Some(data) = event.data.as_object_mut() else {
            continue;
        };
        let Some(raw_guard) = data.remove(REQUEST_FIELD) else {
            continue;
        };
        if policy.is_empty() {
            continue;
        }
        if event.kind != "request.opened" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "command guard context requires request.opened",
            ));
        }
        let guard: CommandGuardRequest = serde_json::from_value(raw_guard)
            .map_err(|_| Error::new(ErrorCode::Invalid, "command guard context is malformed"))?;
        if guard.commands.is_empty()
            || guard.commands.len() > crate::command_guard::MAX_REQUEST_COMMANDS
            || guard.commands.iter().any(|command| {
                command.trim().is_empty()
                    || command.len() > crate::command_guard::MAX_COMMAND_BYTES
                    || command
                        .chars()
                        .any(|ch| ch.is_control() && !matches!(ch, '\t' | '\n' | '\r'))
            })
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "command guard command list is invalid",
            ));
        }
        let Some(request_id) = data
            .get("request_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
        else {
            return Err(Error::new(
                ErrorCode::Invalid,
                "guarded request has no exact request id",
            ));
        };
        let Some(turn_id) = data
            .get("turn_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
        else {
            return Err(Error::new(
                ErrorCode::Invalid,
                "guarded request has no exact turn id",
            ));
        };
        if request_id.trim().is_empty() || turn_id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "guarded request identity is empty",
            ));
        }
        let Some(reason) = policy.refusal(&guard.commands) else {
            continue;
        };
        if refusal.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "one native source batch cannot decide multiple guarded requests",
            ));
        }
        let reason = SecretPolicy::new(credentials.iter()).redact_text(reason);
        let details = data
            .get_mut("details")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "guarded approval details must be an object",
                )
            })?;
        details.insert("guard_refusal".to_owned(), Value::String(reason.clone()));
        refusal = Some(PermissionRefusal {
            agent_id: batch.agent_id.clone(),
            generation: batch.generation,
            request_id,
            turn_id,
            message: reason,
        });
    }
    Ok(refusal)
}

// Recover only the source binding and recognized kinds from a malformed batch.
// The Store validates the binding and family ownership before committing the gap.
fn batch_gap(params: &Value) -> Option<SourceGap> {
    let mut families: Vec<_> = params["events"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|event| family_for_kind(event["kind"].as_str()?).ok())
        .map(str::to_owned)
        .collect();
    families.sort_unstable();
    families.dedup();
    Some(SourceGap {
        gap_id: String::new(),
        agent_id: params["agent_id"].as_str()?.to_owned(),
        generation: params["generation"].as_i64()?,
        source: params["source"].as_str()?.to_owned(),
        families,
        reason: String::new(),
        from: None,
        to: params["cursor"].as_str().map(str::to_owned),
    })
}

fn rejection_gap(
    mut gap: SourceGap,
    cause: &str,
    credentials: &[String],
    stable_child_id: Option<&str>,
) -> Option<SourceGap> {
    if matches!(
        gap.source.as_str(),
        "daemon" | "os" | "git" | "workspace_process"
    ) {
        return None;
    }
    let policy = SecretPolicy::new(credentials);
    if gap
        .to
        .as_deref()
        .is_some_and(|cursor| policy.contains_native_secret(cursor))
    {
        gap.to = None;
    }
    gap.gap_id = stable_child_id.map_or_else(|| Ulid::generate().to_string(), str::to_owned);
    gap.reason = stable_child_id.map_or_else(
        || format!("events.put rejected: {cause}"),
        |_| "events.put retained child batch rejected".to_owned(),
    );
    redact_source_gap(&mut gap, credentials).ok()?;
    Some(gap)
}

async fn persist_rejected_batch_gap(
    store: &StoreHandle,
    bus: &Bus,
    binding: source_handoff::SourceBinding<'_>,
    gap: SourceGap,
    until: Instant,
) -> bool {
    let Ok(subject) = binding.expected_subject() else {
        return false;
    };
    // The gap is a host write. Retry it once after a proven no-write so
    // contention that outlasts the batch and first gap attempt can still settle.
    for attempt in 0..2 {
        let Ok(mut store) = timeout_at(until, store.lock()).await else {
            return false;
        };
        match store.record_rejected_batch_gap(
            gap.clone(),
            (binding.agent_id, binding.generation),
            subject,
            now_ms(),
        ) {
            Ok(change) => {
                bus.publish(&change.events);
                return true;
            }
            Err(error) if error.code == ErrorCode::Busy && attempt == 0 => {}
            Err(_) => return false,
        }
    }
    false
}
