//! Each authenticated connection submits its source facts in order.
use super::{
    EventSource, PluginConnection, StoreHandle, deadline, fence_runtime_generation,
    late_batch_error, native_children, record_source_gap, redact_native_error, redact_source_gap,
    rpc_grace, signal_progress, source_handoff, source_state,
};
use eliot_core::ErrorCode;

use crate::command_guard::{CommandGuardPolicy, CommandGuardRequest, REQUEST_FIELD};
use crate::common::{OrJsonError, secure_eq};
use crate::monitor::Monitoring;

use eliot_core::{Error, PermissionRefusal, Result, SecretPolicy, SourceBatch, SourceGap};
use eliot_plugin::RpcRequest;
use eliot_plugin::peer::journal;
use eliot_plugin::protocol::{
    HookEvent, HookResponse, SessionUsageSampleAck, SessionUsageSampleRequest,
};
use eliot_plugin::sync::LockExt;
use eliot_plugin::turn_preview::{PUT as PUT_PREVIEW, TurnPreviewChunk};
use eliot_store::{PreparedSourceBatch, family_for_kind};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::time::{Instant, timeout_at};
use ulid::Ulid;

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

pub(super) async fn serve_plugin_requests(mut connection: PluginConnection, source: EventSource) {
    let client = connection.client();
    while let Some(request) = connection.next_request().await {
        let request_id = request.id.clone();
        let durable = matches!(
            request.method.as_str(),
            "events.put" | "source.gap" | "source.handoff" | "source.health"
        );
        let result = dispatch_agent_request(&source, request, deadline())
            .await
            .map_err(|error| redact_native_error(error, &source.source_credentials));
        let unsettled = durable
            && result.as_ref().is_err_and(|error| {
                (error.code == ErrorCode::Unknown
                    && error.failure_where.as_deref()
                        != Some(eliot_plugin::peer::CHILD_GAP_PENDING_LOCATION))
                    || error.failure_where.as_deref() == Some(journal::CAPACITY_LOCATION)
            });
        let replied = client.respond(request_id, result).await;
        if unsettled || (replied.is_err() && !client.reader_closed()) {
            let _ = client.close_input(Instant::now() + rpc_grace()).await;
            break;
        }
    }
    if let Some(state) = source.state.upgrade() {
        fence_runtime_generation(&state, &source.key);
        signal_progress(&state);
    }
}

async fn dispatch_agent_request(
    source: &EventSource,
    request: RpcRequest,
    reply_deadline: Instant,
) -> Result<Value> {
    let EventSource {
        store,
        bus,
        monitoring,
        source_credentials,
        state,
        key,
        expected_credential,
        journal,
        ..
    } = source;
    let generation = key.generation;
    let agent_id = key.id.as_str();
    let binding = source_handoff::SourceBinding {
        agent_id,
        generation,
    };
    let method = request.method.clone();
    // A Store lock timeout must leave time to transmit the proven rejection.
    let request_deadline = match method.as_str() {
        "events.put" => reply_deadline - rpc_grace(),
        "usage.sample" => Instant::now() + std::time::Duration::from_millis(150),
        _ => reply_deadline,
    };
    let params = authenticate_plugin_params(request.params, expected_credential)?;
    let is_producer = params.get("agent_id").and_then(Value::as_str) == Some(agent_id)
        && params.get("generation").and_then(Value::as_i64) == Some(generation);
    let current = || {
        state
            .upgrade()
            .is_some_and(|host| host.running.lock_recover().contains_key(key))
    };
    match method.as_str() {
        journal::CAPACITY_REPORT => {
            report_journal_full(store, journal, &key.execution_scope(), request_deadline).await
        }
        "runtime.progress" => runtime_progress_turn(&params).map(|turn| {
            monitoring.note_agent_turn_progress(agent_id, generation, turn);
            Value::Bool(true)
        }),
        PUT_PREVIEW => match serde_json::from_value::<TurnPreviewChunk>(params) {
            Ok(chunk)
                if current()
                    && chunk.agent_id == agent_id
                    && chunk.generation == generation
                    && chunk.valid() =>
            {
                monitoring.note_agent_turn_progress(agent_id, generation, &chunk.turn_id);
                bus.previews().put(chunk, Arc::clone(source_credentials));
                Ok(Value::Bool(true))
            }
            _ => Err(Error::new(
                ErrorCode::Invalid,
                "preview chunk or source binding is invalid",
            )),
        },
        "process.put" | "usage.sample" if !is_producer || !current() => Err(Error::new(
            ErrorCode::StaleGeneration,
            format!("{method} does not match the current plugin generation"),
        )),
        "process.put" => match (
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
        },
        "usage.sample" => {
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
        "events.put" => put_events(source, params, request_deadline, reply_deadline).await,
        "source.gap" => {
            record_source_gap(
                store,
                bus,
                params,
                binding,
                source_credentials,
                request_deadline,
            )
            .await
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
        "source.state" => source_state(source, params),
        "child" => {
            native_children::register_child(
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
        "hook.event" => match serde_json::from_value::<HookEvent>(params) {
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
            Ok(event) => match timeout_at(request_deadline, store.admission()).await {
                Ok(mut store) => match store.write(|s, now| {
                    s.hook_context(
                        agent_id,
                        generation,
                        &event.turn_id,
                        &event.consumer_id,
                        now,
                    )
                }) {
                    Ok(change) => {
                        bus.publish(&change.events);
                        serde_json::to_value(HookResponse {
                            context: change.value,
                        })
                        .or_json_error(
                            ErrorCode::Internal,
                            "hook context response could not be encoded",
                        )
                    }
                    Err(error) => Err(error),
                },
                Err(_) => Err(Error::new(ErrorCode::Busy, "hook input deadline elapsed")),
            },
        },
        _ => Err(Error::new(
            ErrorCode::Unsupported,
            "plugin request method is not implemented",
        )),
    }
}

async fn report_journal_full(
    store: &StoreHandle,
    journal: &journal::Journal,
    scope: &eliot_core::ExecutionScope,
    until: Instant,
) -> Result<Value> {
    if !journal.near_capacity().await? {
        return Err(Error::new(
            ErrorCode::Conflict,
            "Runtime journal has capacity",
        ));
    }
    record_journal_full(store, scope, until).await?;
    Ok(Value::Bool(true))
}

async fn record_journal_full(
    store: &StoreHandle,
    scope: &eliot_core::ExecutionScope,
    until: Instant,
) -> Result<()> {
    let mut store = timeout_at(until, store.admission()).await.map_err(|_| Error::new(
        ErrorCode::Unknown,
        "Runtime journal is full and the Owner Envelope could not be recorded before the Store deadline",
    ))?;
    store
        .write(|s, now| s.sync_runtime_journal_wait(scope, true, now))
        .map_err(|error| error.with_where(journal::CAPACITY_LOCATION))
}

fn authenticate_plugin_params(params: Value, expected_credential: &str) -> Result<Value> {
    let mut params = params;
    if params
        .as_object_mut()
        .and_then(|object| object.remove("credential"))
        .is_some_and(|v| {
            v.as_str()
                .is_some_and(|s| secure_eq(s, expected_credential))
        })
    {
        Ok(params)
    } else {
        Err(Error::new(
            ErrorCode::NotAllowed,
            "plugin credential is invalid",
        ))
    }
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
    let mut usage = serde_json::to_value(&request.usage).or_json_error(
        ErrorCode::Invalid,
        "usage.sample payload could not be encoded",
    )?;
    SecretPolicy::new(credentials.iter()).redact_values(&mut usage);
    request.usage = serde_json::from_value(usage).or_json_error(
        ErrorCode::Invalid,
        "usage.sample payload is invalid after redaction",
    )?;
    request.validate()?;

    let latest = match timeout_at(until, store.admission()).await {
        Ok(mut store) => store.write(|s, now| {
            s.put_session_usage_sample(
                bound_agent,
                bound_generation,
                request.turn_id.as_deref(),
                request.usage,
                now,
            )
        }),
        Err(_) => Err(Error::new(
            ErrorCode::Busy,
            "Store lock deadline elapsed for usage.sample",
        )),
    }?;
    monitoring.record_session_usage(bound_agent, bound_generation, latest);
    serde_json::to_value(SessionUsageSampleAck { accepted: true }).or_json_error(
        ErrorCode::Internal,
        "usage.sample acknowledgement could not be encoded",
    )
}

async fn put_events(
    source: &EventSource,
    mut params: Value,
    until: Instant,
    reply_deadline: Instant,
) -> Result<Value> {
    let invalid = || Error::new(ErrorCode::Invalid, "events.put params are malformed");
    let key = &source.key;
    let frame = params
        .as_object_mut()
        .and_then(|o| o.remove("runtime_source_frame"))
        .map(|value| value.as_u64().filter(|n| *n > 0).ok_or_else(invalid))
        .transpose()?;
    let digest = journal::digest(&params)?;
    let child = params["agent_id"] != key.id || params["generation"] != key.generation;
    if let Some(frame) = frame {
        let subject = eliot_core::ExecutionScope::AgentGeneration {
            agent_id: params["agent_id"].as_str().ok_or_else(invalid)?.to_owned(),
            generation: params["generation"].as_i64().ok_or_else(invalid)?,
        };
        if !source
            .journal
            .proves_agent_source(frame, digest, key.execution_scope(), subject)
            .await?
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "events.put does not match its Runtime frame",
            ));
        }
    }
    let retained = frame.is_some();
    let result = commit_events(source, &params, digest, retained, child, until).await;
    let error = match result {
        Ok(ack) => return Ok(ack),
        Err(error) => error,
    };
    if error.failure_where.as_deref() == Some(eliot_core::STORE_WRITER_RECOVERING) && retained {
        return Err(error.with_code(ErrorCode::Unavailable));
    }
    if error.code == ErrorCode::Unknown
        || error.failure_where.as_deref() == Some(eliot_core::STORE_WRITER_RECOVERING)
    {
        return Err(late_batch_error(
            &source.state,
            &key.id,
            key.generation,
            "store_commit",
        ));
    }
    if matches!(
        error.code,
        ErrorCode::StaleGeneration | ErrorCode::NotAllowed | ErrorCode::NotFound
    ) || error.failure_where.as_deref() == Some(journal::CAPACITY_LOCATION)
    {
        return Err(error);
    }
    let cause = error.code.as_str();
    crate::logging::record(
        &SecretPolicy::new(&source.source_credentials[..]),
        "events_put_rejected",
        &[("agent", &key.id), ("cause", cause)],
        None,
    );
    if !(child && error.failure_where.as_deref() == Some(eliot_store::CLOSED_SOURCE_BATCH_LOCATION))
        && let Some(mut gap) = batch_gap(&params)
        && !matches!(
            gap.source.as_str(),
            "daemon" | "os" | "git" | "workspace_process"
        )
    {
        gap.gap_id = Ulid::from_bytes(digest[..16].try_into().unwrap()).to_string();
        gap.reason = format!("events.put rejected: {cause}");
        if redact_source_gap(&mut gap, &source.source_credentials).is_ok() {
            let deadline = if child { until } else { reply_deadline };
            let result = timeout_at(deadline, source.store.admission())
                .await
                .ok()
                .and_then(|mut store| {
                    store
                        .write(|s, now| {
                            s.record_source_gap((&key.id, key.generation), gap, Some("stale"), now)
                        })
                        .ok()
                });
            match result {
                Some(change) => source.bus.publish(&change.events),
                None if child && retained => {
                    return Err(
                        Error::new(ErrorCode::Unknown, "native child gap outcome unknown")
                            .with_where(eliot_plugin::peer::CHILD_GAP_PENDING_LOCATION),
                    );
                }
                None => {
                    return Err(late_batch_error(
                        &source.state,
                        &key.id,
                        key.generation,
                        "rejected_gap",
                    ));
                }
            }
        }
    }
    match error.code {
        ErrorCode::Busy | ErrorCode::Invalid | ErrorCode::SecretInPayload => Err(error),
        _ => Err(Error::new(
            ErrorCode::Rejected,
            format!("events.put rejected: {cause}"),
        )),
    }
}

async fn commit_events(
    source: &EventSource,
    params: &Value,
    digest: [u8; 32],
    retained: bool,
    child: bool,
    until: Instant,
) -> Result<Value> {
    let EventSource {
        store,
        bus,
        key,
        journal,
        source_credentials,
        command_guard_policy,
        ..
    } = source;
    let mut batch: SourceBatch = serde::Deserialize::deserialize(params)
        .map_err(|_| Error::new(ErrorCode::Invalid, "events.put params are malformed"))?;
    let policy = SecretPolicy::new(source_credentials.iter());
    let refused = if !retained || policy.contains_value(params) {
        batch.sanitize(&policy)?
    } else {
        vec![]
    };
    let refusal = apply_command_guard(&mut batch, command_guard_policy, source_credentials)?;
    let frame = if retained || child {
        None
    } else {
        match journal
            .source(
                journal::Batch::Agent {
                    batch: batch.clone(),
                    refused: refused.clone(),
                },
                digest,
            )
            .await
        {
            Err(error) if error.failure_where.as_deref() == Some(journal::CAPACITY_LOCATION) => {
                record_journal_full(store, &key.execution_scope(), until).await?;
                return Err(error);
            }
            result => Some(result?),
        }
    };
    let usage = batch
        .events
        .iter()
        .any(|event| event.kind == "session.usage")
        .then(|| (batch.agent_id.clone(), batch.generation));
    let prepared = PreparedSourceBatch::new(batch, digest, refused, refusal);
    let result = match timeout_at(until, store.admission()).await {
        Ok(mut writer) => {
            let result =
                writer.write(|s, now| s.put_batch((&key.id, key.generation), prepared, now));
            if let Ok(commit) = &result {
                bus.publish(&commit.events);
            }
            result
        }
        Err(_) => Err(Error::new(
            ErrorCode::Busy,
            "Store lock deadline elapsed for events.put",
        )),
    };
    if let Some(frame) = frame {
        match &result {
            Ok(commit) => journal.ack(frame, digest, &commit.value).await,
            Err(error)
                if error.code != ErrorCode::Unknown
                    && error.failure_where.as_deref()
                        != Some(eliot_core::STORE_WRITER_RECOVERING) =>
            {
                journal.reject(frame, digest).await
            }
            Err(_) => Ok(()),
        }
        .map_err(|error| error.with_code(ErrorCode::Unknown))?;
    }
    let commit = result?;
    if let Some((id, generation)) = usage
        && let Ok(Some(latest)) = store.read(|s| s.get_session_usage(&id, generation))
    {
        source
            .monitoring
            .record_session_usage(&id, generation, latest);
    }
    let mut ack = json!(commit.value);
    ack["batch_digest"] = json!(digest);
    Ok(ack)
}

pub(super) fn apply_command_guard(
    batch: &mut SourceBatch,
    policy: &CommandGuardPolicy,
    credentials: &[String],
) -> Result<Option<PermissionRefusal>> {
    let mut refusal = None;
    for event in &mut batch.events {
        let Some(data) = event.data.as_object_mut() else {
            continue;
        };
        if event.kind == "request.opened"
            && let Some(details) = data.get_mut("details").and_then(Value::as_object_mut)
        {
            details.remove("guard_refusal");
        }
        let Some(raw_guard) = data.remove(REQUEST_FIELD) else {
            continue;
        };
        if policy.is_empty() {
            continue;
        }
        if batch.source != "stream" || event.kind != "request.opened" {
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
        let identity = |key: &str| {
            data.get(key)
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_owned)
                .ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, format!("guarded request has no {key}"))
                })
        };
        let request_id = identity("request_id")?;
        let turn_id = identity("turn_id")?;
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
