use super::native_events::{persist_effects, verified_native_event_cause_tx};
use super::*;

pub const CLOSED_SOURCE_BATCH_LOCATION: &str = "store.source_batch.closed";
use eliot_core::ErrorCode;
use eliot_core::limits::{
    MAX_TOOL_BATCHES_PER_GROUP, MAX_TOOL_EVENTS_PER_BATCH, MAX_TOOL_GROUP_BYTES,
};
use std::borrow::Cow;

const NATIVE_FIELD_REFUSED: &str = "source.native_field_refused";
const UNCONFIRMED_STREAM: &str = "The native event source could not confirm event delivery";

pub(super) fn require_stream_input(
    connection: &Connection,
    agent: &Agent,
    agent_num: i64,
) -> Result<()> {
    if core::api::HarnessCapabilities::of(&agent.harness).stream_failure_closes_input
        && let Some(refusal) = stream_input_refusal(connection, agent_num, agent.generation)?
    {
        return Err(refusal);
    }
    Ok(())
}

pub(super) fn stream_input_refusal(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<Option<Error>> {
    let reason = connection
        .query_row(
            "SELECT COALESCE(json_extract(e.data, '$.reason'), ?3)
         FROM source_state s LEFT JOIN events e ON e.seq = s.gap_seq
         WHERE s.agent = ?1 AND s.generation = ?2 AND s.source = 'stream'
           AND s.state = 'open' AND s.health = 'error'",
            params![agent, generation, UNCONFIRMED_STREAM],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(sql_error!())?;
    Ok(reason.map(|reason| {
        Error::new(
            ErrorCode::NativeNotDispatched,
            stream_input_message(agent, &reason),
        )
    }))
}

fn stream_input_message(agent: i64, reason: &str) -> String {
    let id = format_agent_id(agent);
    format!(
        "Agent {id} is not accepting input. {reason}. Reconcile any unknown command by its ID, then run `swarm stop {id}` and `swarm resume {id} \"<new input>\"`."
    )
}

pub(super) fn stream_input_notice(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
) -> Result<Event> {
    let message = stream_input_refusal(tx, agent, generation)?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "input closed without a source error",
            )
        })?
        .message;
    insert_daemon_event(
        tx,
        now,
        "x.user.notify",
        "daemon",
        Some(agent),
        Some(generation),
        json!({
            "title": "Agent input unavailable", "message": message.as_str(),
        }),
    )
}

/// Warning singleton batch identity: the deterministic per-warning batch,
/// or one per-notice submission nonce minted by the producer. The nonce is
/// bounded discriminator text so it stays out of secret bindings.
fn warning_batch_id(native_id: &str, batch_id: &str) -> bool {
    if batch_id == format!("{native_id}:batch") {
        return true;
    }
    batch_id
        .strip_prefix(format!("{native_id}:batch:").as_str())
        .is_some_and(|nonce| {
            !nonce.is_empty() && nonce.len() <= 64 && core::is_native_discriminator(nonce)
        })
}

/// An exact retained singleton is acknowledged by its original sequence
/// without a second event or a new source checkpoint.
fn singleton_replay(seq: i64, refused: Vec<usize>) -> BatchCommit {
    BatchCommit {
        ack: BatchAck {
            first_seq: seq,
            last_seq: seq,
            cursor: None,
            dropped_unclassified: 0,
            refused_native_fields: refused,
            permission_refusal: None,
            native_wake_cancel: None,
        },
        events: Vec::new(),
        replayed: true,
    }
}

/// The only native event input accepted by the writer. Preparing before
/// acquiring the writer keeps classification outside the transaction and
/// gives every direct, observed, child and grouped batch the same digest input.
pub struct PreparedSourceBatch {
    batch: SourceBatch,
    refused: Vec<usize>,
    replay_policy: core::SecretPolicy,
}

impl PreparedSourceBatch {
    pub fn new(mut batch: SourceBatch, exact_secrets: &[String]) -> Result<Self> {
        // Callers can add run-local exact values. Shape matching is built in.
        let policy = core::SecretPolicy::new(exact_secrets);
        if [&batch.batch_id, &batch.agent_id, &batch.source]
            .into_iter()
            .chain(batch.cursor.iter())
            .any(|value| policy.contains_native_secret(value))
        {
            return Err(secret_in_batch_binding());
        }
        let mut refused = Vec::new();
        let warning_batch =
            batch.events.len() == 1 && batch.source == "stream" && batch.cursor.is_none();
        for (index, event) in batch.events.iter_mut().enumerate() {
            let id = policy.contains_native_secret(&event.native_id);
            let kind = policy.contains_native_secret(&event.kind);
            if id || kind {
                // Native kind and ID are authority and deduplication inputs.
                // Keep this batch position as a diagnostic without assigning
                // a different native identity to a fact that can have effects.
                event.data = json!({
                    "source": policy.redact_bounded(&batch.source, 128),
                    "batch_id": policy.redact_bounded(&batch.batch_id, 128),
                    "position": index,
                    "native_id": id.then(|| policy.redact_bounded(&event.native_id, 128)),
                    "kind": kind.then(|| policy.redact_bounded(&event.kind, 128)),
                    "reason": "credential_in_native_metadata",
                });
                event.native_id = format!("refused:{index}");
                event.kind = NATIVE_FIELD_REFUSED.to_owned();
                refused.push(index);
                continue;
            }
            if event
                .native_id
                .starts_with(core::NATIVE_WARNING_CONTENT_PREFIX)
                && !(warning_batch
                    && event.kind == core::NATIVE_WARNING_EVENT
                    && core::NativeWarning::has_stable_id_shape(&event.native_id)
                    && warning_batch_id(&event.native_id, &batch.batch_id))
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "native warning identity requires its exact singleton stream batch",
                ));
            }
            if protected_data_has_secret(&event.data, &policy, false) {
                return Err(secret_in_batch_binding());
            }
            redact_event_data(&policy, &mut event.data)?;
        }
        Ok(Self {
            batch,
            refused,
            replay_policy: policy,
        })
    }

    pub fn as_batch(&self) -> &SourceBatch {
        &self.batch
    }

    /// The host retains the same sanitized batch the Store would commit,
    /// including the positions refused during authenticated preparation.
    pub fn journal_source(&self) -> (SourceBatch, Vec<usize>) {
        (self.batch.clone(), self.refused.clone())
    }

    pub fn from_source_journal(batch: SourceBatch, refused: Vec<usize>) -> Result<Self> {
        let mut prepared = Self::new(batch, &[])?;
        if !prepared.refused.is_empty()
            || refused.windows(2).any(|pair| pair[0] >= pair[1])
            || prepared
                .batch
                .events
                .iter()
                .enumerate()
                .any(|(index, event)| {
                    let marked = refused.binary_search(&index).is_ok();
                    marked != (event.kind == NATIVE_FIELD_REFUSED)
                        || marked && event.native_id != format!("refused:{index}")
                })
            || refused
                .last()
                .is_some_and(|index| *index >= prepared.batch.events.len())
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Runtime journal has incompatible refused source fields",
            ));
        }
        prepared.refused = refused;
        Ok(prepared)
    }
}

fn redact_event_data(policy: &core::SecretPolicy, value: &mut Value) -> Result<()> {
    if policy.redact_values(value) {
        let data = value.as_object_mut().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "redacted native event data must be an object",
            )
        })?;
        data.insert("redacted".to_owned(), Value::Bool(true));
    }
    Ok(())
}

fn secret_in_batch_binding() -> Error {
    Error::new(
        ErrorCode::SecretInPayload,
        "native source payload contains a credential in immutable metadata",
    )
}

fn protected_data_has_secret(value: &Value, policy: &core::SecretPolicy, bound: bool) -> bool {
    match value {
        Value::Object(values) => values.iter().any(|(key, value)| {
            policy.contains_native_secret(key)
                || protected_data_has_secret(
                    value,
                    policy,
                    bound
                        || matches!(
                            key.as_str(),
                            "agent_id"
                                | "command_id"
                                | "turn_id"
                                | "request_id"
                                | "item_id"
                                | "native_scope"
                                | "native_ref"
                        ),
                )
        }),
        Value::Array(values) => values
            .iter()
            .any(|value| protected_data_has_secret(value, policy, bound)),
        Value::String(value) => bound && policy.contains_native_secret(value),
        _ => false,
    }
}

/// A source batch sized before it waits for the Store writer.
pub struct ReadyToolBatch {
    batch: PreparedSourceBatch,
    encoded_bytes: usize,
}

impl ReadyToolBatch {
    pub fn new(batch: PreparedSourceBatch) -> Result<Self> {
        let encoded_bytes = encode_json(batch.as_batch())?.len();
        Ok(Self {
            batch,
            encoded_bytes,
        })
    }

    pub fn encoded_bytes(&self) -> usize {
        self.encoded_bytes
    }

    pub fn into_batch(self) -> PreparedSourceBatch {
        self.batch
    }
}

pub(super) fn provider_response_route_event_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    terminal: &core::NativeEvent,
    terminal_source: &str,
    terminal_seq: i64,
    now: i64,
) -> Result<Option<Event>> {
    if agent.observe_only || terminal.kind != "turn.completed" {
        return Ok(None);
    }
    if terminal.data["outcome"] == "failure"
        && terminal.data["native_error"]["code"] == core::CYBER_POLICY_REFUSAL
    {
        return cyber_policy_refusal_event_tx(tx, agent, terminal, terminal_source, now);
    }
    if !core::api::HarnessCapabilities::of(&agent.harness).provider_response_withholding {
        return Ok(None);
    }
    match terminal.data["outcome"].as_str() {
        Some("success") => {
            return super::switch::provider_response_restored_event_tx(
                tx,
                agent,
                terminal,
                terminal_seq,
                now,
            );
        }
        Some("failure") => {}
        _ => return Ok(None),
    }
    let Ok(fact) = serde_json::from_value::<core::api::ProviderResponseWithheldFact>(
        terminal.data["provider_response_withheld_fact"].clone(),
    ) else {
        return Ok(None);
    };
    let Some(turn_id) = terminal.data["turn_id"]
        .as_str()
        .filter(|id| !id.is_empty())
    else {
        return Ok(None);
    };
    let agent_num = parse_agent_id(&agent.id)?;
    // Backfill may omit the Eliot command. Read it from the exact turn's
    // persisted binding and require any supplied command to agree.
    let task_command: Option<String> = tx
        .query_row(
            "SELECT c.id FROM turns t JOIN commands c ON c.id = t.start_command_id
                 WHERE t.agent = ?1 AND t.generation = ?2 AND t.turn_id = ?3
                   AND (?4 IS NULL OR c.id = ?4) AND t.state = 'completed'
                   AND t.outcome = 'failure' AND t.resolution_source IS NULL
                   AND t.insertion_seq = (
                       SELECT MAX(latest.insertion_seq) FROM turns latest
                       WHERE latest.agent = t.agent AND latest.generation = t.generation
                   )
                   AND c.target = ?1 AND c.generation = ?2 AND c.verb = 'send'
                   AND c.turn_id = ?3 AND c.state = 'applied'
                   AND (SELECT COUNT(*) FROM turns bound
                        WHERE bound.agent = ?1 AND bound.generation = ?2
                          AND bound.start_command_id = c.id) = 1
                   AND NOT EXISTS(
                       SELECT 1 FROM events resolved
                       WHERE resolved.agent = ?1 AND resolved.generation = ?2
                         AND resolved.kind = 'turn.resolved'
                         AND json_extract(resolved.data, '$.turn_id') = ?3
                   )
                   AND NOT EXISTS(
                       SELECT 1 FROM events withheld
                       WHERE withheld.agent = ?1 AND withheld.generation = ?2
                         AND withheld.kind = 'provider.response_withheld'
                         AND (json_extract(withheld.data, '$.turn_id') = ?3
                              OR json_extract(withheld.data, '$.task_command') = c.id)
                   )",
            params![
                agent_num,
                agent.generation,
                turn_id,
                terminal.data["command_id"].as_str()
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(task_command) = task_command else {
        return Ok(None);
    };
    let mut data = json!({
        "turn_id": turn_id,
        "task_command": task_command,
        "profile": agent.profile,
        "route_key": core::provider_response_route_key(&agent.profile_snapshot),
        "terminal_source": terminal_source,
        "detection": fact.detection,
    });
    if let Some(reset_at) = fact.reset_at.filter(|reset_at| *reset_at >= 0) {
        data["reset_at"] = json!(reset_at);
    }
    insert_daemon_event(
        tx,
        now,
        "provider.response_withheld",
        "provider",
        Some(agent_num),
        Some(agent.generation),
        data,
    )
    .map(Some)
}

/// Record the adapter's structured cyber-policy refusal of the exact latest
/// applied send, with its route, so automatic handoff can answer it once.
fn cyber_policy_refusal_event_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    terminal: &core::NativeEvent,
    terminal_source: &str,
    now: i64,
) -> Result<Option<Event>> {
    let Some(turn_id) = terminal.data["turn_id"]
        .as_str()
        .filter(|id| !id.is_empty())
    else {
        return Ok(None);
    };
    let agent_num = parse_agent_id(&agent.id)?;
    let task_command: Option<String> = tx
        .query_row(
            "SELECT c.id FROM turns t JOIN commands c ON c.id = t.start_command_id
                 WHERE t.agent = ?1 AND t.generation = ?2 AND t.turn_id = ?3
                   AND (?4 IS NULL OR c.id = ?4) AND t.state = 'completed'
                   AND t.outcome = 'failure' AND t.resolution_source IS NULL
                   AND t.insertion_seq = (
                       SELECT MAX(latest.insertion_seq) FROM turns latest
                       WHERE latest.agent = t.agent AND latest.generation = t.generation
                   )
                   AND c.target = ?1 AND c.generation = ?2 AND c.verb = 'send'
                   AND c.turn_id = ?3 AND c.state = 'applied'
                   AND (SELECT COUNT(*) FROM turns bound
                        WHERE bound.agent = ?1 AND bound.generation = ?2
                          AND bound.start_command_id = c.id) = 1
                   AND NOT EXISTS(
                       SELECT 1 FROM events refused INDEXED BY events_kind
                       WHERE refused.kind = ?5 AND refused.agent = ?1
                         AND refused.generation = ?2
                         AND json_extract(refused.data, '$.turn_id') = ?3
                   )",
            params![
                agent_num,
                agent.generation,
                turn_id,
                terminal.data["command_id"].as_str(),
                super::switch::PROVIDER_CYBER_POLICY_REFUSED,
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(task_command) = task_command else {
        return Ok(None);
    };
    let route_id = agent
        .profile_snapshot
        .pointer(&format!(
            "/{}/route_id",
            core::AcceptedRouteBinding::SNAPSHOT_FIELD
        ))
        .and_then(Value::as_str);
    insert_daemon_event(
        tx,
        now,
        super::switch::PROVIDER_CYBER_POLICY_REFUSED,
        "provider",
        Some(agent_num),
        Some(agent.generation),
        json!({
            "turn_id": turn_id,
            "task_command": task_command,
            "profile": agent.profile,
            "route_id": route_id,
            "code": core::CYBER_POLICY_REFUSAL,
            "message": terminal.data["native_error"]["message"]
                .as_str()
                .map(|message| core::bound_chars(message, 1024)),
            "terminal_source": terminal_source,
        }),
    )
    .map(Some)
}

const TASK_RUNTIME_SOURCE: &str = "runtime";

struct TaskSourceIntent {
    scope_json: String,
    source_state: String,
    source_cursor: Option<String>,
    source_last_batch_id: Option<String>,
    source_last_batch_digest: Option<Vec<u8>>,
    source_last_batch_first_seq: Option<i64>,
    source_last_batch_last_seq: Option<i64>,
}

fn task_start_intent(
    connection: &Connection,
    runtime: &core::CommandScope,
) -> Result<TaskSourceIntent> {
    let scope_json = encode_json(runtime)?;
    connection
        .query_row(
            "SELECT scope_json,source_state,source_cursor,
                    source_last_batch_id,source_last_batch_digest,
                    source_last_batch_first_seq,source_last_batch_last_seq
             FROM task_runtime_intents
             WHERE op_id=?1 AND task_id=?2 AND rev=?3 AND gen=?4 AND attempt_id=?5
               AND kind='start'",
            params![
                runtime.op_id,
                runtime.task,
                runtime.rev,
                runtime.r#gen,
                runtime.attempt_id
            ],
            |row| {
                Ok(TaskSourceIntent {
                    scope_json: row.get(0)?,
                    source_state: row.get(1)?,
                    source_cursor: row.get(2)?,
                    source_last_batch_id: row.get(3)?,
                    source_last_batch_digest: row.get(4)?,
                    source_last_batch_first_seq: row.get(5)?,
                    source_last_batch_last_seq: row.get(6)?,
                })
            },
        )
        .optional()
        .map_err(sql_error!())?
        .filter(|intent: &TaskSourceIntent| intent.scope_json == scope_json)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                "Task runtime start intent was not found for its frozen scope",
            )
        })
}

struct RetainedTaskEvent {
    seq: i64,
    kind: String,
    cursor: Option<String>,
    digest: Option<Vec<u8>>,
    rev: i64,
}

fn replay_task_batch(
    connection: &Connection,
    runtime: &core::CommandScope,
    scope: &core::CommandScope,
    cursor: Option<&str>,
    events: &[NativeEvent],
    payload_digests: &[Vec<u8>],
    refused: &[usize],
) -> Result<Option<BatchAck>> {
    let mut lookup = db!(connection.prepare_cached(
        "SELECT seq,kind,cursor,payload_digest,task_rev FROM events
         WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3
           AND runtime_id=?4 AND native_id=?5"
    ));
    let mut first_seq = i64::MAX;
    let mut last_seq = i64::MIN;
    let mut last_cursor = None;
    for (index, event) in events.iter().enumerate() {
        let retained = db!(lookup
            .query_row(
                params![
                    runtime.task,
                    runtime.r#gen,
                    runtime.attempt_id,
                    runtime.op_id,
                    event.native_id,
                ],
                |row| Ok(RetainedTaskEvent {
                    seq: row.get(0)?,
                    kind: row.get(1)?,
                    cursor: row.get(2)?,
                    digest: row.get(3)?,
                    rev: row.get(4)?,
                }),
            )
            .optional());
        let Some(retained) = retained else {
            // Older journals can contain progress interleaved with facts.
            // Preserve positive receipts when their original rows still exist.
            if core::TaskSourceBatch::is_progress_kind(&event.kind) {
                continue;
            }
            return Ok(None);
        };
        if retained.kind != event.kind
            || retained.rev != scope.rev
            || retained.digest.as_deref() != Some(payload_digests[index].as_slice())
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task native id was reused with different content or scope",
            ));
        }
        last_cursor = retained.cursor;
        first_seq = first_seq.min(retained.seq);
        last_seq = last_seq.max(retained.seq);
    }
    if events.is_empty() {
        return Ok(None);
    }
    if last_seq == i64::MIN {
        // A progress-only frame has no Store position and moves no checkpoint.
        first_seq = 0;
        last_seq = 0;
    } else if last_cursor.as_deref() != cursor {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task native batch cursor does not match its retained event",
        ));
    }
    Ok(Some(BatchAck {
        first_seq,
        last_seq,
        cursor: cursor.map(ToOwned::to_owned),
        dropped_unclassified: 0,
        refused_native_fields: refused.to_owned(),
        permission_refusal: None,
        native_wake_cancel: None,
    }))
}

fn is_workflow_child(event: &NativeEvent) -> bool {
    event.kind == core::NATIVE_WARNING_EVENT && event.data["code"] == core::MUSE_WORKFLOW_CHILD_CODE
}

fn workflow_child_parent(event: &NativeEvent) -> Option<(String, String)> {
    let observation = serde_json::from_str(event.data["message"].as_str()?).ok()?;
    let (session, turn) = core::workflow_child_parent(&observation).ok()?;
    core::NativeWarning::validate_data(&event.data, Some(session)).ok()?;
    Some((session.to_owned(), turn.to_owned()))
}

fn unclassified_workflow_child(data: &mut Value) {
    data["code"] = json!("muse_workflow_child_unclassified");
    data["message"] = json!("Muse workflow child has no proven parent under this Runtime scope");
}

// Decode usage and workflow payloads before the writer wait. Only a fresh
// fact needs its parent checked, so defer any decode error until after replay.
enum TaskEventParent {
    None,
    Terminal(String),
    Child {
        session: Option<String>,
        turn: String,
    },
    Unclassified,
}

fn task_event_parent(event: &NativeEvent) -> Result<TaskEventParent> {
    if event.kind == "turn.usage" {
        let (turn_id, _) = late_turn_usage(event)?;
        return Ok(TaskEventParent::Terminal(turn_id.to_owned()));
    }
    if event.kind == "turn.native_child_usage" {
        let child = task_attempts::native_child_usage_turn(&event.data)?;
        return Ok(TaskEventParent::Child {
            session: None,
            turn: child.parent_turn_id,
        });
    }
    if is_workflow_child(event) {
        return Ok(match workflow_child_parent(event) {
            Some((session, turn)) => TaskEventParent::Child {
                session: Some(session),
                turn,
            },
            None => TaskEventParent::Unclassified,
        });
    }
    Ok(TaskEventParent::None)
}

fn is_late_task_fact(event: &NativeEvent) -> bool {
    matches!(
        event.kind.as_str(),
        "turn.started" | "turn.completed" | "turn.usage" | "turn.native_child_usage"
    ) || is_workflow_child(event)
        || (event.kind == "turn.notice"
            && matches!(
                event.data["code"].as_str(),
                Some(
                    "runtime_deadline"
                        | "task_shutdown_interrupt"
                        | "task_turn_control_receipt"
                        | "task_correction_receipt"
                )
            ))
}

fn task_batch_ack(
    intent: &TaskSourceIntent,
    cursor: Option<String>,
    refused_native_fields: Vec<usize>,
) -> Result<BatchAck> {
    Ok(BatchAck {
        first_seq: intent.source_last_batch_first_seq.ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Task source batch receipt is missing its first sequence",
            )
            .with_where("store.source_batch.receipt")
        })?,
        last_seq: intent.source_last_batch_last_seq.ok_or_else(|| {
            Error::new(
                ErrorCode::Unknown,
                "Task source batch receipt is missing its last sequence",
            )
            .with_where("store.source_batch.receipt")
        })?,
        cursor,
        dropped_unclassified: 0,
        refused_native_fields,
        permission_refusal: None,
        native_wake_cancel: None,
    })
}

#[cfg(test)]
#[test]
fn retained_task_ack_replays_only_the_same_native_fact() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE task_runtime_intents(
           op_id TEXT,task_id TEXT,rev INTEGER,gen INTEGER,attempt_id TEXT,kind TEXT,
           scope_json TEXT,source_state TEXT,source_cursor TEXT,source_last_batch_id TEXT,
           source_last_batch_digest BLOB,source_last_batch_first_seq INTEGER,
           source_last_batch_last_seq INTEGER);
         CREATE TABLE events(seq INTEGER,task_id TEXT,task_gen INTEGER,attempt_id TEXT,
           runtime_id TEXT,native_id TEXT,kind TEXT,cursor TEXT,payload_digest BLOB,
           task_rev INTEGER);",
    )
    .unwrap();
    let runtime = core::CommandScope {
        op_id: ulid::Ulid::generate().to_string(),
        task: ulid::Ulid::generate().to_string(),
        rev: 1,
        r#gen: 1,
        attempt_id: ulid::Ulid::generate().to_string(),
    };
    let batch = core::TaskSourceBatch {
        scope: runtime.clone(),
        batch_id: ulid::Ulid::generate().to_string(),
        events: vec![NativeEvent {
            kind: "turn.completed".into(),
            native_id: "fixture-event".into(),
            data: json!({"turn_id":"fixture-turn","outcome":"success"}),
            ts: None,
        }],
        cursor: Some("fixture-cursor".into()),
    };
    let frozen = PreparedTaskSourceBatch::new(&runtime, batch.clone(), &[]).unwrap();
    assert!(!frozen.progress_only());
    db.execute(
        "INSERT INTO task_runtime_intents VALUES(?1,?2,1,1,?3,'start',?4,'open',
           ?5,?6,?7,41,41)",
        params![
            runtime.op_id,
            runtime.task,
            runtime.attempt_id,
            encode_json(&runtime).unwrap(),
            batch.cursor,
            batch.batch_id,
            frozen.batch_digest,
        ],
    )
    .unwrap();
    db.execute(
        "INSERT INTO events VALUES(41,?1,1,?2,?3,'fixture-event','turn.completed',?4,?5,1)",
        params![
            runtime.task,
            runtime.attempt_id,
            runtime.op_id,
            batch.cursor,
            frozen.event_payload_digests[0],
        ],
    )
    .unwrap();

    let ack = frozen.replay(&db).unwrap().unwrap();
    assert_eq!((ack.first_seq, ack.last_seq, ack.cursor), (41, 41, batch.cursor.clone()));

    // When a later batch owns the current receipt, replay still finds the
    // original event under the same runtime, native ID, digest and cursor.
    db.execute(
        "UPDATE task_runtime_intents SET source_last_batch_id='later'",
        [],
    )
    .unwrap();
    let ack = frozen.replay(&db).unwrap().unwrap();
    assert_eq!((ack.first_seq, ack.last_seq, ack.cursor), (41, 41, batch.cursor.clone()));

    let mut changed = batch.clone();
    changed.events[0].data["outcome"] = json!("failure");
    let changed = PreparedTaskSourceBatch::new(&runtime, changed, &[]).unwrap();
    assert!(matches!(changed.replay(&db), Err(error) if error.code == ErrorCode::SourceIntegrity));

    let mut foreign = runtime.clone();
    foreign.op_id = ulid::Ulid::generate().to_string();
    let mut foreign_batch = batch;
    foreign_batch.scope = foreign.clone();
    let foreign = PreparedTaskSourceBatch::new(&foreign, foreign_batch, &[]).unwrap();
    assert!(matches!(foreign.replay(&db), Err(error) if error.code == ErrorCode::NotFound));
    assert_eq!(db.query_row("SELECT count(*) FROM events", [], |row| row.get::<_, i64>(0)).unwrap(), 1);
}

fn prepare_task_source(
    runtime: &core::CommandScope,
    batch: core::TaskSourceBatch,
    exact_secrets: &[String],
) -> Result<(core::CommandScope, PreparedSourceBatch)> {
    let prepared = PreparedSourceBatch::new(
        SourceBatch {
            batch_id: batch.batch_id,
            agent_id: runtime.task.clone(),
            generation: runtime.r#gen,
            source: TASK_RUNTIME_SOURCE.to_owned(),
            events: batch.events,
            cursor: batch.cursor,
        },
        exact_secrets,
    )?;
    Ok((batch.scope, prepared))
}

/// Bind sanitized facts and their replay digests to the authenticated runtime.
/// The transaction still checks source ownership and current turn authority.
pub struct PreparedTaskSourceBatch<'a> {
    runtime: &'a core::CommandScope,
    scope: core::CommandScope,
    batch: SourceBatch,
    refused: Vec<usize>,
    batch_digest: Vec<u8>,
    event_payload_digests: Vec<Vec<u8>>,
    parents: Vec<Result<TaskEventParent>>,
}

impl<'a> PreparedTaskSourceBatch<'a> {
    pub fn progress_only(&self) -> bool {
        self.batch
            .events
            .iter()
            .all(|event| core::TaskSourceBatch::is_progress_kind(&event.kind))
    }

    fn replay(&self, conn: &Connection) -> Result<Option<BatchAck>> {
        let intent = task_start_intent(conn, self.runtime)?;
        if intent.source_state != "open" {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task source was not opened before native facts",
            ));
        }
        task_attempts::require_task_source_scope_on(conn, self.runtime, &self.scope)?;
        if intent.source_last_batch_id.as_deref() == Some(self.batch.batch_id.as_str()) {
            if intent.source_cursor != self.batch.cursor
                || intent.source_last_batch_digest.as_deref() != Some(self.batch_digest.as_slice())
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task batch id was reused with different content or cursor",
                ));
            }
            return task_batch_ack(&intent, self.batch.cursor.clone(), self.refused.clone())
                .map(Some);
        }
        replay_task_batch(
            conn,
            self.runtime,
            &self.scope,
            self.batch.cursor.as_deref(),
            &self.batch.events,
            &self.event_payload_digests,
            &self.refused,
        )
    }

    pub fn new(
        runtime: &'a core::CommandScope,
        batch: core::TaskSourceBatch,
        exact_secrets: &[String],
    ) -> Result<Self> {
        runtime.validate()?;
        batch.scope.validate()?;
        if batch.scope.task != runtime.task
            || batch.scope.r#gen != runtime.r#gen
            || batch.scope.attempt_id != runtime.attempt_id
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Task source batch does not match its runtime scope",
            ));
        }
        require_nonempty(&batch.batch_id, "batch_id")?;
        if batch.events.is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Task native batch must contain an event",
            ));
        }
        if batch.events.len() > MAX_PAGE_ENTRIES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Task native batch exceeds 1,000 events",
            ));
        }

        // Reuse the source boundary's redaction and refusal rules. Task has no
        // Agent id, so its id is only a bounded preparation binding.
        let (scope, prepared) = prepare_task_source(runtime, batch, exact_secrets)?;
        let PreparedSourceBatch { batch, refused, .. } = prepared;
        if encode_json(&batch)?.len() > core::limits::MAX_SOURCE_BATCH_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Task native batch exceeds 900 KiB",
            ));
        }
        let events = &batch.events;
        let mut ids = HashSet::with_capacity(events.len());
        for (index, event) in events.iter().enumerate() {
            if refused.binary_search(&index).is_ok() {
                continue;
            }
            require_nonempty(&event.kind, "event kind")?;
            require_nonempty(&event.native_id, "native_id")?;
            if !ids.insert(event.native_id.as_str()) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task native id occurs more than once in the batch",
                ));
            }
            if encode_json(&event.data)?.len() > MAX_EVENT_BYTES {
                return Err(Error::new(
                    ErrorCode::FrameTooLarge,
                    format!("event {} data exceeds 64 KiB", event.native_id),
                ));
            }
        }
        // Move each semantic value from the per-event digest input into the
        // ordered batch input, including refused positions in both digests.
        let mut event_payload = json!({"scope": scope});
        let mut event_payload_digests = Vec::with_capacity(events.len());
        let mut semantic = Vec::with_capacity(events.len());
        for event in events {
            event_payload["event"] = event.semantic_value();
            event_payload_digests.push(canonical::digest(&event_payload)?);
            semantic.push(event_payload["event"].take());
        }
        let mut batch_payload = json!({"scope": scope});
        batch_payload["events"] = Value::Array(semantic);
        let parents = events.iter().map(task_event_parent).collect();
        Ok(Self {
            runtime,
            scope,
            batch,
            refused,
            batch_digest: canonical::digest(&batch_payload)?,
            event_payload_digests,
            parents,
        })
    }
}

impl Store {
    /// Read an exact committed ACK without letting backup recovery admit new facts.
    pub fn restore_agent_source_ack(
        &self,
        prepared: &PreparedSourceBatch,
        native_producer: Option<(&str, i64)>,
    ) -> Result<Option<BatchAck>> {
        let batch = prepared.as_batch();
        if let Some(producer) = native_producer {
            native_children::require_retained_grant(
                &self.connection,
                producer,
                (&batch.agent_id, batch.generation),
                &batch.source,
            )?;
        }
        let agent = parse_agent_id(&batch.agent_id)?;
        if let Some(source) =
            load_source_state(&self.connection, agent, batch.generation, &batch.source)?
            && source.last_batch_id.as_deref() == Some(&batch.batch_id)
        {
            let digest = batch.semantic_digest().map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "invalid Agent journal batch digest",
                )
            })?;
            let (Some(first_seq), Some(last_seq)) =
                (source.last_batch_first_seq, source.last_batch_last_seq)
            else {
                return Ok(None);
            };
            if source.cursor != batch.cursor
                || source.last_batch_digest.as_deref() != Some(digest.as_slice())
            {
                return Ok(None);
            }
            return Ok(Some(BatchAck {
                first_seq,
                last_seq,
                cursor: batch.cursor.clone(),
                dropped_unclassified: 0,
                refused_native_fields: prepared.refused.clone(),
                permission_refusal: None,
                native_wake_cancel: None,
            }));
        }
        let mut first = None;
        let mut last = None;
        let mut lookup = self
            .connection
            .prepare_cached(
                "SELECT seq, payload_digest, cursor FROM events
             WHERE agent=?1 AND generation=?2 AND source=?3 AND native_id=?4",
            )
            .map_err(sql_error!())?;
        for (index, event) in batch.events.iter().enumerate() {
            if prepared.refused.binary_search(&index).is_ok() {
                return Ok(None);
            }
            let retained: Option<(i64, Option<Vec<u8>>, Option<String>)> = lookup
                .query_row(
                    params![agent, batch.generation, batch.source, event.native_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(sql_error!())?;
            let Some((seq, digest, cursor)) = retained else {
                return Ok(None);
            };
            if digest.as_deref() != Some(canonical::digest(&event.semantic_value())?.as_slice())
                || index + 1 == batch.events.len() && cursor != batch.cursor
                || last.is_some_and(|previous| seq <= previous)
            {
                return Ok(None);
            }
            first.get_or_insert(seq);
            last = Some(seq);
        }
        Ok(first.zip(last).map(|(first_seq, last_seq)| BatchAck {
            first_seq,
            last_seq,
            cursor: batch.cursor.clone(),
            dropped_unclassified: 0,
            refused_native_fields: Vec::new(),
            permission_refusal: None,
            native_wake_cancel: None,
        }))
    }

    pub fn restore_task_source_ack(
        &self,
        runtime: &core::CommandScope,
        batch: core::TaskSourceBatch,
    ) -> Result<Option<BatchAck>> {
        if runtime.execution_scope() != batch.scope.execution_scope() {
            return Ok(None);
        }
        let (scope, prepared) = prepare_task_source(runtime, batch, &[])?;
        let intent = task_start_intent(&self.connection, runtime)?;
        task_attempts::require_task_source_scope_on(&self.connection, runtime, &scope)?;
        let batch = prepared.as_batch();
        let semantic: Vec<_> = batch
            .events
            .iter()
            .map(NativeEvent::semantic_value)
            .collect();
        let digest = canonical::digest(&json!({"scope": scope, "events": semantic}))?;
        if intent.source_last_batch_id.as_deref() == Some(&batch.batch_id) {
            if intent.source_cursor != batch.cursor
                || intent.source_last_batch_digest.as_deref() != Some(digest.as_slice())
            {
                return Ok(None);
            }
            return task_batch_ack(&intent, batch.cursor.clone(), prepared.refused.clone())
                .map(Some);
        }
        let event_payload_digests = semantic
            .iter()
            .map(|event| canonical::digest(&json!({"scope": scope, "event": event})))
            .collect::<Result<Vec<_>>>()?;
        replay_task_batch(
            &self.connection,
            runtime,
            &scope,
            batch.cursor.as_deref(),
            &batch.events,
            &event_payload_digests,
            &prepared.refused,
        )
    }

    /// Read one retained Task source fact by its native id under the exact
    /// proven start scope, without admitting new facts. Restore uses the
    /// notices retained before deadline and shutdown interrupts.
    pub fn restore_task_source_fact(
        &self,
        runtime: &core::CommandScope,
        native_id: &str,
    ) -> Result<Option<(String, i64, Value)>> {
        let retained: Option<(String, i64, String)> = db!(self
            .connection
            .query_row(
                "SELECT kind,task_rev,data FROM events
                 WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3
                   AND runtime_id=?4 AND native_id=?5",
                params![
                    runtime.task,
                    runtime.r#gen,
                    runtime.attempt_id,
                    runtime.op_id,
                    native_id,
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional());
        retained
            .map(|(kind, rev, data)| Ok((kind, rev, decode_json(&data)?)))
            .transpose()
    }

    /// Commit native facts from an authenticated Task runtime. Only source
    /// receipt state and immutable Event rows are changed here. Task reducer
    /// transitions remain owned by task_attempts and its callers.
    pub fn put_task_batch(
        &mut self,
        runtime: &core::CommandScope,
        batch: core::TaskSourceBatch,
        exact_secrets: &[String],
        now: i64,
    ) -> Result<Change<BatchAck>> {
        self.put_task_batch_with_turn_capture(runtime, batch, exact_secrets, now, None)
    }

    /// Commit an authenticated Task source batch, optionally carrying the
    /// bounded F-component captured at the live turn boundary.  Journal replay
    /// deliberately uses the wrapper above with no capture and never probes
    /// the worktree after the fact.
    pub fn put_task_batch_with_turn_capture(
        &mut self,
        runtime: &core::CommandScope,
        batch: core::TaskSourceBatch,
        exact_secrets: &[String],
        now: i64,
        turn_capture: Option<task_attempts::TaskTurnCapture>,
    ) -> Result<Change<BatchAck>> {
        let prepared = PreparedTaskSourceBatch::new(runtime, batch, exact_secrets)?;
        self.put_prepared_task_batch(prepared, now, turn_capture)
    }

    /// An attached older Runtime may still offer a journaled progress frame.
    /// Verify the original binding and any retained IDs on the reader only.
    pub fn task_progress_ack(
        &self,
        prepared: &PreparedTaskSourceBatch<'_>,
    ) -> Result<Change<BatchAck>> {
        prepared
            .replay(&self.connection)?
            .map(Change::without_events)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task frame requires a durable receipt",
                )
            })
    }

    /// Commit a batch whose redaction, bounds, and digests were prepared
    /// before acquiring the Store writer.
    pub fn put_prepared_task_batch(
        &mut self,
        prepared: PreparedTaskSourceBatch<'_>,
        now: i64,
        turn_capture: Option<task_attempts::TaskTurnCapture>,
    ) -> Result<Change<BatchAck>> {
        if now < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid native fact timestamp",
            ));
        }
        if prepared.progress_only() {
            return self.task_progress_ack(&prepared);
        }
        self.ensure_writer_healthy()?;
        let result = self
            .put_task_batch_inner(prepared, now, turn_capture.as_ref())
            .map_err(source_batch_error);
        self.fault_on_persistence_error(&result);
        result
    }

    fn put_task_batch_inner(
        &mut self,
        prepared: PreparedTaskSourceBatch<'_>,
        now: i64,
        turn_capture: Option<&task_attempts::TaskTurnCapture>,
    ) -> Result<Change<BatchAck>> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if let Some(ack) = prepared.replay(&tx)? {
            commit_transaction(tx, &self.write_faulted)?;
            return Ok(Change::without_events(ack));
        }
        let PreparedTaskSourceBatch {
            runtime,
            scope,
            batch,
            refused,
            batch_digest,
            event_payload_digests,
            parents,
        } = prepared;
        let current = match super::task_attempts::require_current_task_scope_on(&tx, &scope) {
            Ok(()) => {
                super::task_attempts::task_source_runtime_on(&tx, &scope)?.as_ref() == Some(runtime)
            }
            Err(error)
                if matches!(
                    error.code,
                    ErrorCode::StaleRevision | ErrorCode::StaleGeneration
                ) =>
            {
                false
            }
            Err(error) => return Err(error),
        };

        let stale = !current;
        let last_fact = batch
            .events
            .iter()
            .rposition(|event| !core::TaskSourceBatch::is_progress_kind(&event.kind));
        let mut committed = Vec::with_capacity(batch.events.len());
        let mut observation_events = Vec::new();
        for (index, (mut event, parent)) in batch.events.into_iter().zip(parents).enumerate() {
            if core::TaskSourceBatch::is_progress_kind(&event.kind) {
                continue;
            }
            let accepted = refused.binary_search(&index).is_err();
            if accepted && stale && !is_late_task_fact(&event) {
                continue;
            }
            if event.kind == "turn.notice" && event.data["code"] == "task_turn_control_receipt" {
                task_attempts::validate_turn_control_fact(
                    &tx,
                    runtime,
                    &scope,
                    &event,
                    current,
                    accepted.then_some(now),
                )?;
            }
            if event.kind == "turn.notice"
                && event.data["code"] == "task_correction_receipt"
                && accepted
            {
                observation_events.extend(task_attempts::settle_task_input_corrections(
                    &tx, runtime, &scope, &event, now,
                )?);
            }
            let parent = parent?;
            if let TaskEventParent::Terminal(turn_id) = &parent {
                let terminal: bool = db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM events WHERE task_id=?1 AND task_gen=?2
                       AND attempt_id=?3 AND runtime_id=?4 AND task_rev=?5 AND native_id IS NOT NULL
                        AND source='runtime' AND family='turn' AND kind='turn.completed'
                       AND json_extract(data,'$.scope.op_id')=?6 AND json_extract(data,'$.turn_id')=?7)",
                    params![scope.task,scope.r#gen,scope.attempt_id,runtime.op_id,scope.rev,scope.op_id,turn_id],
                    |row| row.get(0)
                ));
                if !terminal {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task usage report has no terminal turn under the original Runtime scope",
                    ));
                }
            }
            if let TaskEventParent::Child { session, turn } = parent {
                let found: bool = db!(tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM events WHERE task_id=?1 AND task_gen=?2
                         AND attempt_id=?3 AND runtime_id=?4 AND task_rev=?5 AND native_id IS NOT NULL
                         AND source='runtime' AND family='turn' AND kind IN ('turn.started','turn.completed')
                         AND json_extract(data,'$.scope.op_id')=?6 AND json_extract(data,'$.turn_id')=?7)
                     AND (?8 IS NULL OR EXISTS(SELECT 1 FROM task_attempt_custody
                       WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND native_ref=?8))",
                        params![scope.task,scope.r#gen,scope.attempt_id,runtime.op_id,scope.rev,scope.op_id,turn,session],
                        |row| row.get(0)
                ));
                if !found {
                    if session.is_none() {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Native child fact has no parent turn under the original Runtime scope",
                        ));
                    }
                    // Retain an advisory receipt for the original payload.
                    // A missing parent must not stall later Runtime facts.
                    unclassified_workflow_child(&mut event.data);
                }
            } else if matches!(parent, TaskEventParent::Unclassified) {
                unclassified_workflow_child(&mut event.data);
            }
            let family = if !accepted {
                "source"
            } else if event.kind == "turn.native_child_usage" {
                "turn"
            } else {
                family_for_kind(&event.kind)?
            };
            let cursor = (Some(index) == last_fact)
                .then_some(batch.cursor.as_deref())
                .flatten();
            if stale
                && event.kind == "turn.completed"
                && let Some(fields) = event.data.as_object_mut()
            {
                fields.remove("task_hook_diagnostics");
            }
            let stored = insert_task_native_event(
                &tx,
                EventInsert {
                    ts: event.ts.unwrap_or(now),
                    kind: &event.kind,
                    family: Some(family),
                    agent: None,
                    generation: Some(runtime.r#gen),
                    source: TASK_RUNTIME_SOURCE,
                    native_id: Some(&event.native_id),
                    cursor,
                    payload_digest: Some(&event_payload_digests[index]),
                    subject: None,
                    cause: None,
                    data: event.data,
                },
                &scope,
                &runtime.op_id,
                !stale,
            )?;
            if event.kind == "turn.completed" {
                if let Some(turn_id) = stored.data["turn_id"].as_str() {
                    if scope == *runtime
                        && !turn_id.trim().is_empty()
                        && matches!(
                            stored.data["outcome"].as_str(),
                            Some("success" | "failure" | "interrupted")
                        )
                        && accepted
                    {
                        observation_events.extend(native_operation::settle_first_terminal(
                            &tx, runtime, turn_id, now,
                        )?);
                    }
                    coordination::sync_owner_wait_tx(
                        &tx,
                        &turn_recovery::task_stall_subject(&runtime.op_id, turn_id),
                        None,
                        now,
                    )?;
                }
                observation_events.extend(super::task_attempts::record_task_turn_observation_tx(
                    &tx,
                    runtime,
                    &scope,
                    &stored,
                    turn_capture,
                    now,
                )?);
            }
            committed.push(stored);
        }
        let first_seq = committed.first().map_or(0, |event| event.seq);
        let last_seq = committed.last().map_or(0, |event| event.seq);
        let mut budget_events = Vec::new();
        for event in &committed {
            budget_events.extend(super::task_attempts::settle_task_budget_receipt_tx(
                &tx, &scope, event, now,
            )?);
        }
        committed.extend(budget_events);
        let ack = BatchAck {
            first_seq,
            last_seq,
            cursor: batch.cursor,
            dropped_unclassified: 0,
            refused_native_fields: refused,
            permission_refusal: None,
            native_wake_cancel: None,
        };
        super::task_attempts::record_task_source_cursor_tx(
            &tx,
            runtime,
            &ack,
            &batch.batch_id,
            &batch_digest,
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        committed.extend(observation_events);
        committed.sort_by_key(|event| event.seq);
        Ok(Change {
            value: ack,
            events: committed,
        })
    }

    /// Project the current stream gate without changing native turn state.
    pub fn agent_input_state(&self, agent: &Agent) -> Result<AgentState> {
        self.input_state(
            agent.state,
            &agent.harness,
            parse_agent_id(&agent.id)?,
            agent.generation,
        )
    }

    pub(super) fn input_state(
        &self,
        state: AgentState,
        harness: &str,
        agent: i64,
        generation: i64,
    ) -> Result<AgentState> {
        let stream_refused = stream_input_refusal(&self.connection, agent, generation)?.is_some();
        Ok(core::liveness::input_state(
            state,
            core::api::HarnessCapabilities::of(harness).stream_failure_closes_input,
            stream_refused,
        ))
    }
    /// Validate an exact stream sample. Active-turn samples remain in the
    /// Monitor cache; only an idle sample can refresh the retained projection.
    pub fn put_session_usage_sample(
        &mut self,
        agent: &str,
        generation: i64,
        turn_id: Option<&str>,
        mut usage: core::SessionUsage,
        now: i64,
    ) -> Result<core::SessionUsage> {
        self.ensure_committed_reads()?;
        if generation < 1 || now < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid session usage sample binding",
            ));
        }
        usage.validate()?;
        usage.retain_valid_context();
        usage.observed_at.get_or_insert(now);
        let agent_num = parse_agent_id(agent)?;
        let previous = load_agent_by_num(&self.connection, agent_num)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "session usage Agent was not found"))?;
        if previous.generation != generation || previous.is_terminal() {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "session usage generation is not live",
            ));
        }
        if previous.active_turn.as_deref() != turn_id {
            return Err(Error::new(
                ErrorCode::StaleTurn,
                "session usage sample does not match the active turn",
            ));
        }
        let stream_owns_session: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(
                SELECT 1 FROM source_state s
                JOIN source_owners o ON o.agent = s.agent AND o.generation = s.generation
                WHERE s.agent = ?1 AND s.generation = ?2 AND s.source = 'stream'
                  AND s.state = 'open' AND o.family = 'session' AND o.source = 'stream'
             )",
                params![agent_num, generation],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if !stream_owns_session {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "session usage sample has no open stream binding",
            ));
        }
        if turn_id.is_some() {
            return Ok(usage);
        }

        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let (snapshot, _) = native_events::persist_session_usage_snapshot(
                &tx, agent_num, generation, now, &usage, &previous,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            decode_session_usage(&snapshot, &previous.harness)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn latest_stream_gap(&self, agent: &str, generation: i64) -> Result<Option<Event>> {
        let agent_num = parse_agent_id(agent)?;
        self.connection
            .query_row(
                "SELECT e.seq, e.ts, e.kind, e.agent, e.generation, e.source, e.native_id,
                        e.data, e.subject, e.cause
                 FROM source_state s JOIN events e ON e.seq = s.gap_seq
                 WHERE s.agent = ?1 AND s.generation = ?2 AND s.source = 'stream'
                   AND e.agent = s.agent AND e.generation = s.generation AND e.kind = 'source.gap'",
                params![agent_num, generation],
                event_record_from_row,
            )
            .optional()
            .map_err(sql_error!())?
            .map(event_from_record)
            .transpose()
    }

    /// Safe diagnostic source views; controlled plugin acknowledgements retain
    /// their separate current-generation authorization in read_source_state.
    pub fn list_source_states(&self, agent: &str, generation: i64) -> Result<Vec<Value>> {
        let agent_num = parse_agent_id(agent)?;
        let current = self
            .load_snapshot_agent(agent_num)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "source-state Agent was not found"))?;
        let pending = generation > current.generation;
        if generation < 0
            || pending
                && workspace::load_workspace(&self.connection, agent_num)?
                    .is_none_or(|workspace| workspace.target_generation != generation)
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "source-state generation is neither retained nor the exact preparation target",
            ));
        }
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT source FROM source_state WHERE agent = ?1 AND generation = ?2
             AND (?3 = 0 OR source = 'workspace_process') ORDER BY source LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![agent_num, generation, pending, MAX_PAGE_ENTRIES as i64 + 1],
                |row| row.get::<_, String>(0),
            )
            .map_err(sql_error!())?;
        let names = rows
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        if names.len() > MAX_PAGE_ENTRIES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "source-state view exceeds row bound",
            ));
        }
        let mut views = Vec::with_capacity(names.len());
        let diagnostic_counts = if generation == current.generation {
            load_native_diagnostic_counts(&self.connection, &current)?
        } else {
            None
        };
        for source in names {
            let state = load_source_state(&self.connection, agent_num, generation, &source)?
                .ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "source state disappeared")
                })?;
            let mut owners = self
                .connection
                .prepare_cached(
                    "SELECT family, mechanism FROM source_owners
                 WHERE agent = ?1 AND generation = ?2 AND source = ?3 ORDER BY family LIMIT ?4",
                )
                .map_err(sql_error!())?;
            let rows = owners
                .query_map(
                    params![agent_num, generation, source, MAX_PAGE_ENTRIES as i64 + 1],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .map_err(sql_error!())?;
            let owners = rows
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(sql_error!())?;
            if owners.len() > MAX_PAGE_ENTRIES {
                return Err(Error::new(
                    ErrorCode::FrameTooLarge,
                    "source owner view exceeds row bound",
                ));
            }
            let families: Vec<&str> = owners.iter().map(|(family, _)| family.as_str()).collect();
            let owners: Vec<Value> = owners.iter().map(|(family, mechanism)|
                json!({"family": family, "source": source, "mechanism": mechanism})).collect();
            views.push(json!({
                "agent_id": agent, "generation": generation, "source": source,
                "families": families, "owners": owners, "state": state.state, "health": state.health,
                "cursor": state.cursor, "last_store_seq": state.last_store_seq,
                "last_batch_id": state.last_batch_id, "last_batch_first_seq": state.last_batch_first_seq,
                "last_batch_last_seq": state.last_batch_last_seq,
                "gap_id": state.gap_id, "gap_from": state.gap_from, "gap_to": state.gap_to, "gap_seq": state.gap_seq,
                "native_diagnostics": if matches!(source.as_str(), "stream" | "observe" | "transcript") {
                    diagnostic_counts.as_ref()
                } else { None },
            }));
        }
        if encode_json(&views)?.len() > MAX_PAGE_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "source-state view exceeds byte bound",
            ));
        }
        Ok(views)
    }

    /// Read the bounded source projection and its latest durable acknowledgements.
    pub fn read_source_state(
        &self,
        agent: &str,
        generation: i64,
        source: &str,
    ) -> Result<serde_json::Value> {
        require_nonempty(source, "source")?;
        let agent_num = parse_agent_id(agent)?;
        let current_generation = load_agent_record(&self.connection, agent_num)?
            .map(|record| record.generation)
            .ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {agent} was not found"))
            })?;
        if current_generation != generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                format!("Agent {agent} is at generation {current_generation}"),
            ));
        }
        self.source_state_view(agent, agent_num, generation, source)
    }

    /// A resume that never spawned leaves the native session on its predecessor.
    /// Walk only exact, definitively unspawned resume commands to find its stream.
    pub fn read_resume_stream(&self, agent: &Agent) -> Result<(i64, Value)> {
        let agent_num = parse_agent_id(&agent.id)?;
        let mut generation = agent.generation;
        let mut refused = self
            .connection
            .prepare_cached(
                "SELECT EXISTS (
                    SELECT 1 FROM commands c
                    WHERE c.target = ?1 AND c.generation = ?2 AND c.verb = 'resume'
                      AND c.state = 'failed' AND json_extract(c.outcome, '$.unspawned_start') = 1
                      AND EXISTS (
                          SELECT 1 FROM events e
                          WHERE e.agent = c.target AND e.generation = c.generation
                            AND e.kind = 'agent.starting' AND e.source = 'daemon'
                            AND json_extract(e.data, '$.command_id') = c.id))",
            )
            .map_err(sql_error!())?;
        while generation > 1
            && refused
                .query_row(params![agent_num, generation], |row| row.get::<_, bool>(0))
                .map_err(sql_error!())?
        {
            generation -= 1;
        }
        let source = self.source_state_view(&agent.id, agent_num, generation, "stream")?;
        Ok((generation, source))
    }

    fn source_state_view(
        &self,
        agent: &str,
        agent_num: i64,
        generation: i64,
        source: &str,
    ) -> Result<Value> {
        let state = load_source_state(&self.connection, agent_num, generation, source)?
            .ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "source has no committed state")
            })?;
        let diagnostic_counts = match self.load_snapshot_agent(agent_num)? {
            Some(agent) => load_native_diagnostic_counts(&self.connection, &agent)?,
            None => None,
        };
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT family FROM source_owners
                 WHERE agent = ?1 AND generation = ?2 AND source = ?3
                 ORDER BY family LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![agent_num, generation, source, MAX_NATIVE_FAMILIES],
                |row| row.get::<_, String>(0),
            )
            .map_err(sql_error!())?;
        let mut families = Vec::new();
        for row in rows {
            families.push(row.map_err(sql_error!())?);
        }
        let state = json!({
            "agent_id": agent,
            "generation": generation,
            "source": source,
            "families": families,
            "state": state.state,
            "health": state.health,
            "cursor": state.cursor,
            "last_store_seq": state.last_store_seq,
            "last_batch_id": state.last_batch_id,
            "last_batch_digest": state.last_batch_digest,
            "last_batch_first_seq": state.last_batch_first_seq,
            "last_batch_last_seq": state.last_batch_last_seq,
            "gap_id": state.gap_id,
            "gap_digest": state.gap_digest,
            "gap_from": state.gap_from,
            "gap_to": state.gap_to,
            "gap_seq": state.gap_seq,
            "last_handoff_digest": state.last_handoff_digest,
            "last_handoff": state.last_handoff.as_deref().map(decode_json).transpose()?,
            "owners": source_handoff::owner_bindings(&self.connection, agent_num, generation)?,
            "observer_ready": false,
            "native_diagnostics": diagnostic_counts,
        });
        if encode_json(&state)?.len() > MAX_PAGE_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "source state exceeds 900 KiB",
            ));
        }
        Ok(state)
    }

    /// Commit one source-loss boundary and its retained acknowledgement.
    pub fn record_source_gap(&mut self, gap: SourceGap, now: i64) -> Result<Change<SourceGapAck>> {
        self.ensure_writer_healthy()?;
        let result = self.record_source_gap_inner(gap, None, false, false, now);
        self.fault_on_persistence_error(&result);
        result
    }

    /// Commit a gap from the controlled adapter and close input when it has
    /// lost its full control stream and no continuation was proved.
    pub fn record_controlled_source_gap(
        &mut self,
        gap: SourceGap,
        can_continue: bool,
        now: i64,
    ) -> Result<Change<SourceGapAck>> {
        self.ensure_writer_healthy()?;
        let full_control_gap = !can_continue
            && ["session", "turn", "message", "tool", "request"]
                .iter()
                .all(|family| gap.families.iter().any(|name| name == family));
        let result = self.record_source_gap_inner(gap, None, false, full_control_gap, now);
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn record_native_child_source_gap(
        &mut self,
        producer: &str,
        producer_generation: i64,
        gap: SourceGap,
        now: i64,
    ) -> Result<Change<SourceGapAck>> {
        self.ensure_writer_healthy()?;
        let result = self.record_source_gap_inner(
            gap,
            Some((producer, producer_generation)),
            false,
            false,
            now,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    /// Record the coverage lost by a rejected event write and mark the source stale.
    /// If the rejected batch identifies no owned family, mark the whole source.
    pub fn record_rejected_batch_gap(
        &mut self,
        gap: SourceGap,
        producer: (&str, i64),
        now: i64,
    ) -> Result<Change<SourceGapAck>> {
        self.ensure_writer_healthy()?;
        let native_producer =
            (producer != (gap.agent_id.as_str(), gap.generation)).then_some(producer);
        let result = self.record_source_gap_inner(gap, native_producer, true, false, now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn record_source_gap_inner(
        &mut self,
        gap: SourceGap,
        native_producer: Option<(&str, i64)>,
        mark_stale: bool,
        block_input: bool,
        now: i64,
    ) -> Result<Change<SourceGapAck>> {
        require_nonempty(&gap.gap_id, "gap_id")?;
        require_nonempty(&gap.agent_id, "agent_id")?;
        require_nonempty(&gap.source, "source")?;
        require_nonempty(&gap.reason, "reason")?;
        if gap.families.is_empty() && !mark_stale {
            return Err(Error::new(
                ErrorCode::Invalid,
                "source gap must name a family",
            ));
        }
        if gap.families.len() > MAX_PAGE_ENTRIES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "source gap names more than 1,000 families",
            ));
        }
        if encode_json(&gap)?.len() > MAX_FRAME_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "source gap request exceeds 1 MiB",
            ));
        }

        let agent_num = parse_agent_id(&gap.agent_id)?;
        let mut families = gap.families.clone();
        for family in &families {
            require_nonempty(family, "family")?;
        }
        families.sort_unstable();
        if families.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "source gap families must be unique",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if mark_stale {
            let owned: Vec<_> = source_handoff::owner_bindings(&tx, agent_num, gap.generation)?
                .into_iter()
                .filter(|owner| owner.source == gap.source)
                .map(|owner| owner.family)
                .collect();
            families.retain(|family| owned.contains(family));
            if families.is_empty() {
                if owned.is_empty() {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "source owns no families",
                    ));
                }
                families = owned;
            }
        }
        let gap_data = json!({
            "gap_id": gap.gap_id,
            "agent_id": gap.agent_id,
            "generation": gap.generation,
            "source": gap.source,
            "families": families,
            "reason": gap.reason,
            "from": gap.from,
            "to": gap.to,
        });
        if encode_json(&gap_data)?.len() > MAX_EVENT_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "source gap event data exceeds 64 KiB",
            ));
        }
        let gap_digest = canonical::digest(&gap_data)?;

        let agent = load_agent_by_num(&tx, agent_num)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "source gap Agent was not found"))?;
        if let Some((producer, generation)) = native_producer {
            native_children::require_grant(
                &tx,
                producer,
                generation,
                &agent,
                gap.generation,
                &gap.source,
            )?;
            native_children::require_families(&families)?;
        } else if !matches!(
            gap.source.as_str(),
            "daemon" | "os" | "git" | "workspace_process"
        ) {
            observer::require_controlled(&agent)?;
        }
        let historical_git = gap.source == GIT_SOURCE
            && gap.generation > 0
            && gap.generation < agent.generation
            && families
                .iter()
                .all(|family| matches!(family.as_str(), "git" | "file"));
        if agent.generation != gap.generation && !historical_git {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                format!(
                    "source gap generation {} does not match Agent generation {}",
                    gap.generation, agent.generation
                ),
            ));
        }
        for family in &families {
            let owner: Option<String> = tx
                .query_row(
                    "SELECT source FROM source_owners
                     WHERE agent = ?1 AND generation = ?2 AND family = ?3",
                    params![agent_num, gap.generation, family],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if owner.as_deref() != Some(gap.source.as_str()) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    format!("source {} does not own family {family}", gap.source),
                ));
            }
        }
        let source_state = load_source_state(&tx, agent_num, gap.generation, &gap.source)?
            .ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "source has no committed state")
            })?;
        if source_state.gap_id.as_deref() == Some(gap.gap_id.as_str()) {
            if source_state.gap_digest.as_deref() == Some(gap_digest.as_slice()) {
                let seq = source_state.gap_seq.ok_or_else(|| {
                    Error::new(
                        ErrorCode::Internal,
                        "source gap acknowledgement is missing its sequence",
                    )
                })?;
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(Change {
                    value: SourceGapAck {
                        gap_id: gap.gap_id,
                        seq,
                    },
                    events: Vec::new(),
                });
            }
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "the latest gap id was reused with different content",
            ));
        }
        if source_state.state != "open" {
            return Err(Error::new(ErrorCode::SourceIntegrity, "source is closed"));
        }

        let capabilities = core::api::HarnessCapabilities::of(&agent.harness);
        let stream_gate = gap.source == "stream" && capabilities.stream_failure_closes_input;
        // The host can re-prove an unavailable view on the same generation.
        let recoverable_view_gap = capabilities
            .view_projection_recovery
            .is_some_and(|recovery| gap.reason.starts_with(recovery.unavailable_prefix));
        let closes_input = block_input && stream_gate && !recoverable_view_gap;
        let event = insert_daemon_event(
            &tx,
            now,
            "source.gap",
            "source",
            Some(agent_num),
            Some(gap.generation),
            gap_data,
        )?;
        let changed = source_state::record_source_gap(
            &tx,
            source_state::SourceGapWrite {
                id: &gap.gap_id,
                digest: Some(gap_digest.as_slice()),
                from: gap.from.as_deref(),
                to: gap.to.as_deref(),
                seq: event.seq,
                updated_at: now,
                agent: agent_num,
                generation: gap.generation,
                source: &gap.source,
            },
        )
        .map_err(sql_error!())?;
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "source state changed before the gap was stored",
            ));
        }
        let ack = SourceGapAck {
            gap_id: gap.gap_id,
            seq: event.seq,
        };
        let mut events = vec![event];
        if closes_input && source_state.health != "error" {
            events.push(observer_live::update_open_source_health(
                &tx,
                agent_num,
                gap.generation,
                &gap.source,
                "error",
                now,
            )?);
            events.push(stream_input_notice(&tx, agent_num, gap.generation, now)?);
        } else if mark_stale
            && source_state.health != "stale"
            && !(stream_gate && source_state.health == "error")
        {
            events.push(observer_live::update_open_source_health(
                &tx,
                agent_num,
                gap.generation,
                &gap.source,
                "stale",
                now,
            )?);
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Change { value: ack, events })
    }

    /// Commit one complete native batch, its reducer projections, derived
    /// command/turn facts, source cursor, and last-batch acknowledgement.
    pub fn put_batch(&mut self, batch: PreparedSourceBatch, now: i64) -> Result<BatchCommit> {
        self.ensure_writer_healthy()?;
        let result = self.put_batch_inner(batch, None, now);
        self.fault_on_persistence_error(&result);
        result
    }

    /// Commit ready tool observations in one FULL-WAL transaction. Each
    /// source batch keeps its own acknowledgement or rejection in input order.
    pub fn put_tool_batch_group(
        &mut self,
        batches: Vec<ReadyToolBatch>,
        now: i64,
    ) -> Vec<Result<BatchCommit>> {
        let count = batches.len();
        let result = (|| {
            self.ensure_writer_healthy()?;
            let mut keys = HashSet::with_capacity(count.min(MAX_TOOL_BATCHES_PER_GROUP));
            if !(1..=MAX_TOOL_BATCHES_PER_GROUP).contains(&count)
                || batches
                    .iter()
                    .map(ReadyToolBatch::encoded_bytes)
                    .sum::<usize>()
                    > MAX_TOOL_GROUP_BYTES
                || batches.iter().any(|ready| {
                    let batch = ready.batch.as_batch();
                    batch.source != "stream"
                        || !(1..=MAX_TOOL_EVENTS_PER_BATCH).contains(&batch.events.len())
                        || batch.events.iter().any(|event| {
                            !matches!(event.kind.as_str(), "tool.started" | "tool.completed")
                        })
                        || !keys.insert((batch.agent_id.as_str(), batch.generation))
                })
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "invalid ready tool batch group",
                ));
            }
            drop(keys);
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!(@ "BEGIN IMMEDIATE"))?;
            let mut outcomes = Vec::with_capacity(count);
            for batch in batches {
                tx.execute_batch("SAVEPOINT ready_tool_batch")
                    .map_err(sql_error!(@ "SAVEPOINT ready_tool_batch"))?;
                let outcome = Self::put_batch_tx(&tx, batch.into_batch(), None, now)
                    .map_err(source_batch_error);
                if let Err(error) = &outcome {
                    if error.is_persistence_failure() {
                        return Err(error.clone());
                    }
                    tx.execute_batch("ROLLBACK TO ready_tool_batch")
                        .map_err(sql_error!(@ "ROLLBACK TO ready_tool_batch"))?;
                }
                tx.execute_batch("RELEASE ready_tool_batch")
                    .map_err(sql_error!(@ "RELEASE ready_tool_batch"))?;
                outcomes.push(outcome);
            }
            commit_source_batch(tx, &self.write_faulted)?;
            Ok(outcomes)
        })()
        .map_err(source_batch_error);
        self.fault_on_persistence_error(&result);
        match result {
            Ok(outcomes) => outcomes,
            Err(error) => (0..count).map(|_| Err(error.clone())).collect(),
        }
    }

    pub fn put_native_child_batch(
        &mut self,
        producer: &str,
        producer_generation: i64,
        batch: PreparedSourceBatch,
        now: i64,
    ) -> Result<BatchCommit> {
        self.ensure_writer_healthy()?;
        let result = self.put_batch_inner(batch, Some((producer, producer_generation)), now);
        self.fault_on_persistence_error(&result);
        result
    }

    fn put_batch_inner(
        &mut self,
        batch: PreparedSourceBatch,
        native_producer: Option<(&str, i64)>,
        now: i64,
    ) -> Result<BatchCommit> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| source_batch_error(sql_error!(error, "BEGIN IMMEDIATE")))?;
        let result = Self::put_batch_tx(&tx, batch, native_producer, now);
        match result {
            Ok(commit) => {
                commit_source_batch(tx, &self.write_faulted)?;
                Ok(commit)
            }
            Err(error) => Err(source_batch_error(error)),
        }
    }

    fn put_batch_tx(
        tx: &Transaction<'_>,
        prepared: PreparedSourceBatch,
        native_producer: Option<(&str, i64)>,
        now: i64,
    ) -> Result<BatchCommit> {
        let PreparedSourceBatch {
            mut batch,
            refused,
            replay_policy,
        } = prepared;
        let observed = native_producer.is_some();
        require_nonempty(&batch.batch_id, "batch_id")?;
        require_nonempty(&batch.source, "source")?;
        // Stamp the committing batch identity into a warning singleton up
        // front, so the ordinary insert path persists the merge record with
        // the first row. The stamp travels with an exact resend, while every
        // new notice mints a fresh nonce.
        if batch.source == "stream"
            && batch.events.len() == 1
            && batch.events[0].kind == core::NATIVE_WARNING_EVENT
            && core::NativeWarning::has_stable_id_shape(&batch.events[0].native_id)
            && warning_batch_id(&batch.events[0].native_id, &batch.batch_id)
            && let Some(object) = batch.events[0].data.as_object_mut()
        {
            object.insert("last_batch_id".to_owned(), json!(batch.batch_id.as_str()));
        }
        if batch.events.is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "native batch must contain an event",
            ));
        }
        if batch.events.len() > MAX_PAGE_ENTRIES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "native batch exceeds 1,000 events",
            ));
        }
        if encode_json(&batch)?.len() > core::limits::MAX_SOURCE_BATCH_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "native batch exceeds 900 KiB",
            ));
        }
        let replay_events: Vec<_> = batch
            .events
            .iter()
            .map(core::NativeEvent::semantic_value)
            .collect();
        let event_payload_digests = replay_events
            .iter()
            .map(canonical::digest)
            .collect::<Result<Vec<_>>>()?;
        let replay_payload = Value::Array(replay_events);
        let batch_digest = canonical::digest(&replay_payload)?;
        for event in batch
            .events
            .iter_mut()
            .filter(|event| event.kind == "turn.completed")
        {
            if let Some(data) = event.data.as_object_mut() {
                data.remove("worktree");
                data.remove("project_check");
            }
        }
        let agent_num = parse_agent_id(&batch.agent_id)?;
        let mut native_ids = HashSet::with_capacity(batch.events.len());
        let mut publication = Vec::with_capacity(batch.events.len());
        for (index, event) in batch.events.iter().enumerate() {
            if refused.binary_search(&index).is_ok() {
                publication.push(Cow::Borrowed(event));
                continue;
            }
            require_nonempty(&event.kind, "event kind")?;
            require_nonempty(&event.native_id, "native_id")?;
            if event.kind == core::UNCLASSIFIED_NATIVE_EVENT {
                core::validate_unclassified_native_data(&event.data)?;
            }
            if !native_ids.insert(event.native_id.as_str()) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    format!(
                        "native id {} occurs more than once in the batch",
                        event.native_id
                    ),
                ));
            }
            let mut published = Cow::Borrowed(event);
            if encode_json(&event.data)?.len() > MAX_EVENT_BYTES {
                if event.kind == "turn.completed" && event.data["final_text"].is_string() {
                    core::limits::bound_terminal_text(
                        &mut published.to_mut().data,
                        MAX_EVENT_BYTES,
                    );
                }
                if matches!(published, Cow::Borrowed(_))
                    || encode_json(&published.data)?.len() > MAX_EVENT_BYTES
                {
                    return Err(Error::new(
                        ErrorCode::FrameTooLarge,
                        format!("event {} data exceeds 64 KiB", event.native_id),
                    ));
                }
            }
            publication.push(published);
        }

        let mut projection = load_agent_by_num(tx, agent_num)?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                format!("Agent {} was not found", batch.agent_id),
            )
        })?;
        if let Some((producer, generation)) = native_producer {
            native_children::require_grant(
                tx,
                producer,
                generation,
                &projection,
                batch.generation,
                &batch.source,
            )?;
            let families = batch
                .events
                .iter()
                .enumerate()
                .filter(|(index, _)| refused.binary_search(index).is_err())
                .map(|(_, event)| family_for_kind(&event.kind).map(str::to_owned))
                .collect::<Result<Vec<_>>>()?;
            native_children::require_families(&families)?;
            for event in &batch.events {
                if event.kind == "session.ready"
                    && (event.data.get("native_scope").and_then(Value::as_str)
                        != projection.native_scope.as_deref()
                        || event.data.get("native_ref").and_then(Value::as_str)
                            != projection.native_ref.as_deref())
                {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "native child readiness named another subject",
                    ));
                }
            }
        } else {
            observer::require_controlled(&projection)?;
        }
        if observed {
            for event in &batch.events {
                if !event.data.is_object()
                    || ["command_id", "cause", "request_id"]
                        .iter()
                        .any(|field| event.data.get(*field).is_some())
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "observed facts cannot carry local command or request settlement",
                    ));
                }
            }
        }
        if projection.generation != batch.generation {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                format!(
                    "batch generation {} does not match Agent generation {}",
                    batch.generation, projection.generation
                ),
            ));
        }
        let source = load_source_state(tx, agent_num, batch.generation, &batch.source)?
            .ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "source has no committed state")
            })?;

        if !observed
            && batch.source == "stream"
            && batch.events.len() == 1
            && batch.events[0].kind == core::NATIVE_WARNING_EVENT
            && core::NativeWarning::has_stable_id_shape(&batch.events[0].native_id)
            && source.state == "open"
            && !projection.is_terminal()
        {
            let event = &batch.events[0];
            let owner: Option<String> = tx
                .query_row(
                    "SELECT source FROM source_owners
                     WHERE agent=?1 AND generation=?2 AND family='session'",
                    params![agent_num, batch.generation],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if owner.as_deref() != Some(batch.source.as_str()) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "warning source does not own its family",
                ));
            }
            core::NativeWarning::validate_data(&event.data, projection.native_ref.as_deref())?;
            let retained: Option<(i64, String)> = tx
                .query_row(
                    "SELECT seq, data FROM events
                     WHERE agent=?1 AND generation<=?2 AND source='stream' AND kind=?3 AND native_id=?4
                     ORDER BY seq DESC LIMIT 1",
                    params![agent_num, batch.generation, core::NATIVE_WARNING_EVENT, event.native_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .map_err(sql_error!())?;
            // The increment is idempotent per submission: the producer mints
            // one batch nonce per notice, so an exact resend carries the batch
            // identity that already incremented the row while a later notice
            // never does. The identity lives in the retained row itself, so
            // event retention prunes the record with it.
            if let Some((seq, data)) = retained {
                let retained: core::NativeWarning = serde_json::from_value(decode_json(&data)?)
                    .map_err(|_| {
                        Error::new(ErrorCode::SourceIntegrity, "retained warning is invalid")
                    })?;
                let incoming: core::NativeWarning = serde_json::from_value(event.data.clone())
                    .map_err(|_| {
                        Error::new(ErrorCode::SourceIntegrity, "warning data is invalid")
                    })?;
                if retained
                    .validate_for_thread(projection.native_ref.as_deref())
                    .is_err()
                    || !retained.matches_retained_diagnostic(&incoming)
                {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "warning identity collides with different retained content",
                    ));
                }
                if retained.last_batch_id.as_deref() == Some(batch.batch_id.as_str()) {
                    return Ok(singleton_replay(seq, refused));
                }
                // Each new batch carries one occurrence, so identical warnings
                // merge into this row by adding the incoming increment to the
                // retained total. The total lives in the Store, never in
                // process memory, so it survives producer restarts. The row
                // is annotated in place, like other retained-row annotations,
                // and records the incrementing batch identity with it.
                let total = retained.count.saturating_add(incoming.count);
                if total > retained.count {
                    let mut stored: Value = decode_json(&data)?;
                    if let Some(object) = stored.as_object_mut() {
                        object.insert("count".to_owned(), json!(total));
                        object.insert("last_batch_id".to_owned(), json!(batch.batch_id.as_str()));
                    }
                    let data = encode_json(&stored)?;
                    update_native_warning_event_tx(tx, &data, seq).map_err(sql_error!())?;
                }
                return Ok(singleton_replay(seq, refused));
            }
            // First occurrence takes the ordinary insert path below; it
            // already carries the stamped batch identity, so a resend merges
            // instead of inserting a second row.
        }
        if source.last_batch_id.as_deref() == Some(batch.batch_id.as_str()) {
            if source.cursor == batch.cursor
                && (source.last_batch_digest.as_deref() == Some(batch_digest.as_slice())
                    || replay_matches(
                        tx,
                        agent_num,
                        batch.generation,
                        &batch.source,
                        &replay_policy,
                        &replay_payload,
                    )?)
            {
                let mut native_wake_cancel = read_native_wake_cancellation(
                    tx,
                    agent_num,
                    batch.generation,
                    source.last_batch_first_seq.unwrap_or_default(),
                    source.last_batch_last_seq.unwrap_or_default(),
                )?;
                let mut events = Vec::new();
                if native_wake_cancel.as_ref().is_some_and(|cancel| {
                    projection.active_turn.as_deref() != Some(cancel.turn_id.as_str())
                }) && let Some(cancel) = native_wake_cancel.take()
                {
                    let already_recorded: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM events INDEXED BY events_agent
                         WHERE agent = ?1 AND generation = ?2 AND kind = 'turn.native_wake_cancel_dropped'
                           AND json_extract(data, '$.turn_id') = ?3)",
                        params![agent_num, batch.generation, cancel.turn_id],
                        |row| row.get(0),
                    ).map_err(sql_error!())?;
                    if !already_recorded {
                        events.push(insert_daemon_event(
                            tx,
                            now,
                            "turn.native_wake_cancel_dropped",
                            "turn",
                            Some(agent_num),
                            Some(batch.generation),
                            json!({"turn_id": cancel.turn_id, "reason": "wake_no_longer_active",
                                "cancel_reason": cancel.reason}),
                        )?);
                    }
                }
                let ack = BatchAck {
                    first_seq: source.last_batch_first_seq.ok_or_else(|| {
                        Error::new(
                            ErrorCode::Unknown,
                            "source batch ack is missing its first sequence",
                        )
                        .with_where("store.source_batch.receipt")
                    })?,
                    last_seq: source.last_batch_last_seq.ok_or_else(|| {
                        Error::new(
                            ErrorCode::Unknown,
                            "source batch ack is missing its last sequence",
                        )
                        .with_where("store.source_batch.receipt")
                    })?,
                    cursor: source.cursor,
                    dropped_unclassified: source.last_batch_dropped,
                    refused_native_fields: refused,
                    permission_refusal: None,
                    native_wake_cancel,
                };
                return Ok(BatchCommit {
                    ack,
                    events,
                    replayed: true,
                });
            }
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "the last batch id was reused with different content or cursor",
            ));
        }
        // A live native view can replay an old retry fact after its key leaves
        // the adapter's bounded cursor cache. The native id is deterministic,
        // but the last-batch receipt has since advanced. Prove the exact fact
        // against retained Store content before treating it as a replay.
        if core::api::HarnessCapabilities::of(&projection.harness).replay_active_retry_notice
            && !projection.is_terminal()
            && source.state == "open"
            && batch.source == "stream"
            && batch.cursor.is_none()
            && let [event] = batch.events.as_slice()
            && event.kind == "turn.notice"
            && event.data["kind"] == "retrying"
            && projection.active_turn.as_deref() == event.data["turn_id"].as_str()
        {
            let retained: Option<i64> = tx
                .query_row(
                    "SELECT e.seq FROM events e
                     WHERE e.agent=?1 AND e.generation=?2 AND e.source=?3
                       AND e.native_id=?4 AND e.kind='turn.notice'
                       AND e.payload_digest=?5 AND e.cursor IS NULL
                       AND EXISTS (SELECT 1 FROM source_owners o
                           WHERE o.agent=e.agent AND o.generation=e.generation
                             AND o.family='turn' AND o.source=e.source)",
                    params![
                        agent_num,
                        batch.generation,
                        batch.source,
                        event.native_id,
                        event_payload_digests[0].as_slice()
                    ],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error!())?;
            if let Some(seq) = retained {
                return Ok(singleton_replay(seq, refused));
            }
        }
        if source.state != "open" {
            return Err(Error::new(ErrorCode::SourceIntegrity, "source is closed")
                .with_where(CLOSED_SOURCE_BATCH_LOCATION));
        }
        if projection.is_terminal() {
            return Err(Error::new(
                ErrorCode::BadState,
                "native events target a terminal Agent",
            ));
        }

        {
            let mut source_owner = tx
                .prepare_cached(
                    "SELECT source FROM source_owners
                     WHERE agent = ?1 AND generation = ?2 AND family = ?3",
                )
                .map_err(sql_error!())?;
            let mut native_id_exists = tx
                .prepare_cached(
                    "SELECT EXISTS(
                         SELECT 1 FROM events
                         WHERE agent = ?1 AND generation = ?2 AND source = ?3 AND native_id = ?4
                     )",
                )
                .map_err(sql_error!())?;
            for (index, event) in batch.events.iter().enumerate() {
                if refused.binary_search(&index).is_ok() {
                    continue;
                }
                if event.data.get("native_wake_cancel").is_some() {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "native wake cancellation is assigned by Store",
                    ));
                }
                let family = family_for_kind(&event.kind)?;
                let owner: Option<String> = source_owner
                    .query_row(params![agent_num, batch.generation, family], |row| {
                        row.get(0)
                    })
                    .optional()
                    .map_err(sql_error!())?;
                if owner.as_deref() != Some(batch.source.as_str()) {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        format!("source {} does not own family {family}", batch.source),
                    ));
                }
                let exists: bool = native_id_exists
                    .query_row(
                        params![agent_num, batch.generation, batch.source, event.native_id],
                        |row| row.get(0),
                    )
                    .map_err(sql_error!())?;
                if exists {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "batch mixes previously committed native ids with new events",
                    ));
                }
            }
        }

        let mut committed_events = Vec::with_capacity(batch.events.len());
        let mut command_events = Vec::new();
        let mut provider_events = Vec::new();
        let mut dropped_unclassified = 0;
        for (index, (source_event, published)) in batch.events.iter().zip(&publication).enumerate()
        {
            if refused.binary_search(&index).is_ok() {
                committed_events.push(insert_daemon_event(
                    tx,
                    now,
                    NATIVE_FIELD_REFUSED,
                    "source",
                    Some(agent_num),
                    Some(batch.generation),
                    source_event.data.clone(),
                )?);
                continue;
            }
            if source_event.kind == core::UNCLASSIFIED_NATIVE_EVENT
                && !admit_native_diagnostic(tx, &projection)?
            {
                dropped_unclassified += 1;
                continue;
            }
            let mut enriched = None;
            if !observed
                && batch.source == "stream"
                && source_event.kind == "turn.started"
                && source_event.data["native_trigger"].is_string()
                && source_event.data["command_id"].is_null()
                && let Some(turn_id) = source_event.data["turn_id"].as_str()
                && let Some(cancellation) =
                    native_events::native_wake_cancellation(tx, agent_num, &projection, turn_id)?
            {
                let mut event = published.as_ref().clone();
                event.data["native_wake_cancel"] = json!(cancellation);
                enriched = Some(event);
            }
            if is_workflow_child(published) {
                let parent = if let Some((session, turn)) = workflow_child_parent(published) {
                    projection.native_ref.as_deref() == Some(session.as_str())
                        && load_turn(tx, agent_num, batch.generation, &turn)?.is_some()
                } else {
                    false
                };
                if !parent {
                    let mut event = published.as_ref().clone();
                    unclassified_workflow_child(&mut event.data);
                    enriched = Some(event);
                }
            }
            let native_event = enriched.as_ref().unwrap_or_else(|| published.as_ref());
            if native_event.kind == "turn.usage" {
                let (turn_id, _) = late_turn_usage(native_event)?;
                let terminal: bool = db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM events WHERE agent=?1 AND generation=?2
                       AND source=?3 AND family='turn' AND kind='turn.completed'
                       AND json_extract(data,'$.turn_id')=?4)",
                    params![agent_num, batch.generation, batch.source, turn_id],
                    |row| row.get(0)
                ));
                if !terminal {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "Agent usage report has no terminal turn under the original source",
                    ));
                }
            }
            if !observed {
                validate_resume_ready_subject_tx(
                    tx,
                    &projection,
                    agent_num,
                    batch.generation,
                    native_event,
                )?;
            }
            // The adapter's own terminal for a turn recovery settled
            // `unknown` is evidence: it resolves that turn instead of being
            // refused as inactive.
            let resolves_recovered = !observed
                && turn_recovery::resolves_recovered_turn_tx(
                    tx,
                    &projection,
                    agent_num,
                    batch.generation,
                    native_event,
                )?;
            let (mut next, effects) = if observed {
                observer_live::persist_turn_fact(tx, &projection, native_event, now)?;
                (projection.clone(), Vec::new())
            } else if resolves_recovered
                && projection.active_turn.as_deref() != native_event.data["turn_id"].as_str()
            {
                (
                    projection.clone(),
                    vec![core::resolve_recovered_turn(
                        &projection,
                        native_event,
                        now,
                    )?],
                )
            } else {
                core::apply(&projection, native_event, now)?
            };
            // Session closure retires the native binding. The open stop still
            // owns final generation settlement from turn and custody evidence.
            if !observed
                && native_event.kind == "session.ended"
                && has_in_flight_stop_tx(tx, agent_num, batch.generation)?
            {
                next.state = core::AgentState::Lost;
            }
            let family = family_for_kind(&native_event.kind)?;
            // Deduplication still binds the exact redacted source payload.
            let event_digest = &event_payload_digests[index];
            let cause = if !observed {
                verified_native_event_cause_tx(
                    tx,
                    &projection,
                    agent_num,
                    batch.generation,
                    native_event,
                    &effects,
                )?
            } else {
                None
            };
            let cursor = if index + 1 == batch.events.len() {
                batch.cursor.as_deref()
            } else {
                None
            };
            let stored = insert_native_event(
                tx,
                NativeEventInsert {
                    ts: native_event.ts.unwrap_or(now),
                    native_event,
                    family,
                    agent: agent_num,
                    generation: batch.generation,
                    source: &batch.source,
                    cursor,
                    payload_digest: event_digest,
                    subject: Some(EventSubject::from(&next)),
                    cause: cause.clone(),
                },
            )?;
            if !observed
                && batch.source == "stream"
                && native_event.kind == "session.ready"
                && let (Some(scope), Some(reference)) = (
                    native_event.data["native_scope"].as_str(),
                    native_event.data["native_ref"].as_str(),
                )
            {
                native_events::bind_session_usage_subject(
                    tx,
                    agent_num,
                    batch.generation,
                    scope,
                    reference,
                )?;
            }
            let (effects, hold_events) = persist_effects(
                tx,
                &effects,
                agent_num,
                batch.generation,
                now,
                native_event,
                &next,
            )?;
            if let Some(event) = provider_response_route_event_tx(
                tx,
                &next,
                native_event,
                &batch.source,
                stored.seq,
                now,
            )? {
                provider_events.push(event);
            }
            // The inserted turn binds the exact admitted revision even if
            // the Agent has a newer overlay.
            if !observed
                && core::api::HarnessCapabilities::of(&next.harness)
                    .provider_response_model_verification
                && native_event.kind == "turn.started"
                && let Some(turn) = next.active_turn.as_deref()
            {
                let selected_model = load_turn_record(tx, agent_num, batch.generation, turn)?
                    .ok_or_else(|| sql_error!(rusqlite::Error::QueryReturnedNoRows))?
                    .effective_model;
                next.set_admitted_model(selected_model);
            }
            command_events.extend(effects);
            if resolves_recovered {
                provider_events.push(turn_recovery::insert_native_resolution_tx(
                    tx,
                    agent_num,
                    batch.generation,
                    native_event,
                    stored.seq,
                    cause.clone(),
                    now,
                )?);
            }
            if let Some(cause) = cause.as_ref() {
                for mut event in hold_events {
                    annotate_new_event_cause_tx(tx, &mut event, cause.clone())?;
                    provider_events.push(event);
                }
            } else {
                provider_events.extend(hold_events);
            }
            if next.is_terminal() {
                command_events.extend(terminalize_generation_commands(
                    tx,
                    agent_num,
                    batch.generation,
                    now,
                    "session_ended",
                    native_event.kind == "session.ended",
                )?);
                stale_generation_requests(tx, agent_num, batch.generation)?;
            }
            if !observed {
                update_agent_projection(tx, &next)?;
                if !resolves_recovered && batch.source == "stream" {
                    switch::reserve_provider_switch_tx(
                        tx,
                        &next,
                        native_event,
                        now,
                        &mut provider_events,
                    )?;
                }
            }
            projection = next;
            committed_events.push(stored);
        }

        let first_seq = committed_events.first().map_or(0, |event| event.seq);
        let last_seq = committed_events.last().map_or(0, |event| event.seq);
        // The ACK spans one receipt per admitted input position, including
        // refused native fields. Derived command rows follow that range.
        for command_event in command_events {
            committed_events.push(command_event.commit(tx, agent_num, batch.generation, now)?);
        }
        committed_events.extend(provider_events);
        if !observed && projection.is_terminal() {
            native_children::end_native_children_with_parent_tx(
                tx,
                Some((agent_num, batch.generation)),
                now,
                &mut committed_events,
            )?;
        }
        committed_events.sort_by_key(|event| event.seq);
        let source_state = if projection.is_terminal() {
            "closed"
        } else {
            "open"
        };
        db!(
            source_state::commit_batch_receipt(
                tx,
                source_state::BatchReceiptWrite {
                    cursor: batch.cursor.as_deref(),
                    last_store_seq: last_seq,
                    batch_id: &batch.batch_id,
                    batch_digest: batch_digest.as_slice(),
                    first_seq,
                    last_seq,
                    state: source_state,
                    updated_at: now,
                    agent: agent_num,
                    generation: batch.generation,
                    source: &batch.source,
                    dropped: dropped_unclassified,
                    replay: &encode_json(&replay_payload)?,
                }
            ),
            "UPDATE source_state batch receipt"
        );
        let native_wake_cancel =
            read_native_wake_cancellation(tx, agent_num, batch.generation, first_seq, last_seq)?;
        Ok(BatchCommit {
            ack: BatchAck {
                first_seq,
                last_seq,
                cursor: batch.cursor,
                dropped_unclassified,
                refused_native_fields: refused,
                permission_refusal: None,
                native_wake_cancel,
            },
            events: committed_events,
            replayed: false,
        })
    }
}

/// A retry can have a different scoped literal set. Compare only the
/// safe, retained canonical payload, never a digest of unredacted text.
fn replay_matches(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    source: &str,
    policy: &core::SecretPolicy,
    incoming: &Value,
) -> Result<bool> {
    let stored: Option<String> = tx.query_row(
        "SELECT last_batch_replay FROM source_state WHERE agent=?1 AND generation=?2 AND source=?3",
        params![agent, generation, source], |row| row.get(0),
    ).map_err(sql_error!())?;
    let Some(stored) = stored else {
        // Earlier receipts still require the exact original digest.
        return Ok(false);
    };
    let mut stored = decode_json(&stored)?;
    let invalid_receipt = || {
        Error::new(
            ErrorCode::SourceIntegrity,
            "native replay receipt is invalid",
        )
    };
    let events = stored.as_array_mut().ok_or_else(invalid_receipt)?;
    for event in events {
        let data = event.get_mut("data").ok_or_else(invalid_receipt)?;
        redact_event_data(policy, data)?;
    }
    Ok(&stored == incoming)
}

fn read_native_wake_cancellation(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    first_seq: i64,
    last_seq: i64,
) -> Result<Option<core::NativeWakeCancellation>> {
    tx.query_row(
        "SELECT json_extract(data, '$.native_wake_cancel') FROM events
         WHERE seq BETWEEN ?1 AND ?2 AND agent = ?3 AND generation = ?4
           AND source = 'stream' AND kind = 'turn.started'
           AND json_type(data, '$.native_wake_cancel') = 'object'
         ORDER BY seq DESC LIMIT 1",
        params![first_seq, last_seq, agent_num, generation],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sql_error!())?
    .map(|raw| {
        serde_json::from_str(&raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "retained native wake cancellation is invalid",
            )
        })
    })
    .transpose()
}

fn admit_native_diagnostic(tx: &Transaction<'_>, agent: &Agent) -> Result<bool> {
    let (Some(scope), Some(native_ref)) =
        (agent.native_scope.as_deref(), agent.native_ref.as_deref())
    else {
        // No subject binding exists yet. A diagnostic cannot establish one.
        return Ok(false);
    };
    let admitted = tx.execute(
        "INSERT INTO native_session_unclassified(harness, native_scope, native_ref, admitted, dropped)
         VALUES (?1, ?2, ?3, 1, 0)
         ON CONFLICT(harness, native_scope, native_ref) DO UPDATE SET admitted = admitted + 1
         WHERE admitted < ?4",
        params![agent.harness, scope, native_ref, core::limits::MAX_UNCLASSIFIED_NATIVE_FACTS_PER_SESSION],
    ).map_err(sql_error!())?;
    if admitted == 0 {
        tx.execute(
            "UPDATE native_session_unclassified SET dropped = dropped + 1
             WHERE harness = ?1 AND native_scope = ?2 AND native_ref = ?3 AND dropped < ?4",
            params![agent.harness, scope, native_ref, i64::MAX],
        )
        .map_err(sql_error!())?;
    }
    Ok(admitted != 0)
}

fn load_native_diagnostic_counts(
    connection: &Connection,
    agent: &Agent,
) -> Result<Option<core::api::NativeDiagnosticCounts>> {
    let (Some(scope), Some(native_ref)) =
        (agent.native_scope.as_deref(), agent.native_ref.as_deref())
    else {
        return Ok(None);
    };
    connection
        .prepare_cached(
            "SELECT admitted, dropped FROM native_session_unclassified
         WHERE harness = ?1 AND native_scope = ?2 AND native_ref = ?3",
        )
        .map_err(sql_error!())?
        .query_row(params![agent.harness, scope, native_ref], |row| {
            Ok(core::api::NativeDiagnosticCounts {
                unclassified_admitted: row.get(0)?,
                unclassified_dropped: row.get(1)?,
            })
        })
        .optional()
        .map_err(sql_error!())
}

fn source_batch_error(error: Error) -> Error {
    if error.is_persistence_failure() {
        // Keep the original id pending for readback/retry after writer recovery.
        error.with_code(ErrorCode::Unknown)
    } else if error.failure_where.as_deref() == Some("store.sqlite.constraint") {
        error.with_code(ErrorCode::SourceIntegrity)
    } else {
        error
    }
}

// If COMMIT fails, an explicit rollback proves no write. Otherwise preserve
// the SQLite detail and let the source recover by its original batch id.
fn commit_source_batch(tx: Transaction<'_>, write_faulted: &WriterFault) -> Result<()> {
    commit_transaction(tx, write_faulted).map_err(source_batch_error)
}
