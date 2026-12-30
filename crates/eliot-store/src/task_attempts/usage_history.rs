use super::*;

/// Settle a terminal fact against the intent that originally admitted its
/// turn. The source transaction owns deduplication and the immutable event.
pub(crate) fn settle_task_budget_receipt_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    event: &Event,
    now: i64,
) -> Result<Option<Event>> {
    if event.kind != "turn.completed"
        || !event.data["turn_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    {
        return Ok(None);
    }
    settle_task_budget_values_tx(tx, scope, event.seq, &event.data, event.seq, now)
}

fn settle_task_budget_values_tx(
    tx: &Transaction<'_>,
    scope: &CommandScope,
    receipt_seq: i64,
    data: &Value,
    checked_through: i64,
    now: i64,
) -> Result<Option<Event>> {
    let route: Option<String> = db!(tx
        .query_row(
            "SELECT a.route_binding_json
         FROM task_runtime_intents i JOIN task_attempts a ON a.task_id=i.task_id
           AND a.gen=i.gen AND a.attempt_id=i.attempt_id
         WHERE i.op_id=?1 AND i.scope_json=?2
           AND NOT EXISTS(SELECT 1 FROM events prior
                  WHERE prior.kind='task.budget_charged' AND prior.seq>?4 AND json_extract(prior.data,'$.receipt_seq')=?3)",
            params![scope.op_id, encode_json(scope)?, receipt_seq, checked_through],
            |row| row.get(0),
        )
        .optional());
    let Some(route) = route else {
        return Ok(None);
    };
    let elapsed = measured_task_elapsed(data);
    let usage = data
        .get("usage")
        .and_then(|usage| serde_json::from_value::<core::TurnUsage>(usage.clone()).ok());
    let route: AcceptedRouteBinding = serde_json::from_str(&route).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task usage receipt has an invalid route binding",
        )
    })?;
    let cost = task_turn_cost(tx, &route, usage.as_ref())?;
    let unresolved = elapsed.is_none() || cost.is_none();
    intents::settle_intent_budget_tx(tx, scope, receipt_seq, unresolved)?;

    // The terminal event proves work on this Attempt even if its start
    // reply was lost or the Task has since moved on to another Attempt.
    transitions::charge_reserved_attempt_tx(tx, scope, now)?;

    let charge = json!({"task_id":scope.task,"scope":scope,"receipt_seq":receipt_seq,
        "active_elapsed_ms":elapsed,"usd":cost,"reservation_unresolved":unresolved});
    insert_task_event(tx, now, "task.budget_charged", &scope.task, charge).map(Some)
}

fn measured_task_elapsed(data: &Value) -> Option<i64> {
    data["active_elapsed_ms"]
        .as_i64()
        .filter(|elapsed| *elapsed >= 0)
}

pub(super) struct ParkedExecutorBudgetReceipt {
    scope: CommandScope,
    seq: i64,
    data: Value,
}

/// Only the stopping Attempt can join the already parked executors. Keep
/// the best uncharged terminal in each group, in settlement priority order.
pub(super) fn prepare_parked_budget(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Vec<ParkedExecutorBudgetReceipt>> {
    let mut statement = db!(conn.prepare_cached(
        "WITH charged AS MATERIALIZED (
             SELECT json_extract(data,'$.receipt_seq') AS receipt FROM events
             WHERE kind='task.budget_charged' AND seq>(
                 SELECT MIN(seq) FROM events INDEXED BY events_task_turn_progress
                 WHERE task_id=?1 AND family IN ('turn','message','tool','request')
                   AND kind='turn.completed')
               AND json_extract(data,'$.scope.task')=?1
         ), ranked AS (
         SELECT i.scope_json,e.seq,e.data,
             row_number() OVER (PARTITION BY a.attempt_id=?2
                ORDER BY COALESCE(json_type(e.data,'$.active_elapsed_ms'),'null')='integer' DESC,e.seq DESC) AS priority
         FROM task_attempts a
         JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
         JOIN events e INDEXED BY events_task_turn_progress
           ON e.task_id=a.task_id AND e.task_gen=a.gen AND e.attempt_id=a.attempt_id
         JOIN task_runtime_intents i ON i.op_id=json_extract(e.data,'$.scope.op_id')
           AND i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
         WHERE e.task_id=?1 AND a.task_id=?1 AND a.role='executor'
           AND (a.attempt_id=?2 OR (a.status='parked' AND c.stop_proof_json IS NOT NULL))
           AND c.turn_start_state='applied'
           AND e.family IN ('turn','message','tool','request')
           AND e.kind='turn.completed'
           AND e.task_rev=i.rev
           AND json_extract(e.data,'$.turn_id')=c.turn_id
           AND json_extract(e.data,'$.outcome') IN ('success','failure','interrupted')
         AND ((e.source='runtime'
                 AND json_type(e.data,'$.active_elapsed_ms')='integer'
                 AND json_extract(e.data,'$.active_elapsed_ms')>=0
               )
               OR (e.source IN ('runtime','native_readback')
                   AND COALESCE(json_type(e.data,'$.active_elapsed_ms'),'null')='null'))
           AND NOT EXISTS (SELECT 1 FROM charged WHERE receipt=e.seq)
           AND e.runtime_id=(SELECT start.op_id FROM task_runtime_intents start
               WHERE start.task_id=i.task_id AND start.gen=i.gen AND start.attempt_id=i.attempt_id
                 AND start.kind='start' ORDER BY start.created_at DESC,start.rev DESC,start.op_id DESC LIMIT 1)
         )
         SELECT scope_json,seq,data FROM ranked WHERE priority=1
         ORDER BY COALESCE(json_type(data,'$.active_elapsed_ms'),'null')='integer' DESC,seq DESC"
    ));
    let mut rows = db!(statement.query(params![scope.task, scope.attempt_id]));
    let mut receipts = Vec::new();
    while let Some(row) = db!(rows.next()) {
        let scope: CommandScope = runtime::decode_runtime_json(&db!(row.get::<_, String>(0)))?;
        let seq = db!(row.get(1));
        let data: String = db!(row.get(2));
        let data = decode_json(&data)?;
        if serde_json::from_value::<CommandScope>(data["scope"].clone())
            .ok()
            .as_ref()
            != Some(&scope)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Parked executor elapsed receipt changed its scope",
            ));
        }
        receipts.push(ParkedExecutorBudgetReceipt { scope, seq, data });
    }
    Ok(receipts)
}

pub(super) fn settle_parked_executor_budget_tx(
    tx: &Transaction<'_>,
    stop: &PreparedTaskStop,
    now: i64,
) -> Result<Option<Event>> {
    for receipt in &stop.budget_receipts {
        // Stop can change which executor is parked. Recheck the exact
        // immutable terminal and its live custody, never the turn history.
        let eligible: bool = db!(tx.query_row(
            "SELECT EXISTS(
                SELECT 1 FROM events e
                JOIN task_attempts a ON a.task_id=e.task_id AND a.gen=e.task_gen AND a.attempt_id=e.attempt_id
                JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
                WHERE e.seq=?1 AND a.role='executor' AND a.status='parked'
                  AND c.stop_proof_json IS NOT NULL AND c.turn_start_state='applied'
                  AND json_extract(e.data,'$.turn_id')=c.turn_id
                  AND e.runtime_id=(SELECT op_id FROM task_runtime_intents
                     WHERE task_id=a.task_id AND gen=a.gen AND attempt_id=a.attempt_id AND kind='start'
                     ORDER BY created_at DESC,rev DESC,op_id DESC LIMIT 1))",
            [receipt.seq], |row| row.get(0),
        ));
        if eligible {
            return settle_task_budget_values_tx(
                tx,
                &receipt.scope,
                receipt.seq,
                &receipt.data,
                stop.high_water,
                now,
            );
        }
    }
    Ok(None)
}

fn task_turn_cost(
    conn: &Connection,
    route: &AcceptedRouteBinding,
    usage: Option<&core::TurnUsage>,
) -> Result<Option<f64>> {
    let Some(usage) = usage else {
        return Ok(None);
    };
    if let Some(cost) = &usage.provider_cost
        && cost
            .unit
            .as_deref()
            .is_some_and(|unit| unit.eq_ignore_ascii_case("usd"))
        && let Some(amount) = cost
            .amount
            .filter(|amount| amount.is_finite() && *amount >= 0.0)
    {
        return Ok(Some(amount));
    }
    let (Some(input), Some(output)) = (usage.input_tokens, usage.output_tokens) else {
        return Ok(None);
    };
    if input < 0 || output < 0 {
        return Ok(None);
    }
    let price = match definitions::route_at_binding(conn, route) {
        Ok(route) => route.and_then(|route| serde_json::from_value::<[f64; 2]>(route.price).ok()),
        Err(error) if definitions::is_definition_decode_failure(&error) => None,
        Err(error) => return Err(error),
    };
    let Some(price) = price else {
        return Ok(None);
    };
    let cost = (input as f64 / 1_000_000.0) * price[0] + (output as f64 / 1_000_000.0) * price[1];
    Ok((cost.is_finite() && cost >= 0.0).then_some(cost))
}

impl Store {
    /// Recent scoped turn evidence and active wall time for each retained Attempt.
    pub fn task_attempt_usage(&self, task_id: &str) -> Result<core::api::TaskUsageView> {
        use eliot_core::api::{AttemptUsage, MAX_USAGE_ATTEMPTS, TaskUsageView};

        self.ensure_committed_reads()?;
        let conn = &self.connection;
        let mut query = db!(conn.prepare_cached(
            "SELECT a.attempt_id,a.gen,a.route_binding_json,
                    CASE WHEN a.status IN ('starting','running','stopping')
                         AND c.turn_start_state='applied' THEN c.turn_id END,
                    EXISTS(SELECT 1 FROM task_runtime_intents i INDEXED BY task_runtime_intents_task_scope
                      WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
                        AND i.budget_unknown_usd<>0),
                    a.status IN ('starting','running','stopping'),
                    (SELECT SUM(CASE
                         WHEN json_type(e.data,'$.active_elapsed_ms')='integer'
                             THEN json_extract(e.data,'$.active_elapsed_ms')
                         ELSE NULL END)
                     FROM events e INDEXED BY events_task_budget_charged
                     WHERE e.kind='task.budget_charged'
                       -- Unary plus strips the outer columns' affinity so the
                       -- affinity-less index expressions stay seekable.
                       AND json_extract(e.data,'$.scope.task')=+a.task_id
                       AND json_extract(e.data,'$.scope.gen')=+a.gen
                       AND json_extract(e.data,'$.scope.attempt_id')=+a.attempt_id)
             FROM task_attempts a
             LEFT JOIN task_attempt_custody c ON c.attempt_id=a.attempt_id
             WHERE a.task_id=?1
             ORDER BY a.gen DESC,a.n DESC,a.created_at DESC,a.attempt_id DESC LIMIT ?2"
        ));
        let mut rows = db!(query.query(params![task_id, (MAX_USAGE_ATTEMPTS + 1) as i64]));
        let mut attempts = Vec::new();
        while let Some(row) = db!(rows.next()) {
            if attempts.len() == MAX_USAGE_ATTEMPTS {
                return Ok(TaskUsageView {
                    attempts,
                    truncated: true,
                });
            }
            let attempt_id: String = db!(row.get(0));
            let generation = db!(row.get(1));
            let route: AcceptedRouteBinding =
                runtime::decode_runtime_json(&db!(row.get::<_, String>(2)))?;
            let active_turn: Option<String> = db!(row.get(3));
            let reservation_unresolved = db!(row.get(4));
            let active = db!(row.get(5));
            let wall_ms: Option<u64> = db!(row.get::<_, Option<i64>>(6))
                .map(u64::try_from)
                .transpose()
                .map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "Task Attempt usage has a negative wall charge",
                    )
                })?;
            let (mut totals, turns, turns_truncated) = task_attempt_usage_turns(
                conn,
                task_id,
                generation,
                &attempt_id,
                &route,
                active_turn.as_deref(),
            )?;
            let (native_child_turns, native_child_turns_truncated, child_usage_incomplete) =
                task_native_child_turns(conn, task_id, generation, &attempt_id, active)?;
            totals.usd_complete &= !child_usage_incomplete;
            attempts.push(AttemptUsage {
                attempt_id,
                generation,
                wall_ms,
                reservation_unresolved,
                totals: Some(totals),
                turns,
                turns_truncated,
                native_child_turns,
                native_child_turns_truncated,
            });
        }
        Ok(TaskUsageView {
            attempts,
            truncated: false,
        })
    }

    /// Read retained turn provenance, the Attempt's registered native ref,
    /// and every stop-time WIP receipt from committed Store records.
    pub fn task_attempt_history(&self, task_id: &str) -> Result<core::api::TaskAttemptHistoryView> {
        use eliot_core::api::{MAX_USAGE_ATTEMPTS, TaskAttemptHistory, TaskAttemptHistoryView};

        self.ensure_committed_reads()?;
        let conn = &self.connection;
        let mut query = db!(conn.prepare_cached(
            "SELECT a.attempt_id,a.gen,a.authorized_rev,a.role,a.status,c.native_scope,c.native_ref
             FROM task_attempts a LEFT JOIN task_attempt_custody c ON c.attempt_id=a.attempt_id
             WHERE a.task_id=?1
             ORDER BY a.gen DESC,a.n DESC,a.created_at DESC,a.attempt_id DESC LIMIT ?2"
        ));
        let mut rows = db!(query.query(params![task_id, (MAX_USAGE_ATTEMPTS + 1) as i64]));
        let mut attempts = Vec::new();
        while let Some(row) = db!(rows.next()) {
            if attempts.len() == MAX_USAGE_ATTEMPTS {
                return Ok(TaskAttemptHistoryView {
                    attempts,
                    truncated: true,
                });
            }
            let attempt_id: String = db!(row.get(0));
            let generation: i64 = db!(row.get(1));
            let (source_receipts, source_receipts_truncated) =
                task_runtime_source_receipts(conn, task_id, generation, &attempt_id)?;
            let (turns, turns_truncated) =
                task_turn_receipts(conn, task_id, generation, &attempt_id)?;
            let (stop_wips, stop_wips_truncated) =
                task_stop_wip_receipts(conn, task_id, generation, &attempt_id)?;
            attempts.push(TaskAttemptHistory {
                attempt_id,
                generation,
                authorized_rev: db!(row.get(2)),
                role: db!(read_task_enum(row, 3)),
                status: db!(read_task_enum(row, 4)),
                native_scope: db!(row.get(5)),
                native_ref: db!(row.get(6)),
                source_receipts,
                source_receipts_truncated,
                turns,
                turns_truncated,
                stop_wips,
                stop_wips_truncated,
            });
        }
        Ok(TaskAttemptHistoryView {
            attempts,
            truncated: false,
        })
    }
}

fn task_runtime_source_receipts(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
) -> Result<(Vec<core::api::TaskRuntimeSourceReceipt>, bool)> {
    use eliot_core::api::{MAX_ATTEMPT_USAGE_TURNS, TaskRuntimeSourceReceipt};

    let mut query = db!(conn.prepare_cached(
        "SELECT scope_json,source_cursor,source_last_batch_id,source_last_batch_digest,
                source_last_batch_first_seq,source_last_batch_last_seq
         FROM task_runtime_intents
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='start'
           AND (source_cursor IS NOT NULL OR source_last_batch_id IS NOT NULL
                OR source_last_batch_digest IS NOT NULL OR source_last_batch_first_seq IS NOT NULL
                OR source_last_batch_last_seq IS NOT NULL)
         ORDER BY created_at DESC,rev DESC,op_id DESC LIMIT ?4"
    ));
    let mut rows = db!(query.query(params![
        task,
        generation,
        attempt,
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64,
    ]));
    let mut receipts = Vec::new();
    while let Some(row) = db!(rows.next()) {
        if receipts.len() == MAX_ATTEMPT_USAGE_TURNS {
            return Ok((receipts, true));
        }
        let scope: String = db!(row.get(0));
        let scope = runtime::decode_runtime_json(&scope)?;
        let cursor: Option<String> = db!(row.get(1));
        let batch_id: Option<String> = db!(row.get(2));
        let digest: Option<Vec<u8>> = db!(row.get(3));
        receipts.push(TaskRuntimeSourceReceipt {
            scope,
            cursor,
            batch_id,
            digest_hex: digest.as_deref().map(hex_digest),
            first_seq: db!(row.get(4)),
            last_seq: db!(row.get(5)),
        });
    }
    Ok((receipts, false))
}

fn task_turn_receipts(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
) -> Result<(Vec<core::api::TaskTurnReceipt>, bool)> {
    use eliot_core::api::{MAX_ATTEMPT_USAGE_TURNS, TaskTurnReceipt};

    let mut query = db!(conn.prepare_cached(
        "WITH receipts AS (
             SELECT seq,kind,source,runtime_id,task_rev,data,
                    json_extract(data,'$.turn_id') AS turn_id,
                    json_extract(data,'$.scope.op_id') AS op_id
             FROM events INDEXED BY events_task_turn_progress
             WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3
                AND family IN ('turn','message','tool','request') AND family='turn'
               AND ((source='runtime' AND native_id IS NOT NULL)
                    OR (source IN ('native_readback','runtime_exit') AND kind='turn.completed')
                    OR (source='daemon' AND kind='turn.unknown'
                        AND json_extract(data,'$.reason')=?5))
               AND kind IN ('turn.started','turn.completed','turn.unknown')
               AND json_type(data,'$.turn_id')='text' AND json_extract(data,'$.turn_id')<>''
               AND json_type(data,'$.scope.op_id')='text' AND runtime_id IS NOT NULL AND task_rev IS NOT NULL
               AND json_extract(data,'$.scope.task')=task_id
               AND json_extract(data,'$.scope.rev')=task_rev
               AND json_extract(data,'$.scope.gen')=task_gen
               AND json_extract(data,'$.scope.attempt_id')=attempt_id
         ), ranked AS (
             SELECT *,ROW_NUMBER() OVER (PARTITION BY task_rev,runtime_id,op_id,turn_id
                 ORDER BY CASE WHEN kind='turn.completed' AND source='runtime' THEN 0
                               WHEN kind='turn.completed' THEN 1
                               WHEN kind='turn.unknown' THEN 2 ELSE 3 END,seq) AS rank
             FROM receipts
         )
         SELECT task_rev,runtime_id,op_id,turn_id,seq,source,kind FROM ranked
         WHERE rank=1 ORDER BY seq DESC LIMIT ?4"
    ));
    let mut rows = db!(query.query(params![
        task,
        generation,
        attempt,
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64,
        core::limits::NATIVE_PROGRESS_STALLED_REASON,
    ]));
    let mut turns = Vec::new();
    while let Some(row) = db!(rows.next()) {
        if turns.len() == MAX_ATTEMPT_USAGE_TURNS {
            return Ok((turns, true));
        }
        turns.push(TaskTurnReceipt {
            task_rev: db!(row.get(0)),
            runtime_id: db!(row.get(1)),
            op_id: db!(row.get(2)),
            turn_id: db!(row.get(3)),
            event_seq: db!(row.get(4)),
            source: db!(row.get(5)),
            kind: db!(row.get(6)),
        });
    }
    Ok((turns, false))
}

fn task_stop_wip_receipts(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
) -> Result<(Vec<core::api::TaskStopWipReceipt>, bool)> {
    use eliot_core::api::{
        MAX_ATTEMPT_USAGE_TURNS, TaskStopProofKind, TaskStopStatus, TaskStopWipReceipt,
    };

    let mut query = db!(conn.prepare_cached(
        "SELECT scope_json,state,updated_at,wip_json,json_extract(wip_json,'$.scan') FROM task_runtime_intents
         WHERE task_id=?1 AND gen=?2 AND attempt_id=?3 AND kind='stop' AND wip_json IS NOT NULL
         ORDER BY updated_at DESC,op_id DESC LIMIT ?4"
    ));
    let mut rows = db!(query.query(params![
        task,
        generation,
        attempt,
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64,
    ]));
    let mut receipts = Vec::new();
    while let Some(row) = db!(rows.next()) {
        if receipts.len() == MAX_ATTEMPT_USAGE_TURNS {
            return Ok((receipts, true));
        }
        let scope: String = db!(row.get(0));
        let status: TaskStopStatus = db!(read_task_enum(row, 1));
        let settled_at_ms: i64 = db!(row.get(2));
        let wip_json: String = db!(row.get(3));
        let scope: CommandScope = runtime::decode_runtime_json(&scope)?;
        let wip = decode_wip(&wip_json)?;
        receipts.push(TaskStopWipReceipt {
            scope,
            status,
            proof_kind: TaskStopProofKind::ProcessExited,
            settled_at_ms,
            reference: wip.reference(),
            parent_oid: wip.parent,
            commit_oid: wip.commit,
            scan: db!(row.get::<_, Option<String>>(4))
                .as_deref()
                .map(runtime::decode_runtime_json)
                .transpose()?
                .unwrap_or_default(),
        });
    }
    Ok((receipts, false))
}

fn task_attempt_usage_turns(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
    route: &AcceptedRouteBinding,
    active_turn: Option<&str>,
) -> Result<(
    core::api::AttemptUsageTotals,
    Vec<core::api::UsageTurn>,
    bool,
)> {
    use super::usage::{TURN_COUNTERS, counter_totals, turn_counter};
    use eliot_core::api::{
        AttemptUsageTotals, MAX_ATTEMPT_USAGE_TURNS, TurnCounterTotals, UsageCost, UsageTurn,
    };
    use eliot_core::{TurnOutcome, TurnState, TurnUsage};

    let mut query = db!(conn.prepare_cached(
        "WITH ranked AS (
             SELECT seq,ROW_NUMBER() OVER (PARTITION BY runtime_id,json_extract(data,'$.turn_id')
                 ORDER BY CASE WHEN kind='turn.completed' AND source='runtime' THEN 0
                               WHEN kind='turn.completed' THEN 1
                               WHEN kind='turn.unknown' THEN 2 ELSE 3 END,seq) AS rank
             FROM events INDEXED BY events_task_turn_progress
             WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3
               AND task_id IS NOT NULL AND family IN ('turn','message','tool','request') AND family='turn'
               AND ((source='runtime' AND native_id IS NOT NULL)
                    OR (source IN ('native_readback','runtime_exit') AND kind='turn.completed')
                    OR (source='daemon' AND kind='turn.unknown' AND json_extract(data,'$.reason')=?4))
               AND kind IN ('turn.started','turn.completed','turn.unknown')
               AND json_type(data,'$.turn_id')='text' AND json_extract(data,'$.turn_id')<>''
         ), recent AS (
             SELECT seq FROM ranked WHERE rank=1 ORDER BY seq DESC LIMIT ?5
         )
         SELECT e.kind,json_extract(e.data,'$.turn_id'),e.data,e.seq,e.runtime_id,e.task_rev,
                json_extract(e.data,'$.scope.op_id')
         FROM recent JOIN events e USING(seq) ORDER BY e.seq DESC"
    ));
    let mut rows = db!(query.query(params![
        task,
        generation,
        attempt,
        core::limits::NATIVE_PROGRESS_STALLED_REASON,
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64,
    ]));
    let mut totals = AttemptUsageTotals::default();
    let mut sums = [0; TURN_COUNTERS];
    let mut supplied = [0; TURN_COUNTERS];
    let mut turns = Vec::new();
    let mut turns_truncated = false;
    while let Some(row) = db!(rows.next()) {
        if turns.len() == MAX_ATTEMPT_USAGE_TURNS {
            turns_truncated = true;
            break;
        }
        let kind: String = db!(row.get(0));
        let turn_id: String = db!(row.get(1));
        let data: Value = runtime::decode_runtime_json(&db!(row.get::<_, String>(2)))?;
        let state = match kind.as_str() {
            "turn.completed" => TurnState::Completed,
            "turn.started" if active_turn == Some(turn_id.as_str()) => TurnState::Running,
            _ => TurnState::Unknown,
        };
        let usage_incomplete = data["usage_incomplete"] == true;
        let mut usage: Option<TurnUsage> = if usage_incomplete {
            None
        } else {
            serde_json::from_value(data["usage"].clone()).ok()
        };
        if !usage_incomplete
            && let (Some(runtime_id), Some(source_revision), Some(op_id)) = (
                db!(row.get::<_, Option<String>>(4)),
                db!(row.get::<_, Option<i64>>(5)),
                db!(row.get::<_, Option<String>>(6)),
            )
        {
            let terminal: i64 = db!(row.get(3));
            let mut reports = db!(conn.prepare_cached(
                "SELECT json_extract(data,'$.usage') FROM events INDEXED BY events_task_turn_progress
                 WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3 AND runtime_id=?4 AND native_id IS NOT NULL
                   AND task_id IS NOT NULL AND family IN ('turn','message','tool','request')
                   AND source='runtime' AND family='turn' AND kind='turn.usage' AND seq>?5
                   AND task_rev=?6 AND json_extract(data,'$.scope.op_id')=?7
                   AND json_extract(data,'$.turn_id')=?8
                 ORDER BY seq"
            ));
            let mut reports = db!(reports.query(params![
                task,
                generation,
                attempt,
                runtime_id,
                terminal,
                source_revision,
                op_id,
                turn_id
            ]));
            while let Some(report) = db!(reports.next()) {
                let report: String = db!(report.get(0));
                usage
                    .get_or_insert_default()
                    .merge_late(decode_reported_turn_usage(&report)?);
            }
        }
        let mut cost = UsageCost::from_reported(usage.as_ref());
        if cost == UsageCost::Unknown
            && state == TurnState::Completed
            && let Some(usd) = task_turn_cost(conn, route, usage.as_ref())?
        {
            cost = UsageCost::Estimate { usd };
        }
        if state == TurnState::Completed {
            totals.terminal_turns += 1;
            if let Some(usage) = &usage {
                for index in 0..TURN_COUNTERS {
                    if let Some(value) = turn_counter(usage, index).filter(|value| *value >= 0) {
                        sums[index] += i128::from(value);
                        supplied[index] += 1;
                    }
                }
            }
            match &cost {
                UsageCost::Estimate { usd } => *totals.estimated_usd.get_or_insert(0.0) += usd,
                UsageCost::Provider { amount, unit } if unit.eq_ignore_ascii_case("usd") => {
                    *totals.billed_usd.get_or_insert(0.0) += amount;
                }
                _ => totals.unpriced_turns += 1,
            }
        } else if state == TurnState::Unknown {
            totals.unresolved_turns += 1;
        }
        let outcome = (state == TurnState::Completed).then(|| {
            data["outcome"]
                .as_str()
                .and_then(TurnOutcome::parse)
                .unwrap_or_else(|| {
                    TurnOutcome::classify_legacy_status_for_harness(
                        &route.harness,
                        data["status"].as_str(),
                    )
                })
        });
        let model = data["effective_model"]
            .as_str()
            .filter(|model| !model.trim().is_empty())
            .map(ToOwned::to_owned);
        turns.push(UsageTurn {
            turn_id,
            state,
            outcome,
            model,
            tokens: TurnCounterTotals::from_reported(usage.as_ref()),
            cost,
        });
    }
    totals.tokens = counter_totals(&sums, &supplied);
    totals.usd_complete = totals.terminal_turns != 0
        && totals.unpriced_turns == 0
        && totals.unresolved_turns == 0
        && totals.billed_usd.is_none_or(f64::is_finite)
        && totals.estimated_usd.is_none_or(f64::is_finite);
    totals.billed_usd = totals.billed_usd.filter(|usd| usd.is_finite());
    totals.estimated_usd = totals.estimated_usd.filter(|usd| usd.is_finite());
    totals.recent_only = turns_truncated;
    Ok((totals, turns, turns_truncated))
}

fn task_native_child_turns(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
    active: bool,
) -> Result<(Vec<core::api::NativeChildUsageTurn>, bool, bool)> {
    use eliot_core::{TurnState, api::MAX_ATTEMPT_USAGE_TURNS};

    let mut query = db!(conn.prepare_cached(
        "WITH snapshots AS (
             SELECT data,seq,ROW_NUMBER() OVER (child_turn ORDER BY seq DESC) AS rank,
               MAX(json_type(data,'$.usage_incomplete') IS 'true') OVER child_turn AS incomplete
             FROM events INDEXED BY events_task_turn_progress
             WHERE task_id=?1 AND task_gen=?2 AND attempt_id=?3
               AND family IN ('turn','message','tool','request') AND family='turn'
               AND source='runtime' AND kind='turn.native_child_usage'
             WINDOW child_turn AS (PARTITION BY
               json_extract(data,'$.child_session_id'),json_extract(data,'$.child_turn_id'))
         )
         SELECT data,incomplete,MAX(incomplete) OVER ()
         FROM snapshots WHERE rank=1
         ORDER BY json_extract(data,'$.usage_frame') DESC,seq DESC LIMIT ?4"
    ));
    let mut rows = db!(query.query(params![
        task,
        generation,
        attempt,
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64
    ]));
    let mut turns = Vec::new();
    let mut usage_incomplete = false;
    while let Some(row) = db!(rows.next()) {
        if turns.len() == MAX_ATTEMPT_USAGE_TURNS {
            return Ok((turns, true, usage_incomplete));
        }
        let mut data: Value = runtime::decode_runtime_json(&db!(row.get::<_, String>(0)))?;
        if db!(row.get::<_, bool>(1)) {
            data["usage_incomplete"] = Value::Bool(true);
        }
        usage_incomplete = db!(row.get(2));
        let mut child = native_child_usage_turn(&data)?;
        if !active && child.turn.state == TurnState::Running {
            child.turn.state = TurnState::Unknown;
        }
        turns.push(child);
    }
    Ok((turns, false, usage_incomplete))
}

pub(crate) fn native_child_usage_turn(data: &Value) -> Result<core::api::NativeChildUsageTurn> {
    use eliot_core::{
        TurnOutcome, TurnState, TurnUsage,
        api::{NativeChildUsageTurn, TurnCounterTotals, UsageCost, UsageTurn},
    };

    let invalid = || Error::new(ErrorCode::Invalid, "Task native child usage is malformed");
    let text = |key| {
        data[key]
            .as_str()
            .filter(|value| {
                !value.trim().is_empty()
                    && value.len() <= 256
                    && !value.chars().any(char::is_control)
            })
            .map(ToOwned::to_owned)
    };
    let state =
        serde_json::from_value::<TurnState>(data["state"].clone()).map_err(|_| invalid())?;
    let outcome = serde_json::from_value::<Option<TurnOutcome>>(data["outcome"].clone())
        .map_err(|_| invalid())?;
    if state != TurnState::Completed
        && outcome.is_some_and(|outcome| outcome != TurnOutcome::Unknown)
    {
        return Err(invalid());
    }
    let usage = serde_json::from_value::<Option<TurnUsage>>(data["usage"].clone())
        .map_err(|_| invalid())?;
    let usage = usage.as_ref().filter(|_| data["usage_incomplete"] != true);
    let model = text("effective_model");
    if model.is_none() && !data["effective_model"].is_null() {
        return Err(invalid());
    }
    Ok(NativeChildUsageTurn {
        child_session_id: text("child_session_id").ok_or_else(invalid)?,
        parent_turn_id: text("turn_id").ok_or_else(invalid)?,
        turn: UsageTurn {
            turn_id: text("child_turn_id").ok_or_else(invalid)?,
            state,
            outcome,
            model,
            tokens: TurnCounterTotals::from_reported(usage),
            cost: UsageCost::from_reported(usage),
        },
    })
}
