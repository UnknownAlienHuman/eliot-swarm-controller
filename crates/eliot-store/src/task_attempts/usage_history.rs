use super::*;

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
            "SELECT a.attempt_id,a.gen,a.route_binding_json,g.active_turn,
                    0,
                    a.status IN ('starting','running','stopping'),
                    COALESCE((SELECT SUM(MAX(0,completed_at-started_at)) FROM turns WHERE agent=g.id),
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
                       AND json_extract(e.data,'$.scope.attempt_id')=+a.attempt_id))
             ,CASE WHEN g.id IS NOT NULL THEN 'a'||g.id END
             FROM task_attempts a
             LEFT JOIN agents g ON g.attempt_id=a.attempt_id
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
            let route: AcceptedRouteBinding = tasks::decode(&db!(row.get::<_, String>(2)))?;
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
            let agent_id: Option<String> = db!(row.get(7));
            let (mut totals, turns, turns_truncated) = task_attempt_usage_turns(
                conn,
                task_id,
                generation,
                &attempt_id,
                agent_id.as_deref(),
                &route,
                active_turn.as_deref(),
            )?;
            let (native_child_turns, native_child_turns_truncated, child_usage_incomplete) =
                task_native_child_turns(
                    conn,
                    task_id,
                    generation,
                    &attempt_id,
                    agent_id.as_deref(),
                    active,
                )?;
            totals.usd_complete &= !child_usage_incomplete;
            attempts.push(AttemptUsage {
                attempt_id,
                generation,
                wall_ms,
                reservation_unresolved,
                totals,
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
            "SELECT a.attempt_id,a.gen,a.authorized_rev,a.role,a.status,
                    COALESCE(g.native_scope,a.history->>'native_scope'),
                    COALESCE(g.native_ref,a.history->>'native_ref'),
                    COALESCE(a.history->'sources','[]'),COALESCE(a.history->'wips','[]')
             FROM task_attempts a LEFT JOIN agents g ON g.attempt_id=a.attempt_id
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
            let mut source_receipts: Vec<core::api::TaskRuntimeSourceReceipt> =
                tasks::decode(&db!(row.get::<_, String>(7)))?;
            let source_receipts_truncated =
                source_receipts.len() > core::api::MAX_ATTEMPT_USAGE_TURNS;
            source_receipts.truncate(core::api::MAX_ATTEMPT_USAGE_TURNS);
            let (turns, turns_truncated) =
                task_turn_receipts(conn, task_id, generation, &attempt_id)?;
            let mut stop_wips: Vec<core::api::TaskStopWipReceipt> =
                tasks::decode(&db!(row.get::<_, String>(8)))?;
            let stop_wips_truncated = stop_wips.len() > core::api::MAX_ATTEMPT_USAGE_TURNS;
            stop_wips.reverse();
            stop_wips.truncate(core::api::MAX_ATTEMPT_USAGE_TURNS);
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
               AND (agent IS NOT NULL OR (source='runtime' AND native_id IS NOT NULL)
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

fn task_attempt_usage_turns(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
    agent_id: Option<&str>,
    route: &AcceptedRouteBinding,
    active_turn: Option<&str>,
) -> Result<(
    core::api::AttemptUsageTotals,
    Vec<core::api::UsageTurn>,
    bool,
)> {
    use eliot_core::api::{
        AttemptUsageTotals, MAX_ATTEMPT_USAGE_TURNS, TurnCounterTotals, UsageCost, UsageTurn,
    };
    use eliot_core::{TurnOutcome, TurnState, TurnUsage};

    let mut query = db!(conn.prepare_cached(
        "SELECT turn_id,state,status,outcome,usage,effective_model FROM (
           SELECT turn_id,state,status,outcome,usage,effective_model,COALESCE(started_at,completed_at,0) AS at
           FROM turns WHERE agent=?1
           UNION ALL
           SELECT json_extract(data,'$.turn_id'),CASE kind WHEN 'turn.completed' THEN 'completed' ELSE 'unknown' END,
             json_extract(data,'$.status'),json_extract(data,'$.outcome'),json_extract(data,'$.usage'),
             json_extract(data,'$.effective_model'),ts
           FROM events INDEXED BY events_task_turn_progress
           WHERE agent IS NULL AND task_id=?2 AND task_gen=?3 AND attempt_id=?4
             AND family IN ('turn','message','tool','request') AND family='turn'
             AND kind IN ('turn.completed','turn.unknown') AND json_type(data,'$.turn_id')='text'
        ) ORDER BY at DESC,turn_id DESC LIMIT ?5"
    ));
    let mut rows = db!(query.query(params![
        agent_id.map(parse_agent_id).transpose()?,
        task,
        generation,
        attempt,
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64
    ]));
    let mut totals = AttemptUsageTotals {
        usd_complete: true,
        ..Default::default()
    };
    let mut turns = Vec::new();
    let mut turns_truncated = false;
    while let Some(row) = db!(rows.next()) {
        if turns.len() == MAX_ATTEMPT_USAGE_TURNS {
            turns_truncated = true;
            break;
        }
        let turn_id: String = db!(row.get(0));
        let stored_state: String = db!(row.get(1));
        let state = match stored_state.as_str() {
            "completed" => TurnState::Completed,
            "running" if active_turn == Some(turn_id.as_str()) => TurnState::Running,
            _ => TurnState::Unknown,
        };
        let status: Option<String> = db!(row.get(2));
        let saved_outcome: Option<String> = db!(row.get(3));
        let usage: Option<TurnUsage> = db!(row.get::<_, Option<String>>(4))
            .map(|value| decode_reported_turn_usage(&value))
            .transpose()?;
        let mut cost = UsageCost::from_reported(usage.as_ref());
        if cost == UsageCost::Unknown
            && state == TurnState::Completed
            && let Some(usd) = task_turn_cost(conn, route, usage.as_ref())?
        {
            cost = UsageCost::Estimate { usd };
        }
        let tokens = TurnCounterTotals::from_reported(usage.as_ref());
        if state == TurnState::Completed {
            totals.terminal_turns += 1;
            totals.unknown |= tokens == TurnCounterTotals::default();
            totals.tokens.add(&tokens);
            match &cost {
                UsageCost::Estimate { usd } => *totals.estimated_usd.get_or_insert(0.0) += usd,
                UsageCost::Provider { amount, unit } if unit.eq_ignore_ascii_case("usd") => {
                    *totals.billed_usd.get_or_insert(0.0) += amount;
                }
                _ => totals.usd_complete = false,
            }
        } else {
            totals.unknown = true;
            totals.usd_complete &= state != TurnState::Unknown;
        }
        let outcome = (state == TurnState::Completed).then(|| {
            saved_outcome
                .as_deref()
                .and_then(TurnOutcome::parse)
                .unwrap_or_else(|| {
                    TurnOutcome::classify_legacy_status_for_harness(
                        &route.harness,
                        status.as_deref(),
                    )
                })
        });
        let model: Option<String> = db!(row.get(5));
        let model = model
            .as_deref()
            .filter(|model| !model.trim().is_empty())
            .map(ToOwned::to_owned);
        turns.push(UsageTurn {
            turn_id,
            state,
            outcome,
            model,
            tokens,
            cost,
        });
    }
    totals.usd_complete &= totals.terminal_turns != 0
        && totals.billed_usd.is_none_or(f64::is_finite)
        && totals.estimated_usd.is_none_or(f64::is_finite);
    totals.billed_usd = totals.billed_usd.filter(|usd| usd.is_finite());
    totals.estimated_usd = totals.estimated_usd.filter(|usd| usd.is_finite());
    Ok((totals, turns, turns_truncated))
}

fn task_native_child_turns(
    conn: &Connection,
    task: &str,
    generation: i64,
    attempt: &str,
    agent_id: Option<&str>,
    active: bool,
) -> Result<(Vec<core::api::NativeChildUsageTurn>, bool, bool)> {
    use eliot_core::{TurnState, api::MAX_ATTEMPT_USAGE_TURNS};

    let mut query = db!(conn.prepare_cached(
        "WITH child_events AS (
             SELECT data,seq FROM events INDEXED BY events_agent
             WHERE agent=?5 AND family='turn' AND kind='turn.native_child_usage'
             UNION ALL
             SELECT data,seq FROM events INDEXED BY events_task_turn_progress
             WHERE agent IS NULL AND task_id=?1 AND task_gen=?2 AND attempt_id=?3
               AND family IN ('turn','message','tool','request') AND family='turn'
               AND kind='turn.native_child_usage'
         ), snapshots AS (
             SELECT data,seq,ROW_NUMBER() OVER (child_turn ORDER BY seq DESC) AS rank,
               MAX(json_type(data,'$.usage_incomplete') IS 'true') OVER child_turn AS incomplete
             FROM child_events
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
        (MAX_ATTEMPT_USAGE_TURNS + 1) as i64,
        agent_id.map(parse_agent_id).transpose()?
    ]));
    let mut turns = Vec::new();
    let mut usage_incomplete = false;
    while let Some(row) = db!(rows.next()) {
        if turns.len() == MAX_ATTEMPT_USAGE_TURNS {
            return Ok((turns, true, usage_incomplete));
        }
        let mut data: Value = tasks::decode(&db!(row.get::<_, String>(0)))?;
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
