//! Task turn evidence, route failures and provider waits.
use super::*;

pub(crate) fn task_route_hold_on(
    conn: &Connection,
    binding: &core::AcceptedRouteBinding,
    command: Option<&core::CommandScope>,
) -> Result<Option<(String, Option<i64>)>> {
    let route = binding.scope()?;
    let account = core::AcceptedRouteBinding::account_scope(&binding.account_id);
    conn.query_row(
        "SELECT scope,retry_after FROM provider_holds
         WHERE (scope IN (?1,?2) OR mapped_scope IN (?1,?2))
           AND NOT EXISTS (
             SELECT 1 FROM task_runtime_intents probe
             JOIN tasks t ON t.id=probe.task_id AND t.rev=probe.rev AND t.gen=probe.gen
                 AND t.current_attempt_id=probe.attempt_id AND t.status='running'
             WHERE probe.op_id=provider_holds.task_probe_op AND probe.scope_json=?3
               AND probe.state IN ('planned','sending','applied')
           )
         ORDER BY CASE WHEN scope=?1 OR mapped_scope=?1 THEN 0 ELSE 1 END,
                  scope LIMIT 1",
        params![route, account, command.map(encode_json).transpose()?],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()
    .map_err(sql_error!())
}

pub(crate) fn task_probe_scope_on(connection: &Connection, op: &str) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT scope FROM provider_holds WHERE task_probe_op=?1",
            [op],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

pub(crate) fn task_probe_policy(connection: &Connection) -> Result<core::api::ProbeDefinition> {
    if let Some(policy) = crate::definitions::routes(connection)?
        .definition
        .and_then(|routes| routes.probe)
    {
        return Ok(policy);
    }
    serde_json::from_value(json!({})).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Default provider probe policy is invalid",
        )
    })
}

pub(crate) fn task_probe_at(now: i64, failures: u32, policy: &core::api::ProbeDefinition) -> i64 {
    let multiplier = 1_u64.checked_shl(failures).unwrap_or(u64::MAX);
    let minutes = policy
        .probe_min
        .saturating_mul(multiplier)
        .min(policy.probe_max_min);
    now.saturating_add(i64::try_from(minutes.saturating_mul(60_000)).unwrap_or(i64::MAX))
}

#[derive(serde::Deserialize)]
pub(crate) struct TaskTurnOutcome {
    pub(crate) scope: core::CommandScope,
    pub(super) runtime_id: String,
    pub(super) current: bool,
    turn_id: String,
    pub(crate) outcome: core::TurnOutcome,
    pub(super) origin: Option<String>,
    pub(super) provider_restriction: Option<ProviderRestriction>,
    #[serde(default)]
    pub(super) native_error: Option<TaskNativeError>,
}

/// The bounded diagnostic the adapter attached to a failed native turn.
#[derive(serde::Deserialize)]
pub(crate) struct TaskNativeError {
    #[serde(default)]
    pub(crate) code: Option<String>,
    #[serde(default)]
    pub(crate) message: Option<String>,
}

impl TaskTurnOutcome {
    pub(crate) fn turn_id(&self) -> &str {
        &self.turn_id
    }

    /// Only the adapter's structured `cyber_policy` code qualifies; text never does.
    pub(crate) fn cyber_policy_refusal(&self) -> Option<&TaskNativeError> {
        self.native_error.as_ref().filter(|error| {
            self.outcome == core::TurnOutcome::Failure
                && error.code.as_deref() == Some(core::CYBER_POLICY_REFUSAL)
        })
    }

    /// A provider policy refusal classifies the request, not the route. A
    /// cyber code recorded under the earlier `provider` origin is the same fact.
    pub(super) fn provider_policy_refusal(&self) -> bool {
        self.outcome == core::TurnOutcome::Failure
            && (self.origin.as_deref() == Some(core::FailureOrigin::ProviderPolicy.as_str())
                || self.cyber_policy_refusal().is_some())
    }

    pub(super) fn provider_restriction(&self) -> Option<&ProviderRestriction> {
        self.provider_restriction.as_ref().filter(|restriction| {
            self.origin.as_deref() == Some("provider") && restriction.validate().is_ok()
        })
    }

    pub(super) fn local_failure(&self) -> bool {
        // A bare Harness origin also labels unmapped native errors.
        self.outcome == core::TurnOutcome::Failure
            && (self.origin.as_deref() == Some("local")
                || matches!(
                    self.origin.as_deref().and_then(core::FailureOrigin::parse),
                    Some(
                        core::FailureOrigin::Swarm
                            | core::FailureOrigin::HarnessContractMismatch
                            | core::FailureOrigin::Environment
                    )
                )
                || self
                    .native_error
                    .as_ref()
                    .and_then(|error| error.code.as_deref())
                    == Some("model_mismatch"))
    }

    /// An ambiguous provider 429 carries no structured class, so it proves
    /// no Hold of its own. It is still a failed turn of its route and
    /// counts toward the route breaker like any other classless failure.
    /// Only the structured `native_error.code` selects this, never text.
    fn ambiguous_provider_turn(&self) -> bool {
        self.outcome == core::TurnOutcome::Failure
            && self.origin.as_deref() == Some("provider")
            && self.provider_restriction.is_none()
            && self
                .native_error
                .as_ref()
                .and_then(|error| error.code.as_deref())
                == Some(core::CODEX_AMBIGUOUS_RESPONSE_429)
    }

    fn breaker_failure(&self) -> bool {
        self.outcome == core::TurnOutcome::Failure
            && self.provider_restriction.is_none()
            && (self.origin.as_deref() != Some("provider") || self.ambiguous_provider_turn())
            && !self.provider_policy_refusal()
            && !self.local_failure()
    }
}

pub(crate) enum TaskProviderTransition {
    Held {
        scope: String,
        attempt: core::CommandScope,
    },
    AuxHeld {
        scope: core::CommandScope,
    },
    /// A per-request cyber-policy refusal of a current Task turn. It
    /// says nothing about the route's availability, so no Hold is written.
    CyberRefused {
        scope: core::CommandScope,
        auxiliary_route: Option<String>,
    },
    ProbeSucceeded,
}

// Item 2 admits these immutable facts from an authenticated Runtime. A start
// receipt only identifies the turn to read back. It supplies no outcome.
pub(crate) fn read_task_turn_outcomes(
    connection: &Connection,
) -> Result<Vec<(i64, TaskTurnOutcome)>> {
    let after = connection
        .query_row(
            "SELECT seq FROM task_provider_cursor WHERE id=1",
            [],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .map_err(sql_error!())?
        .unwrap_or_default();
    // A non-retrying structured refusal settles the provider request only.
    // Never manufacture a turn terminal or close an unknown Runtime effect.
    let mut statement = connection
        .prepare_cached(
            "SELECT seq,data FROM events WHERE seq>?1 AND kind='turn.completed'
          AND source='runtime' AND task_id IS NOT NULL AND native_id IS NOT NULL
         UNION ALL
         SELECT seq,json_set(data,'$.outcome','failure') FROM events
          WHERE seq>?1 AND kind='turn.notice' AND source='runtime'
            AND task_id IS NOT NULL AND native_id IS NOT NULL AND current=1
            AND json_extract(data,'$.kind')='error' AND json_extract(data,'$.origin')='provider'
            AND json_type(data,'$.will_retry')='false'
            AND json_type(data,'$.provider_restriction')='object'
         ORDER BY seq LIMIT 128",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([after], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql_error!())?;
    rows.map(|row| {
        let (seq, raw) = row.map_err(sql_error!())?;
        let outcome = serde_json::from_str(&raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Committed Task turn outcome is invalid",
            )
        })?;
        Ok((seq, outcome))
    })
    .collect()
}

pub(crate) fn task_turn_start_receipt_pending(
    tx: &Connection,
    turn: &TaskTurnOutcome,
) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_runtime_intents i
         JOIN task_attempt_custody c ON c.attempt_id=i.attempt_id
         JOIN tasks t ON t.id=i.task_id
         WHERE i.op_id=?1 AND ((c.turn_start_state='sending' AND c.turn_id IS NULL)
           OR (c.turn_id<>?3 AND EXISTS (SELECT 1 FROM task_detector_steers s
               WHERE s.attempt_id=i.attempt_id AND s.state='sending')))
           AND t.current_attempt_id=i.attempt_id AND t.rev=?2
           AND c.process_identity_json IS NOT NULL AND c.stop_proof_json IS NULL)",
        params![turn.runtime_id, turn.scope.rev, turn.turn_id],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(crate) fn record_task_launch_hold_tx(
    tx: &Transaction<'_>,
    task: &str,
    route: &core::AcceptedRouteBinding,
    kind: ProviderRestrictionKind,
    spawn_refused: bool,
    now: i64,
) -> Result<Change<String>> {
    let mut scope = route.scope()?;
    if !matches!(
        kind,
        ProviderRestrictionKind::Auth | ProviderRestrictionKind::ModelRemoved
    ) && let Some((blocking, _)) = task_route_hold_on(tx, route, None)?
        && blocking != scope
    {
        let probing_exact_route: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM provider_holds
                           WHERE scope=?1 AND mapped_scope=?2 AND probe_command IS NOT NULL)",
                params![blocking, scope],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if !probing_exact_route {
            return Ok(Change {
                value: blocking,
                events: Vec::new(),
            });
        }
        scope = blocking;
    }
    // A local spawn failure has no provider endpoint to probe.
    let retry_after = if spawn_refused {
        let refused_starts = tx
            .query_row(
                "SELECT COUNT(*) FROM task_runtime_intents
             WHERE task_id=?1 AND kind='start' AND state='refused'",
                [task],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        Some(next_automatic_probe_at(now, refused_starts))
    } else {
        None
    };
    let restriction = ProviderRestriction {
        kind,
        retry_after,
        code: Some(kind.as_str().to_owned()),
        http_status: None,
    };
    let policy = task_probe_policy(tx)?;
    let evidence = TaskHoldEvidence {
        kind,
        restriction: Some(&restriction),
        terminal_seq: None,
    };
    let event = record_task_hold_tx(tx, &scope, route, evidence, &policy, now)?;
    Ok(Change {
        value: scope,
        events: event.into_iter().collect(),
    })
}

pub(crate) fn settle_absent_task_probe_tx(
    tx: &Transaction<'_>,
    hold: &str,
    scope: &core::CommandScope,
    now: i64,
) -> Result<core::Event> {
    reschedule_task_probe_tx(tx, hold, scope, false, &task_probe_policy(tx)?, now, None)
}

pub(crate) fn apply_task_turn_outcome_tx(
    tx: &Transaction<'_>,
    seq: i64,
    outcome: &TaskTurnOutcome,
    policy: &core::api::ProbeDefinition,
    now: i64,
) -> Result<Change<Option<TaskProviderTransition>>> {
    let scope = &outcome.scope;
    // MIN(seq) otherwise favors walking all turn.started events in seq order.
    let route: Option<(String, bool, bool, i64, Option<i64>, bool)> = tx.query_row(
        "SELECT a.route_binding_json,
           t.status='running' AND a.role='executor' AND t.rev=?6 AND t.gen=i.gen
             AND t.current_attempt_id IS i.attempt_id AND a.authorized_rev=t.rev,
           a.role IN ('manager','reviewer','analyst') AND t.rev=?6 AND t.gen=i.gen
             AND t.current_attempt_id IS i.attempt_id AND a.authorized_rev=t.rev
             AND a.status='running' AND (
               (a.role='manager' AND t.status='held' AND t.held_reason='children')
               OR (a.role='reviewer' AND t.status='review')
               OR (a.role='analyst' AND t.status='held' AND t.held_reason='analysis')),
           i.created_at,
           (SELECT MIN(e.seq) FROM events e INDEXED BY events_task_runtime_native
            WHERE e.task_id=i.task_id AND e.task_gen=i.gen
            AND e.attempt_id=i.attempt_id AND e.runtime_id=i.op_id AND e.source='runtime'
            AND e.kind='turn.started' AND e.current=1 AND e.native_id IS NOT NULL
            AND json_extract(e.data,'$.turn_id')=?5),
           c.attempt_id IS NOT NULL
         FROM task_runtime_intents i
         JOIN task_attempts a ON a.task_id=i.task_id AND a.gen=i.gen AND a.attempt_id=i.attempt_id
         JOIN tasks t ON t.id=i.task_id
         LEFT JOIN task_attempt_custody c ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
           AND ((c.turn_id=?5 AND c.turn_start_state='applied')
             OR (c.turn_id IS NULL AND c.turn_start_state='unknown' AND ?7=i.op_id
               AND EXISTS(SELECT 1 FROM provider_holds WHERE task_probe_op=i.op_id)))
         WHERE i.op_id=?1 AND i.task_id=?2 AND i.gen=?3 AND i.attempt_id=?4 AND i.kind='start'",
        params![outcome.runtime_id, scope.task, scope.r#gen, scope.attempt_id,
            outcome.turn_id, scope.rev, scope.op_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
    ).optional().map_err(sql_error!())?;
    let Some((route, current, auxiliary, started_at, start_seq, bound)) = route else {
        return Ok(Change {
            value: None,
            events: Vec::new(),
        });
    };
    let route = decode_task_route(&route)?;
    let route_scope = route.scope()?;
    // The frozen start identifies the route even after a report or done
    // advances custody. Only the streak, not a Hold, can be cleared here.
    let success =
        outcome.outcome == core::TurnOutcome::Success && outcome.provider_restriction.is_none();
    if success {
        tx.execute(writes::CLEAR_ROUTE_STREAK, [&route_scope])
            .map_err(sql_error!())?;
    }
    if !bound {
        return Ok(Change::without_events(None));
    }
    if outcome.runtime_id == scope.op_id
        && let Some(held) = task_probe_scope_on(tx, &scope.op_id)?
    {
        return settle_task_provider_probe_tx(tx, &held, outcome, policy, now);
    }
    if !outcome.current || !(current || auxiliary) {
        return Ok(Change {
            value: None,
            events: Vec::new(),
        });
    }
    if success {
        let events = match start_seq {
            Some(start) => {
                clear_hold_after_route_success(tx, &route_scope, started_at, start, seq, now)?
            }
            None => Vec::new(),
        };
        return Ok(Change {
            value: None,
            events,
        });
    }
    if outcome.provider_policy_refusal() {
        // Never an outage, Hold or breaker failure: other Tasks on this route
        // stay unaffected. Auxiliary roles keep their ordinary failed-turn
        // path; only an executor cyber refusal continues on a fallback.
        return Ok(Change {
            value: outcome
                .cyber_policy_refusal()
                .map(|_| TaskProviderTransition::CyberRefused {
                    scope: scope.clone(),
                    auxiliary_route: auxiliary.then_some(route.route_id),
                }),
            events: Vec::new(),
        });
    }
    if outcome.local_failure() {
        return Ok(Change {
            value: None,
            events: Vec::new(),
        });
    }
    let restriction = outcome.provider_restriction();
    let kind = if outcome.outcome == core::TurnOutcome::Failure
        && outcome.origin.as_deref() == Some("provider")
        && restriction.is_none()
        && !outcome.ambiguous_provider_turn()
    {
        // A classless provider failure with a structured non-ambiguous code
        // infers an outage Hold. The ambiguous 429 below takes the breaker
        // path instead: no Hold of its own, one step toward the breaker.
        ProviderRestrictionKind::inferred_outage(
            outcome
                .native_error
                .as_ref()
                .and_then(|error| error.code.as_deref()),
        )
    } else if outcome.breaker_failure() {
        let count: i64 = tx
            .query_row(
                writes::INCREMENT_ROUTE_STREAK,
                params![
                    route_scope,
                    i64::try_from(policy.breaker_turns).unwrap_or(i64::MAX)
                ],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        (u64::try_from(count).unwrap_or_default() >= policy.breaker_turns)
            .then_some(ProviderRestrictionKind::Breaker)
    } else {
        tx.execute(writes::CLEAR_ROUTE_STREAK, [&route_scope])
            .map_err(sql_error!())?;
        restriction.map(|restriction| restriction.kind)
    };
    let Some(kind) = kind else {
        return Ok(Change {
            value: None,
            events: Vec::new(),
        });
    };
    let evidence = TaskHoldEvidence {
        kind,
        restriction,
        terminal_seq: Some(seq),
    };
    let event = record_task_hold_tx(tx, &route_scope, &route, evidence, policy, now)?;
    let transition = if auxiliary {
        TaskProviderTransition::AuxHeld {
            scope: scope.clone(),
        }
    } else {
        TaskProviderTransition::Held {
            scope: route_scope,
            attempt: scope.clone(),
        }
    };
    Ok(Change {
        value: Some(transition),
        events: event.into_iter().collect(),
    })
}

pub(crate) fn activate_task_provider_wait_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<Vec<core::Event>> {
    let projection: Option<(String, String)> = tx
        .query_row(
            "SELECT t.provider_wait_scope,a.route_binding_json
             FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
             WHERE t.id=?1 AND t.status='held' AND t.held_reason='provider'
               AND t.provider_wait_scope IS NOT NULL",
            [task],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((scope, route)) = projection else {
        return Ok(Vec::new());
    };
    let Some(hold) = get(tx, &scope)? else {
        return Ok(Vec::new());
    };
    let route = decode_task_route(&route)?;
    sync_hold_wait_tx(tx, &hold, Some(&route), now)?;
    Ok(Vec::new())
}

pub(crate) fn activate_task_manager_provider_wait_tx(
    tx: &Transaction<'_>,
    task: &str,
    now: i64,
) -> Result<bool> {
    let raw: Option<String> = tx
        .query_row(
            "SELECT a.route_binding_json FROM tasks t JOIN task_attempts a
           ON a.task_id=t.id AND a.gen=t.gen AND a.attempt_id=t.current_attempt_id
         WHERE t.id=?1 AND a.role='manager'",
            [task],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(raw) = raw else {
        return Ok(false);
    };
    let route = decode_task_route(&raw)?;
    let Some((scope, _)) = task_route_hold_on(tx, &route, None)? else {
        return Ok(false);
    };
    let Some(hold) = get(tx, &scope)? else {
        return Ok(false);
    };
    sync_hold_wait_tx(tx, &hold, Some(&route), now)?;
    Ok(true)
}

pub(crate) fn activate_task_route_hold_wait_tx(
    tx: &Transaction<'_>,
    scope: &str,
    now: i64,
) -> Result<()> {
    if let Some(hold) = get(tx, scope)? {
        sync_hold_wait_tx(tx, &hold, None, now)?;
    }
    Ok(())
}

impl Store {
    pub fn activate_task_manager_provider_wait(&mut self, task: &str, now: i64) -> Result<bool> {
        self.task_write(|tx| activate_task_manager_provider_wait_tx(tx, task, now))
    }
}

fn decode_task_route(raw: &str) -> Result<core::AcceptedRouteBinding> {
    serde_json::from_str(raw).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task Attempt route binding is invalid",
        )
    })
}

/// A Hold can also arrive through another Task, an Agent or quota readback.
/// Only the exact probe may continue on its held route. Use the current
/// authorized revision even if the Runtime started before an edit.
pub(crate) fn held_executors_on(conn: &Connection) -> Result<Vec<(core::CommandScope, String)>> {
    // No Hold means no executor can be held. Return before touching Attempts.
    if !db!(
        conn.query_row("SELECT EXISTS(SELECT 1 FROM provider_holds)", [], |row| row
            .get::<_, bool>(0),)
    ) {
        return Ok(Vec::new());
    }
    // Start from the small indexed side: running executor Attempts are rare,
    // so each tick walks the status partial index instead of scanning every
    // Attempt row with its route blob. Same joins and predicates as before;
    // the redundant IN list matches the partial index predicate verbatim,
    // which is what lets SQLite prove the index applies.
    let mut statement = db!(conn.prepare_cached(
        "SELECT i.op_id,t.id,t.rev,t.gen,a.attempt_id,a.route_binding_json
         FROM task_attempts a INDEXED BY task_attempts_account_occupied
         JOIN tasks t ON t.id=a.task_id AND t.gen=a.gen AND t.current_attempt_id=a.attempt_id
           AND t.rev=a.authorized_rev
         JOIN task_runtime_intents i ON i.op_id=(
             SELECT op_id FROM task_runtime_intents
              WHERE task_id=a.task_id AND gen=a.gen AND attempt_id=a.attempt_id
               AND kind='start' AND state='applied' ORDER BY created_at DESC,op_id DESC LIMIT 1)
         WHERE a.role='executor' AND a.status='running' AND t.status='running'
           AND a.status IN ('starting','running','stopping','lost')"
    ));
    let mut rows = db!(statement.query([]));
    let mut affected = Vec::new();
    while let Some(row) = db!(rows.next()) {
        let scope = core::CommandScope {
            op_id: db!(row.get(0)),
            task: db!(row.get(1)),
            rev: db!(row.get(2)),
            r#gen: db!(row.get(3)),
            attempt_id: db!(row.get(4)),
        };
        let binding = decode_task_route(&db!(row.get::<_, String>(5)))?;
        if let Some((hold, _)) = task_route_hold_on(conn, &binding, Some(&scope))? {
            affected.push((scope, hold));
        }
    }
    Ok(affected)
}

pub(super) fn has_intervening_task_refusal_tx(
    tx: &Transaction<'_>,
    hold: &ProviderHold,
    accepted_seq: i64,
    terminal_seq: i64,
) -> Result<bool> {
    let scope = hold.scope.as_str();
    let route_scope: String = tx
        .query_row(
            "SELECT COALESCE(mapped_scope,scope) FROM provider_holds WHERE scope=?1",
            [scope],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !route_scope.starts_with("route:") && !scope.starts_with("route:") {
        return Ok(false);
    }
    // Task maintenance may already have projected a refusal or tripped a
    // breaker. Use the original terminal sequence when the fact came from a
    // turn so delayed projection cannot turn older evidence into a new refusal.
    let projected: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM events
         WHERE kind='provider.hold_updated' AND source='daemon'
           AND seq>?1 AND seq<?2 AND json_extract(data,'$.task_route')=1
           AND json_extract(data,'$.scope') IN (?3,?4)
           AND COALESCE(json_extract(data,'$.task_terminal_seq'),seq)>?1)",
            params![accepted_seq, terminal_seq, scope, route_scope],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if projected {
        return Ok(true);
    }
    // A native Task terminal can be committed before the Hold projector
    // sees it. The authenticated event and frozen Attempt bind the refusal
    // to the exact route even in that window.
    let fences_breaker_evidence = matches!(
        hold.kind,
        ProviderRestrictionKind::Breaker | ProviderRestrictionKind::Outage
    );
    let mut statement = tx
        .prepare(
            "SELECT e.data,a.route_binding_json
         FROM events e JOIN task_attempts a
           ON a.task_id=e.task_id AND a.gen=e.task_gen AND a.attempt_id=e.attempt_id
         WHERE e.seq>?1 AND e.seq<?2 AND e.kind='turn.completed'
           AND e.source='runtime' AND e.native_id IS NOT NULL AND e.current=1
           AND (json_extract(e.data,'$.origin')='provider'
                OR (?3 AND json_extract(e.data,'$.outcome')='failure'))",
        )
        .map_err(sql_error!())?;
    let mut rows = statement
        .query(params![accepted_seq, terminal_seq, fences_breaker_evidence])
        .map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let raw_route: String = row.get(1).map_err(sql_error!())?;
        let observed_scope = decode_task_route(&raw_route)?.scope()?;
        if observed_scope != scope && observed_scope != route_scope {
            continue;
        }
        let raw: String = row.get(0).map_err(sql_error!())?;
        let outcome: TaskTurnOutcome = serde_json::from_str(&raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Committed Task turn outcome is invalid",
            )
        })?;
        let provider_refusal = outcome.origin.as_deref() == Some("provider")
            && !outcome.local_failure()
            && (outcome.outcome == core::TurnOutcome::Failure
                || outcome.provider_restriction().is_some());
        if !outcome.provider_policy_refusal()
            && (provider_refusal || (fences_breaker_evidence && outcome.breaker_failure()))
        {
            return Ok(true);
        }
    }
    Ok(false)
}
