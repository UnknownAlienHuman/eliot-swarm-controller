//! Provider Hold, route streak and Task cursor writes.
use super::*;

fn retired_text_quota_candidates(
    conn: &Connection,
    harness: &str,
) -> Result<Vec<(String, i64, Option<String>)>> {
    let mut statement = conn
        .prepare_cached(
            "SELECT scope, held_since, source FROM provider_holds
             WHERE kind = 'quota' AND retry_after IS NULL
               AND state = 'held' AND probe_command IS NULL
               AND probe_outcome_unknown = 0
             ORDER BY held_since, scope",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })
        .map_err(sql_error!())?;
    let mut candidates = Vec::new();
    for row in rows {
        let (scope, held_since, source) = row.map_err(sql_error!())?;
        if is_retired_text_quota_hold_attribution(
            conn,
            harness,
            &scope,
            held_since,
            source.as_deref(),
        )? {
            candidates.push((scope, held_since, source));
        }
    }
    Ok(candidates)
}

fn expired_provider_holds(
    conn: &Connection,
    now: i64,
    limit: usize,
) -> Result<Vec<(String, String, i64)>> {
    let mut statement = conn
        .prepare_cached(
            "SELECT scope, kind, retry_after FROM provider_holds
             WHERE state = 'held' AND kind IN ('rate_limit','quota','outage')
               AND task_probe_op IS NULL AND probe_outcome_unknown=0
               AND (mapped_scope IS NOT NULL OR NOT (
                  scope LIKE 'account:%' AND instr(substr(scope, 9), '.') = 0
               ))
               AND retry_after IS NOT NULL AND retry_after <= ?1
             ORDER BY retry_after, scope LIMIT ?2",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![now, limit as i64], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })
        .map_err(sql_error!())?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

pub(super) const INCREMENT_ROUTE_STREAK: &str =
    "INSERT INTO provider_route_streaks(scope,failed_turns) VALUES (?1,1)
             ON CONFLICT(scope) DO UPDATE SET failed_turns=MIN(failed_turns+1,?2)
             RETURNING failed_turns";
pub(super) const CLEAR_ROUTE_STREAK: &str = "DELETE FROM provider_route_streaks WHERE scope=?1";
pub(super) const CLAIM_SEND_PROBE: &str = "UPDATE provider_holds
             SET state = 'probing', probe_command = ?1, updated_at = ?2,
                 automatic_probes = automatic_probes + ?4
             WHERE scope = ?3 AND kind IN ('rate_limit','quota','outage','breaker')
               AND state = 'held' AND probe_command IS NULL
               AND task_probe_op IS NULL
               AND (retry_after IS NULL OR retry_after <= ?2)
               AND (?4 = 0 OR probe_outcome_unknown = 0)";
pub(super) const CLEAR_SUCCESSFUL_PROBE: &str = "DELETE FROM provider_holds
                     WHERE scope = ?1 AND state = 'probing' AND probe_command = ?2
                       AND updated_at = ?3
                       AND kind IN ('rate_limit','quota','outage','breaker')";

pub(crate) fn clear_deleted_probe_claims_tx(
    tx: &Transaction<'_>,
    now: i64,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE provider_holds SET probe_command=NULL, state='held', updated_at=?1 WHERE probe_command IN (SELECT id FROM deleted_commands)",
        [now],
    )
}

pub(crate) fn delete_verified_auth_holds_tx(
    tx: &Transaction<'_>,
    harness: &str,
) -> rusqlite::Result<Vec<String>> {
    let mut statement = tx.prepare(
        "DELETE FROM provider_holds WHERE kind='auth' AND state='held'
                 AND (task_only=0 OR EXISTS (
                     SELECT 1 FROM tasks t JOIN task_attempts a ON a.attempt_id=t.current_attempt_id
                     WHERE t.provider_wait_scope=provider_holds.scope AND t.status='held'
                       AND (t.held_reason='provider' OR (t.held_reason='blocked:owner_stop'
                            AND t.held_reason_before='provider'))
                       AND a.status='lost' AND a.native_work='confirmed_absent'
                       AND a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev AND a.role='executor'))
                 AND probe_command IS NULL AND task_probe_op IS NULL AND probe_outcome_unknown=0
                 AND json_extract(source, '$.harness')=?1
                 AND (scope, updated_at) IN
                     (SELECT scope, updated_at FROM harness_auth_holds WHERE harness=?1)
             RETURNING scope",
    )?;
    statement
        .query_map([harness], |row| row.get::<_, String>(0))?
        .collect()
}

pub(super) fn delete_clearable_hold_tx(
    tx: &Transaction<'_>,
    scope: &str,
) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM provider_holds
             WHERE scope = ?1 AND state = 'held' AND probe_command IS NULL AND task_probe_op IS NULL",
        [scope],
    )
}

pub(crate) fn arm_task_auth_probes_tx(
    tx: &Transaction<'_>,
    harness: &str,
    now: i64,
) -> Result<Vec<core::Event>> {
    let scopes = {
        let mut statement = tx
            .prepare(
                "UPDATE provider_holds SET next_probe_at=?2,updated_at=?2,probe_attempts=0
             WHERE kind='auth' AND task_only=1
               AND state='held' AND task_probe_op IS NULL AND probe_outcome_unknown=0
               AND (scope,updated_at) IN
                 (SELECT scope,updated_at FROM harness_auth_holds WHERE harness=?1)
             RETURNING scope",
            )
            .map_err(sql_error!())?;
        statement
            .query_map(params![harness, now], |row| row.get::<_, String>(0))
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?
    };
    scopes
        .into_iter()
        .map(|scope| {
            crate::insert_daemon_event(
                tx,
                now,
                "provider.hold_probe_scheduled",
                "provider",
                None,
                None,
                json!({"scope":scope,"kind":"auth","next_probe_at":now,"reason":"login_verified"}),
            )
        })
        .collect()
}

pub(crate) fn reserve_task_probe_tx(
    tx: &Transaction<'_>,
    hold: &str,
    scope: &core::CommandScope,
    now: i64,
) -> Result<()> {
    let [now, cutoff] = probe_times(now);
    let changed = tx
        .execute(
            &format!(
                "UPDATE provider_holds AS h SET task_probe_op=?4,next_probe_at=NULL,updated_at=?1
             WHERE h.scope=?3 AND h.task_only=1 AND {PROBE_DUE}"
            ),
            params![now, cutoff, hold, scope.op_id],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::Conflict,
            "Task provider probe fence changed",
        ));
    }
    Ok(())
}

pub(crate) fn refresh_unknown_task_probes_tx(
    tx: &Transaction<'_>,
    now: i64,
    after: &mut Option<String>,
) -> Result<Change<Vec<(i64, TaskTurnOutcome)>>> {
    let mut events = Vec::new();
    let mut recovered = Vec::new();
    let page = task_probes::readback(tx, after.as_deref().unwrap_or_default())?;
    // Advance past unresolved claims too. The next sweep revisits them.
    *after = page
        .last()
        .filter(|_| page.len() == PROVIDER_HOLD_RELEASE_BATCH)
        .map(|claim| claim.op.clone());
    for task_probes::Claim {
        hold,
        op,
        absent,
        uncertain,
        terminal,
    } in page
    {
        if let Some(turn) = terminal {
            recovered.push(turn);
            continue;
        }
        if absent {
            release_unsent_task_probe_tx(tx, &hold, &op, now)?;
            if let Some(retained) = get(tx, &hold)? {
                sync_hold_wait_tx(tx, &retained, None, now)?;
            }
            events.push(crate::insert_daemon_event(
                tx,
                now,
                "provider.hold_probe_finished",
                "provider",
                None,
                None,
                json!({"scope":hold, "reason":"task_probe_unsent", "op_id":op}),
            )?);
            continue;
        }
        if uncertain
            && tx
                .execute(
                    "UPDATE provider_holds SET probe_outcome_unknown=1
             WHERE scope=?1 AND task_probe_op=?2 AND probe_outcome_unknown=0",
                    params![hold, op],
                )
                .map_err(sql_error!())?
                == 1
            && let Some(retained) = get(tx, &hold)?
        {
            sync_hold_wait_tx(tx, &retained, None, now)?;
        }
    }
    Ok(Change {
        value: recovered,
        events,
    })
}

pub(super) struct TaskHoldEvidence<'a> {
    pub(super) kind: ProviderRestrictionKind,
    pub(super) restriction: Option<&'a ProviderRestriction>,
    pub(super) terminal_seq: Option<i64>,
}

pub(super) fn record_task_hold_tx(
    tx: &Transaction<'_>,
    scope: &str,
    route: &core::AcceptedRouteBinding,
    evidence: TaskHoldEvidence<'_>,
    policy: &core::api::ProbeDefinition,
    now: i64,
) -> Result<Option<core::Event>> {
    let TaskHoldEvidence {
        kind,
        restriction,
        terminal_seq,
    } = evidence;
    let source = ProviderHoldSource {
        harness: route.harness.clone(),
        code: restriction.and_then(|restriction| restriction.code.clone()),
        http_status: restriction.and_then(|restriction| restriction.http_status),
        model_mismatch: None,
        quota_model: None,
    };
    let until = restriction
        .and_then(|restriction| restriction.retry_after)
        .filter(|at| {
            matches!(
                kind,
                ProviderRestrictionKind::RateLimit
                    | ProviderRestrictionKind::Quota
                    | ProviderRestrictionKind::Outage
            ) && *at > now
                && *at <= now.saturating_add(core::MAX_PROVIDER_RESET_HORIZON_MS)
        });
    let next = (until.is_none() && !is_permanent(kind)).then(|| task_probe_at(now, 0, policy));
    let write_at: i64 = tx
        .query_row(
            "SELECT MAX(?2,COALESCE((SELECT updated_at+1 FROM provider_holds WHERE scope=?1),?2))",
            params![scope, now],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let retained: Option<(String, Option<i64>, Option<i64>, i64)> = tx
        .query_row(
            "INSERT INTO provider_holds(scope,kind,retry_after,state,updated_at,held_since,
             next_probe_at,source,task_only)
         VALUES (?1,?2,?3,'held',?4,?4,?5,?6,1)
         ON CONFLICT(scope) DO UPDATE SET
              kind=CASE WHEN excluded.kind IN ('auth','model_removed')
                              OR excluded.retry_after IS NOT NULL THEN excluded.kind
                       ELSE provider_holds.kind END,
             retry_after=CASE WHEN excluded.kind IN ('auth','model_removed') THEN NULL
                ELSE COALESCE(MAX(provider_holds.retry_after,excluded.retry_after),
                              provider_holds.retry_after,excluded.retry_after) END,
             updated_at=excluded.updated_at,
             next_probe_at=CASE WHEN provider_holds.task_probe_op IS NULL
                                  AND provider_holds.probe_command IS NULL
                                THEN excluded.next_probe_at ELSE NULL END,
              source=CASE WHEN excluded.kind IN ('auth','model_removed')
                                OR excluded.retry_after IS NOT NULL THEN excluded.source
                         ELSE provider_holds.source END
          WHERE (provider_holds.kind='auth' AND excluded.kind='auth')
             OR (provider_holds.kind NOT IN ('auth','model_removed','model_mismatch')
                 AND (excluded.kind IN ('auth','model_removed')
                      OR ((provider_holds.probe_command IS NOT NULL
                           OR provider_holds.task_probe_op IS NOT NULL)
                          AND excluded.kind IN ('rate_limit','quota','outage','breaker'))))
         RETURNING kind,retry_after,next_probe_at,held_since",
            params![
                scope,
                kind.as_str(),
                until,
                write_at,
                next,
                encode_json(&source)?,
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((retained_kind, retry_after, next_probe_at, held_since)) = retained else {
        return Ok(None);
    };
    // Task Holds are staged before the replacement controller evaluates the
    // fallback chain. Publish the Owner wait only after every eligible route
    // has been exhausted, so an available route never creates a false stop.
    crate::insert_daemon_event(tx, now, "provider.hold_updated", "provider", None, None, json!({
        "scope":scope,"kind":retained_kind,"source":source,"retry_after":retry_after,"next_probe_at":next_probe_at,
        "held_since":held_since,"task_route":true,"task_terminal_seq":terminal_seq,
    })).map(Some)
}

pub(super) fn settle_task_provider_probe_tx(
    tx: &Transaction<'_>,
    hold: &str,
    outcome: &TaskTurnOutcome,
    policy: &core::api::ProbeDefinition,
    now: i64,
) -> Result<Change<Option<TaskProviderTransition>>> {
    let binding = &outcome.runtime_id;
    let mut events = Vec::new();
    if outcome.outcome == core::TurnOutcome::Unknown {
        tx.execute(
            "UPDATE provider_holds SET probe_outcome_unknown=1
             WHERE scope=?1 AND task_probe_op=?2
               AND updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2)",
            params![hold, binding],
        )
        .map_err(sql_error!())?;
        return Ok(Change {
            value: None,
            events,
        });
    }
    if outcome.outcome == core::TurnOutcome::Interrupted {
        // An interrupted trial proves neither recovery nor a new restriction.
        // Release the reservation, retain the Hold and update its retry deadline.
        return Ok(Change {
            value: Some(TaskProviderTransition::Held {
                scope: hold.to_owned(),
                attempt: outcome.scope.clone(),
            }),
            events: vec![reschedule_task_probe_tx(
                tx,
                hold,
                &outcome.scope,
                false,
                policy,
                now,
                None,
            )?],
        });
    }
    if outcome.provider_policy_refusal() {
        // A policy check can reject before quota or model service is
        // evaluated, so the refusal says nothing about the held restriction:
        // release the exact probe claim without rescheduling and route this
        // request to its cyber fallback. The remaining Hold stays paused
        // (no probe scheduled); keep it actionable through its scoped Owner
        // wait instead of leaving it silent with next_probe_at NULL.
        tx.execute(
            "UPDATE provider_holds SET task_probe_op=NULL,probe_outcome_unknown=0
             WHERE scope=?1 AND task_probe_op=?2",
            params![hold, binding],
        )
        .map_err(sql_error!())?;
        if let Some(provider_hold) = get(tx, hold)? {
            sync_hold_wait_tx(tx, &provider_hold, None, now)?;
        }
        return Ok(Change {
            value: outcome
                .cyber_policy_refusal()
                .map(|_| TaskProviderTransition::CyberRefused {
                    scope: outcome.scope.clone(),
                    auxiliary_route: None,
                }),
            events,
        });
    }
    let lifted = outcome.outcome == core::TurnOutcome::Success
        && outcome.provider_restriction.is_none()
        && tx
            .execute(
                "DELETE FROM provider_holds
         WHERE scope=?1 AND task_probe_op=?2
           AND updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2)",
                params![hold, binding],
            )
            .map_err(sql_error!())?
            == 1;
    if lifted {
        close_hold_wait_tx(tx, hold, now)?;
        tx.execute(CLEAR_ROUTE_STREAK, [hold])
            .map_err(sql_error!())?;
        events.push(crate::insert_daemon_event(
            tx,
            now,
            "provider.hold_cleared",
            "provider",
            None,
            None,
            json!({"scope":hold,"reason":"task_probe_succeeded","probe":outcome.scope}),
        )?);
    } else {
        let auth = outcome
            .provider_restriction
            .as_ref()
            .is_some_and(|restriction| {
                outcome.origin.as_deref() == Some("provider")
                    && restriction.kind == ProviderRestrictionKind::Auth
            });
        // A decoded definite refusal on a Breaker Hold either stops the
        // probes (same answer again) or is recorded with the base schedule.
        // Anything else – transient, local, answer-less, or a probe that
        // never reached a terminal answer – is probed as before.
        let refusal = if !auth
            && outcome.outcome == core::TurnOutcome::Failure
            && !outcome.local_failure()
            && outcome.provider_restriction().is_none()
        {
            outcome
                .native_error
                .as_ref()
                .and_then(|error| error.message.as_deref())
                .and_then(decode_native_refusal)
        } else {
            None
        };
        events.push(reschedule_task_probe_tx(
            tx,
            hold,
            &outcome.scope,
            auth,
            policy,
            now,
            refusal,
        )?);
    }
    let transition = if lifted {
        TaskProviderTransition::ProbeSucceeded
    } else {
        TaskProviderTransition::Held {
            scope: hold.to_owned(),
            attempt: outcome.scope.clone(),
        }
    };
    Ok(Change {
        value: Some(transition),
        events,
    })
}

pub(crate) fn release_unsent_task_probe_tx(
    tx: &Transaction<'_>,
    hold: &str,
    op: &str,
    now: i64,
) -> Result<()> {
    tx.execute(
        "UPDATE provider_holds SET task_probe_op=NULL,probe_outcome_unknown=0,
                task_only=CASE WHEN probe_profile IS NOT NULL THEN 0 ELSE task_only END,
                next_probe_at=CASE WHEN retry_after IS NULL AND
                        (kind IN ('quota','rate_limit','outage','breaker')
                         OR (kind='auth' AND updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2)))
                        THEN ?3 END,
                updated_at=CASE WHEN updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2)
                                THEN ?3 ELSE updated_at END
         WHERE scope=?1 AND task_probe_op=?2",
        params![hold, op, now],
    )
    .map_err(sql_error!())?;
    Ok(())
}

pub(super) fn reschedule_task_probe_tx(
    tx: &Transaction<'_>,
    hold: &str,
    scope: &core::CommandScope,
    auth: bool,
    policy: &core::api::ProbeDefinition,
    now: i64,
    refusal: Option<NativeRefusal>,
) -> Result<core::Event> {
    let attempts: u32 = tx
        .query_row(
            "SELECT probe_attempts FROM provider_holds WHERE scope=?1 AND task_probe_op=?2",
            params![hold, &scope.op_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let attempts = attempts.saturating_add(1);
    let next = (!auth).then(|| task_probe_at(now, attempts, policy));
    let claim_is_current: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM provider_holds
         WHERE scope=?1 AND task_probe_op=?2
           AND updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2))",
            params![hold, &scope.op_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if !claim_is_current {
        // The receipt belongs to the old claim; release only that claim and
        // leave newer restriction evidence untouched.
        tx.execute(
            "UPDATE provider_holds SET task_probe_op=NULL,probe_outcome_unknown=0,
                    task_only=CASE WHEN probe_profile IS NOT NULL THEN 0 ELSE task_only END,
                    next_probe_at=CASE WHEN retry_after IS NULL
                                         AND kind IN ('quota','rate_limit','outage','breaker')
                                       THEN ?3 ELSE next_probe_at END
             WHERE scope=?1 AND task_probe_op=?2",
            params![hold, &scope.op_id, next_automatic_probe_at(now, 0),],
        )
        .map_err(sql_error!())?;
        if let Some(retained) = get(tx, hold)? {
            sync_hold_wait_tx(tx, &retained, None, now)?;
        }
        return crate::insert_daemon_event(
            tx,
            now,
            "provider.hold_probe_finished",
            "provider",
            None,
            None,
            json!({"scope":hold,"reason":"superseded_evidence","probe":scope}),
        );
    }
    // A decoded definite refusal on a Breaker Hold either stops the probes
    // (same answer as the recorded one) or records the first answer and
    // keeps the base schedule.
    let mut fresh_code: Option<String> = None;
    if let Some(answer) = &refusal
        && let Some(held) = get(tx, hold)?
        && held.kind == ProviderRestrictionKind::Breaker
    {
        if held
            .source
            .as_ref()
            .and_then(|source| source.code.as_deref())
            == Some(answer.code.as_str())
        {
            tx.execute(
                "UPDATE provider_holds SET task_probe_op=NULL,probe_outcome_unknown=0,
                        next_probe_at=NULL,probe_attempts=?3,updated_at=?4
                 WHERE scope=?1 AND task_probe_op=?2
                   AND updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2)",
                params![hold, &scope.op_id, attempts, now],
            )
            .map_err(sql_error!())?;
            sync_breaker_stop_wait_tx(tx, hold, answer, now)?;
            return crate::insert_daemon_event(
                tx,
                now,
                "provider.hold_probe_finished",
                "provider",
                None,
                None,
                json!({"scope":hold,"reason":"task_probe_failed","next_probe_at":null,"probe":scope,"answer":answer.code}),
            );
        }
        fresh_code = Some(answer.code.clone());
    }
    tx.execute(
        "UPDATE provider_holds SET task_probe_op=NULL,probe_outcome_unknown=0,
                kind=CASE WHEN ?5 THEN 'auth' ELSE kind END,
                next_probe_at=CASE WHEN retry_after IS NULL THEN ?3 END,
                source=CASE WHEN ?7 IS NOT NULL THEN json_set(source,'$.code',?7) ELSE source END,
                probe_attempts=?6,updated_at=?4,
                task_only=CASE WHEN probe_profile IS NOT NULL THEN 0 ELSE task_only END
             WHERE scope=?1 AND task_probe_op=?2
               AND updated_at=(SELECT created_at FROM task_runtime_intents WHERE op_id=?2)",
        params![hold, &scope.op_id, next, now, auth, attempts, fresh_code],
    )
    .map_err(sql_error!())?;
    if let Some(provider_hold) = get(tx, hold)?
        && crate::coordination::owner_wait_delivery_on(tx, &format!("hold:{hold}"))?.is_some()
    {
        sync_hold_wait_tx(tx, &provider_hold, None, now)?;
    }
    crate::insert_daemon_event(
        tx,
        now,
        "provider.hold_probe_finished",
        "provider",
        None,
        None,
        json!({"scope":hold,"reason":"task_probe_failed","next_probe_at":next,"probe":scope}),
    )
}

/// Refresh the Owner wait after a repeated definite refusal stopped the
/// probes. The wait names the decoded provider message; the reissue fires
/// because the stopped Breaker owner action differs from the probing one.
fn sync_breaker_stop_wait_tx(
    tx: &Transaction<'_>,
    scope: &str,
    answer: &NativeRefusal,
    now: i64,
) -> Result<()> {
    if let Some(stopped) = get(tx, scope)? {
        let mut wait = hold_owner_wait(&stopped);
        if let Some(message) = answer.message.as_deref() {
            let short: String = message.chars().take(500).collect();
            wait.next_step = format!("Provider refused this route again: {short}");
        }
        crate::coordination::sync_owner_wait_tx(tx, &format!("hold:{scope}"), Some(&wait), now)?;
    }
    Ok(())
}

pub(crate) fn record_task_provider_cursor_tx(tx: &Transaction<'_>, seq: i64) -> Result<()> {
    tx.execute(
        "INSERT INTO task_provider_cursor(id,seq) VALUES (1,?1)
         ON CONFLICT(id) DO UPDATE SET seq=excluded.seq",
        [seq],
    )
    .map_err(sql_error!())?;
    Ok(())
}

/// Project only the route evidenced by the refusal that established the
/// uninterrupted legacy Hold. The old scope still fences any admitted probe.
pub(crate) fn migrate_route_holds_tx(
    tx: &Transaction<'_>,
    revision: i64,
    routes: &core::api::RoutesDefinition,
) -> Result<()> {
    let mut rows = tx
        .prepare(
            "SELECT h.scope, h.probe_command, e.agent, e.generation
         FROM provider_holds h JOIN events e ON e.seq = (
             SELECT MAX(event.seq) FROM events event
             WHERE event.kind = 'provider.hold_updated'
               AND json_extract(event.data, '$.scope') = h.scope
               AND json_extract(event.data, '$.held_since') = h.held_since
               AND json_type(event.data, '$.turn_id') = 'text'
         )
            WHERE h.scope LIKE 'profile:%' OR h.scope LIKE 'account:%'
               OR h.scope LIKE 'model:%'",
        )
        .map_err(sql_error!())?;
    let attributed = rows
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, Option<i64>>(3)?,
            ))
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    for (scope, probe, agent, generation) in attributed {
        let Some(agent) = agent
            .map(|id| load_agent_by_num(tx, id))
            .transpose()?
            .flatten()
        else {
            continue;
        };
        if generation != Some(agent.generation) {
            continue;
        }
        let model_hold = scope.starts_with("model:");
        let original = if model_hold {
            core::model_hold_scope(&agent.profile)
        } else {
            let Ok(attributed) = core::frozen_provider_scope(&agent) else {
                // Legacy snapshots can contain an unusable account key. Keep
                // the original Hold available for exact Owner correction.
                continue;
            };
            attributed
        };
        if scope != original
            && !original
                .strip_suffix(&format!(".{}", agent.harness))
                .is_some_and(|attributed| attributed == scope)
        {
            continue;
        }
        let Ok(binding) = crate::definitions::resolve_route(tx, revision, routes, &agent) else {
            continue;
        };
        let mapped = if model_hold {
            model_route_scope(&binding)?
        } else {
            binding.scope()?
        };
        // Auth login and live probes retain exact references to the old key.
        // A projected row still represents one Hold and keeps those receipts.
        let hold = get(tx, &scope)?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "migration Hold disappeared"))?;
        let move_row = probe.is_none()
            && hold.kind != ProviderRestrictionKind::Auth
            && !hold.uses_passive_quota_readback()
            && get(tx, &mapped)?.is_none();
        if move_row {
            tx.execute(
                "UPDATE provider_holds SET scope = ?1 WHERE scope = ?2",
                params![mapped, scope],
            )
            .map_err(sql_error!())?;
        } else {
            tx.execute(
                "UPDATE provider_holds SET mapped_scope = ?1 WHERE scope = ?2",
                params![mapped, scope],
            )
            .map_err(sql_error!())?;
        }
    }
    Ok(())
}

pub(crate) fn migrate_legacy_holds(tx: &Transaction<'_>) -> Result<()> {
    tx.execute(
        "UPDATE provider_holds
         SET retry_after = NULL,
             next_probe_at = CASE WHEN kind IN ('rate_limit', 'quota') AND state = 'held'
                  AND probe_outcome_unknown = 0
                  THEN updated_at + CASE probe_attempts WHEN 0 THEN ?1 WHEN 1 THEN ?2 ELSE ?3 END END
         WHERE retry_after - updated_at > ?4",
        params![
            AUTOMATIC_PROBE_BACKOFF_MS[0],
            AUTOMATIC_PROBE_BACKOFF_MS[1],
            AUTOMATIC_PROBE_BACKOFF_MS[2],
            core::MAX_PROVIDER_RESET_HORIZON_MS,
        ],
    )
    .map_err(sql_error!())?;
    // Only the last refusal on the same uninterrupted hold can attribute a
    // legacy account scope. A probe on the old shared scope may belong to a
    // different harness. Preserve that uncertainty without transferring its claim.
    tx.execute_batch(
        "WITH last_refusals AS (
            SELECT json_extract(data, '$.scope') AS scope, MAX(seq) AS seq
            FROM events
            WHERE kind = 'provider.hold_updated' AND json_type(data, '$.turn_id') = 'text'
              AND json_extract(data, '$.scope') LIKE 'account:%'
            GROUP BY 1
         ), attributable AS (
            SELECT hold.scope, hold.scope || '.' || producer.harness AS new_scope,
                   producer.harness,
                   hold.probe_command IS NOT NULL AND probe_owner.id IS NULL AS foreign_probe
            FROM provider_holds hold
            JOIN last_refusals refusal ON refusal.scope = hold.scope
            JOIN events event ON event.seq = refusal.seq
            JOIN agents producer ON producer.id = event.agent AND producer.generation = event.generation
            LEFT JOIN commands probe ON probe.id = hold.probe_command
            LEFT JOIN agents probe_owner ON probe_owner.id = probe.target
              AND probe_owner.generation = probe.generation AND probe_owner.harness = producer.harness
              AND json_extract(probe_owner.profile_snapshot, '$.account') = substr(hold.scope, 9)
            WHERE json_extract(event.data, '$.held_since') = hold.held_since
              AND json_extract(producer.profile_snapshot, '$.account') = substr(hold.scope, 9)
         )
         UPDATE provider_holds AS hold
         SET scope = attributable.new_scope,
             source = json_object('harness', attributable.harness),
             probe_command = CASE WHEN attributable.foreign_probe THEN NULL ELSE hold.probe_command END,
             state = CASE WHEN attributable.foreign_probe THEN 'held' ELSE hold.state END,
             probe_outcome_unknown = MAX(hold.probe_outcome_unknown, attributable.foreign_probe)
         FROM attributable WHERE hold.scope = attributable.scope;

         UPDATE provider_holds SET next_probe_at = NULL
         WHERE scope LIKE 'account:%' AND instr(substr(scope, 9), '.') = 0;",
    )
    .map_err(sql_error!())?;
    Ok(())
}

fn provider_attention_candidates(conn: &Connection, limit: i64) -> Result<Vec<(String, String)>> {
    let mut query = conn
        .prepare_cached(
            "SELECT scope, kind FROM provider_holds
         WHERE attention_notified = 0 AND state = 'held'
           AND NOT EXISTS (
             SELECT 1 FROM messages m WHERE m.recipient=0
               AND m.thread='hold:' || provider_holds.scope
               AND m.owner_wait_closed_at IS NULL
           )
           AND probe_outcome_unknown = 1
         ORDER BY held_since, scope LIMIT ?1",
        )
        .map_err(sql_error!())?;
    query
        .query_map([limit], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

impl Store {
    pub fn has_provider_attention_notices(&self) -> Result<bool> {
        self.ensure_committed_reads()?;
        Ok(!provider_attention_candidates(&self.connection, 1)?.is_empty())
    }

    /// Bind the final owner notice to the live hold in the same transaction
    /// that admits its ordinary local notify command.
    pub fn admit_provider_attention_notices(
        &mut self,
        now: i64,
        policy: &core::SecretPolicy,
    ) -> Result<Vec<crate::Admission>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let due = provider_attention_candidates(&tx, 4)?;
            let mut admitted = Vec::with_capacity(due.len());
            for (scope, kind) in due {
                let reason = "last probe is unresolved";
                let mut request =
                    core::SubmitCommand::new(ulid::Ulid::generate().to_string(), "notify");
                let message = policy.redact_text(&format!(
                    "Provider {kind} hold for {} needs attention ({reason}).",
                    core::bound_chars(&scope, 256),
                ));
                request.args = json!({"title": "Provider attention", "message": message});
                let admission = crate::admission::submit_tx(
                    &tx,
                    "owner",
                    request,
                    None,
                    now,
                    self.hierarchy_limits,
                )?;
                tx.execute(
                    "UPDATE provider_holds SET attention_notified = 1 WHERE scope = ?1",
                    [&scope],
                )
                .map_err(sql_error!())?;
                admitted.push(admission);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(admitted)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn has_retired_text_quota_holds(&self, harness: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        Ok(!retired_text_quota_candidates(&self.connection, harness)?.is_empty())
    }

    pub fn has_expired_provider_holds(&self, now: i64) -> Result<bool> {
        self.ensure_committed_reads()?;
        Ok(!expired_provider_holds(&self.connection, now, 1)?.is_empty())
    }

    /// Remove stale quota holds from a retired text-warning path. Only an
    /// uninterrupted, attributable hold with no outstanding or unresolved
    /// probe is eligible.
    pub fn clear_retired_text_quota_holds(
        &mut self,
        harness: &str,
        now: i64,
    ) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let candidates = retired_text_quota_candidates(&tx, harness)?;

            let mut events = Vec::new();
            for (scope, held_since, source) in candidates {
                let changed = tx
                    .execute(
                        "DELETE FROM provider_holds
                         WHERE scope = ?1 AND held_since = ?2 AND source IS ?3
                           AND kind = 'quota' AND retry_after IS NULL
                           AND state = 'held' AND probe_command IS NULL
                           AND probe_outcome_unknown = 0",
                        params![scope, held_since, source],
                    )
                    .map_err(sql_error!())?;
                if changed == 1 {
                    close_hold_wait_tx(&tx, &scope, now)?;
                    events.push(crate::insert_daemon_event(
                        &tx,
                        now,
                        "provider.hold_cleared",
                        "provider",
                        None,
                        None,
                        json!({
                            "scope": scope,
                            "harness": harness,
                            "kind": "quota",
                            "held_since": held_since,
                            "reason": "retired_text_quota_warning",
                        }),
                    )?);
                }
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Clear known temporary restriction resets in one bounded writer transaction.
    /// Every released scope receives a durable provider event in that commit.
    pub fn release_expired_provider_holds(
        &mut self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let limit = limit.min(PROVIDER_HOLD_RELEASE_BATCH);
            if limit == 0 {
                return Ok(Vec::new());
            }
            let due = expired_provider_holds(&self.connection, now, limit)?;
            if due.is_empty() {
                return Ok(Vec::new());
            }
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let mut events = Vec::with_capacity(due.len());
            for (scope, kind, retry_after) in due {
                let changed = tx
                    .execute(
                        "DELETE FROM provider_holds WHERE scope = ?1 AND state = 'held'
                           AND task_probe_op IS NULL AND probe_outcome_unknown=0
                           AND retry_after = ?2 AND retry_after <= ?3 AND kind=?4",
                        params![scope, retry_after, now, kind],
                    )
                    .map_err(sql_error!())?;
                if changed == 1 {
                    close_hold_wait_tx(&tx, &scope, now)?;
                    events.push(crate::insert_daemon_event(
                        &tx,
                        now,
                        "provider.hold_cleared",
                        "provider",
                        None,
                        None,
                        json!({
                            "scope": scope,
                            "kind": kind,
                            "retry_after": retry_after,
                            "reason": "provider_reset_elapsed",
                        }),
                    )?);
                }
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Recheck Hold, Task and open-wait predicates after route projection.
    /// A concurrent route edit is picked up on the next sweep.
    pub fn prepare_provider_hold_recovery(
        &mut self,
        plan: &ProviderHoldRecovery,
        now: i64,
    ) -> Result<Vec<core::Event>> {
        self.task_write(|tx| {
            if recovery_route_version(tx)? != plan.routes {
                return Ok(Vec::new());
            }
            let mut events = release_retired_holds_tx(tx, &plan.retired, now)?;
            let restored = {
                let mut statement = db!(tx.prepare_cached(&format!(
                    "UPDATE provider_holds SET next_probe_at=MAX(?1,updated_at+1)
                     WHERE scope IN ({RESTORABLE_OUTAGES}) RETURNING scope,next_probe_at",
                )));
                statement.query_map([now], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)))
                    .map_err(sql_error!())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(sql_error!())?
            };
            let orphaned = orphaned_holds(tx, now, &plan.probe_scopes)?;
            for (scope, next_probe_at) in restored {
                events.push(crate::insert_daemon_event(
                    tx, now, "provider.hold_probe_scheduled", "provider", None, None,
                    json!({"scope":scope,"kind":"outage","next_probe_at":next_probe_at,"reason":"retained_outage"}),
                )?);
            }
            for (scope, missing_target) in orphaned {
                if let Some(hold) = get(tx, &scope)? {
                    if missing_target {
                        let mut wait = hold_owner_wait(&hold);
                        wait.reason = "probe_target_unavailable".to_owned();
                        wait.next_step = "No standalone probe targets this Hold. An eligible Task can still trial the exact route.".to_owned();
                        wait.next_at_ms = None;
                        crate::coordination::sync_owner_wait_tx(
                            tx, &format!("hold:{scope}"), Some(&wait), now,
                        )?;
                    } else {
                        sync_hold_wait_tx(tx, &hold, None, now)?;
                    }
                    events.push(crate::insert_daemon_event(
                        tx, now, "provider.hold_recovery_needs_owner", "provider", None, None,
                        json!({"scope":scope,"kind":hold.kind,"reason":if missing_target {
                            "probe_target_unavailable"
                        } else { "no_eligible_task_or_isolated_probe" }}),
                    )?);
                }
            }
            Ok(events)
        })
    }

    /// Pace temporary preparation failures, or leave a durable Owner path
    /// when the retained scope has no supported automatic probe target.
    pub fn defer_provider_probe(
        &mut self,
        expected: &ProviderHold,
        now: i64,
        reason: &str,
    ) -> Result<Vec<core::Event>> {
        self.ensure_writer_healthy()?;
        let scope = &expected.scope;
        let reason = match reason {
            "profile_unavailable"
            | "unsafe_profile"
            | "probe_admission_failed"
            | "quota_unavailable"
            | "probe_unsupported"
            | "quota_target_unavailable" => reason,
            _ => "probe_unavailable",
        };
        let needs_owner = matches!(reason, "probe_unsupported" | "quota_target_unavailable");
        let next_probe_at = (!needs_owner).then(|| now.saturating_add(BACKGROUND_PROBE_DEFER_MS));
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if get(&tx, scope)?.as_ref() != Some(expected)
                || !background_probe_due(&tx, scope, now)?
            {
                return Ok(Vec::new());
            }
            // Retire an unusable standalone target, preserving a parked Task's
            // own trial deadline. A fresh restriction can supply a new target.
            let changed = tx
                .execute(
                    "UPDATE provider_holds SET updated_at=?1,
                         next_probe_at=CASE WHEN task_only=1 AND ?3 IS NULL THEN next_probe_at ELSE ?3 END,
                         probe_profile=CASE WHEN task_only=0 AND ?3 IS NULL THEN NULL ELSE probe_profile END,
                         attention_notified=MAX(attention_notified, ?3 IS NULL)
                     WHERE scope=?2",
                    params![now, scope, next_probe_at],
                )
                .map_err(sql_error!())?;
            let mut events = Vec::new();
            if changed != 0 {
                if let Some(hold) = get(&tx, scope)? {
                    sync_hold_wait_tx(&tx, &hold, None, now)?;
                }
                events.push(crate::insert_daemon_event(
                    &tx,
                    now,
                    "provider.hold_probe_deferred",
                    "provider",
                    None,
                    None,
                    json!({
                        "scope": scope,
                        "next_probe_at": next_probe_at,
                        "background_retry_at": next_probe_at,
                        "reason": reason,
                        "owner_attention": needs_owner,
                    }),
                )?);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

pub(super) fn release_retired_holds_tx(
    tx: &Transaction<'_>,
    retired: &[(String, String)],
    now: i64,
) -> Result<Vec<core::Event>> {
    let mut events = Vec::new();
    for (scope, route_id) in retired {
        if db!(tx.execute(
            &format!("DELETE FROM provider_holds {UNUSED_ROUTE_HOLD}"),
            params![scope, route_id]
        )) == 0
        {
            continue;
        }
        close_hold_wait_tx(tx, scope, now)?;
        db!(tx.execute(CLEAR_ROUTE_STREAK, [scope]));
        events.push(crate::insert_daemon_event(
            tx,
            now,
            "provider.hold_cleared",
            "provider",
            None,
            None,
            json!({"scope":scope,"reason":"route_retired","route":route_id}),
        )?);
    }
    Ok(events)
}

/// A successful turn on the same frozen route can recover a retained Hold.
/// Use the admitted turn's start, so an older concurrent success cannot
/// override newer restriction evidence. The explicit probe still owns its claim.
pub(super) fn clear_hold_after_route_success(
    tx: &Transaction<'_>,
    scope: &str,
    started_at: i64,
    start_seq: i64,
    terminal_seq: i64,
    now: i64,
) -> Result<Vec<core::Event>> {
    let holds = get_many(tx, &[scope.to_owned()])?;
    let mut eligible = holds
        .into_values()
        .filter(|hold| {
            hold.state == ProviderHoldState::Held
                && hold.probe_command.is_none()
                && !hold.probe_outcome_unknown
                && !hold.uses_passive_quota_readback()
                && hold.retry_after.is_none()
                && supports_turn_probe(hold.kind)
                && hold.updated_at < started_at
        })
        .peekable();
    if eligible.peek().is_none() {
        return Ok(Vec::new());
    }
    let projected: i64 = tx
        .query_row(
            "SELECT COALESCE((SELECT seq FROM task_provider_cursor WHERE id=1),0)",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let mut events = Vec::new();
    for hold in eligible {
        if has_intervening_task_refusal_tx(tx, &hold, projected.min(start_seq), terminal_seq)?
            || tx
                .execute(
                    "DELETE FROM provider_holds WHERE scope=?1 AND task_probe_op IS NULL",
                    [&hold.scope],
                )
                .map_err(sql_error!())?
                == 0
        {
            continue;
        }
        close_hold_wait_tx(tx, &hold.scope, now)?;
        events.push(crate::insert_daemon_event(
            tx,
            now,
            "provider.hold_cleared",
            "provider",
            None,
            None,
            json!({"scope":hold.scope,"reason":"route_turn_succeeded","terminal_seq":terminal_seq}),
        )?);
    }
    if !events.is_empty() {
        tx.execute(CLEAR_ROUTE_STREAK, [scope])
            .map_err(sql_error!())?;
    }
    Ok(events)
}

pub(super) enum RestrictionEvidence<'a> {
    ModelMismatch(core::ProviderModelMismatch),
    QuotaModel(Option<&'a str>),
}

pub(super) fn record_restriction_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    turn_id: &str,
    restriction: &ProviderRestriction,
    evidence: RestrictionEvidence<'_>,
    probe_command: Option<&str>,
    now: i64,
) -> Result<Option<core::Event>> {
    let (model_mismatch, quota_model) = match evidence {
        RestrictionEvidence::ModelMismatch(mismatch) => (Some(mismatch), None),
        RestrictionEvidence::QuotaModel(model) => (
            None,
            model
                .filter(|model| {
                    restriction.kind == ProviderRestrictionKind::Quota
                        && !model.trim().is_empty()
                        && model.len() <= 256
                        && !model.chars().any(char::is_control)
                })
                .map(str::to_owned),
        ),
    };
    let mut scope = if model_mismatch.is_some() {
        model_scope(tx, agent)?
    } else if let Some(binding) = route_binding(tx, agent)? {
        binding.scope()?
    } else {
        format!("profile:{}", agent.profile)
    };
    if let Some(command) = probe_command {
        // Update the same Hold if a migrated probe proves the selected
        // route is still restricted. Its original scope fences settlement.
        if let Some(original) = tx
            .query_row(
                "SELECT scope FROM provider_holds
             WHERE mapped_scope = ?1 AND probe_command = ?2 AND state = 'probing'",
                params![scope, command],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?
        {
            scope = original;
        }
    }
    let current = get(tx, &scope)?;
    if model_mismatch.is_some() && current.is_some() {
        return Ok(None);
    }
    if let Some(current) = &current
        && is_permanent(current.kind)
        && !is_permanent(restriction.kind)
    {
        // A delayed rate/quota result cannot downgrade a permanent hold.
        return Ok(None);
    }
    let permanent = is_permanent(restriction.kind);
    let latest_reset = now.saturating_add(core::MAX_PROVIDER_RESET_HORIZON_MS);
    let reset_ignored = restriction.retry_after.and_then(|at| {
        if at > latest_reset {
            Some("beyond_horizon")
        } else if at <= now {
            Some("elapsed")
        } else {
            None
        }
    });
    let vendor_reset = restriction.retry_after.filter(|_| reset_ignored.is_none());
    let retry_after = if permanent {
        vendor_reset
    } else {
        // Already-admitted turns may finish after a refusal set a future deadline.
        let active_reset = current
            .as_ref()
            .and_then(|hold| hold.retry_after)
            .filter(|at| *at > now && *at <= latest_reset);
        vendor_reset.max(active_reset)
    };
    let (automatic_probes, probe_outcome_unknown) = current.as_ref().map_or((0, false), |hold| {
        (hold.automatic_probes, hold.probe_outcome_unknown)
    });
    let write_at = current
        .as_ref()
        .map_or(now, |hold| now.max(hold.updated_at.saturating_add(1)));
    let (probe_command, state, attempts, held_since) = match current {
        Some(hold) => {
            let attempts: i64 = tx
                .query_row(
                    "SELECT probe_attempts FROM provider_holds WHERE scope = ?1",
                    [&scope],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            (hold.probe_command, hold.state, attempts, hold.held_since)
        }
        None => (None, ProviderHoldState::Held, 0, now),
    };
    let attempts = if retry_after.is_some() || permanent {
        0
    } else {
        attempts
    };
    let active_task_probe: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM provider_holds WHERE scope=?1 AND task_probe_op IS NOT NULL)",
        [&scope], |row| row.get(0),
    ).map_err(sql_error!())?;
    let next_probe_at = if supports_turn_probe(restriction.kind)
        && retry_after.is_none()
        && state == ProviderHoldState::Held
        && !probe_outcome_unknown
        && !active_task_probe
    {
        Some(next_automatic_probe_at(now, attempts))
    } else {
        None
    };
    let hold = ProviderHold {
        scope: scope.clone(),
        kind: restriction.kind,
        source: Some(ProviderHoldSource {
            harness: agent.harness.clone(),
            code: restriction.code.clone(),
            http_status: restriction.http_status,
            model_mismatch,
            quota_model,
        }),
        retry_after,
        next_probe_at,
        probe_command: probe_command.clone(),
        state,
        updated_at: write_at,
        held_since,
        automatic_probes,
        probe_outcome_unknown,
    };
    hold.validate()?;
    tx.execute(
        "INSERT INTO provider_holds(scope, kind, retry_after, next_probe_at, probe_attempts,
                                    probe_profile, probe_command, state, updated_at, held_since, source)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
         ON CONFLICT(scope) DO UPDATE SET kind = excluded.kind,
             retry_after = excluded.retry_after, next_probe_at = excluded.next_probe_at,
             probe_attempts = excluded.probe_attempts,
             probe_profile=CASE WHEN ?12 AND provider_holds.task_only=1
                                THEN provider_holds.probe_profile ELSE excluded.probe_profile END,
             probe_command = excluded.probe_command, state = excluded.state,
             updated_at = excluded.updated_at, held_since = excluded.held_since,
             source = excluded.source,
             task_only=CASE WHEN NOT ?12 AND provider_holds.task_probe_op IS NULL
                            THEN 0 ELSE provider_holds.task_only END
         WHERE provider_holds.kind NOT IN ('auth','model_removed','model_mismatch')
            OR excluded.kind IN ('auth','model_removed','model_mismatch')",
        params![
            hold.scope,
            hold.kind.as_str(),
            hold.retry_after,
            hold.next_probe_at,
            attempts,
            agent.profile,
            hold.probe_command,
            hold.state.as_str(),
            hold.updated_at,
            hold.held_since,
            encode_json(&hold.source)?,
            agent.is_automatic_provider_probe(),
        ],
    )
    .map_err(sql_error!())?;
    sync_hold_wait_tx(tx, &hold, None, write_at)?;
    Ok(Some(crate::insert_daemon_event(
        tx,
        write_at,
        "provider.hold_updated",
        "provider",
        Some(parse_agent_id(&agent.id)?),
        Some(agent.generation),
        json!({
            "turn_id": turn_id,
            "scope": hold.scope,
            "kind": hold.kind.as_str(),
            "source": hold.source,
            "retry_after": hold.retry_after,
            "reset_ignored": reset_ignored,
            "next_probe_at": hold.next_probe_at,
            "held_since": hold.held_since,
            "probe_command": hold.probe_command,
            "state": hold.state.as_str(),
        }),
    )?))
}

pub(super) fn release_probe_claim_tx(
    tx: &Transaction<'_>,
    command_id: &str,
    now: i64,
) -> Result<bool> {
    let changed = tx
        .execute(
            "UPDATE provider_holds
         SET probe_command = NULL, state = 'held', updated_at = ?1
         WHERE probe_command = ?2 AND state = 'probing'",
            params![now, command_id],
        )
        .map_err(sql_error!())?;
    Ok(changed == 1)
}

pub(super) fn pause_unknown_probe_tx(
    tx: &Transaction<'_>,
    scope: &str,
    command_id: &str,
    agent_id: &str,
    generation: i64,
    now: i64,
) -> Result<Option<core::Event>> {
    let changed = tx
        .execute(
            "UPDATE provider_holds SET probe_command=NULL, state='held',
             probe_outcome_unknown=1, next_probe_at=NULL, updated_at=?1
             WHERE scope=?2 AND state='probing' AND probe_command=?3",
            params![now, scope, command_id],
        )
        .map_err(sql_error!())?;
    if changed == 0 {
        return Ok(None);
    }
    crate::insert_daemon_event(
        tx,
        now,
        "provider.hold_probe_outcome_unknown",
        "provider",
        None,
        None,
        json!({"scope":scope, "probe_command":command_id, "agent":agent_id,
               "generation":generation, "owner_attention":true}),
    )
    .map(Some)
}

pub(super) fn reschedule_failed_probe_tx(
    tx: &Transaction<'_>,
    scope: &str,
    now: i64,
    refusal: Option<NativeRefusal>,
) -> Result<Option<i64>> {
    let Some(hold) = get(tx, scope)? else {
        return Ok(None);
    };
    // A repeated definite refusal stops the probes: the standalone caller
    // decided the currency from the Hold version loaded before the claim
    // release, the Task caller from its claim fence below. A first refusal
    // is recorded and keeps the base schedule; anything else – including a
    // probe that never reached a terminal answer – is probed as before.
    if let Some(answer) = &refusal
        && hold.kind == ProviderRestrictionKind::Breaker
        && hold
            .source
            .as_ref()
            .and_then(|source| source.code.as_deref())
            == Some(answer.code.as_str())
    {
        tx.execute(
            "UPDATE provider_holds SET next_probe_at = NULL, probe_attempts = 0,
                 updated_at = ?1 WHERE scope = ?2 AND state = 'held'",
            params![now, scope],
        )
        .map_err(sql_error!())?;
        sync_breaker_stop_wait_tx(tx, scope, answer, now)?;
        return Ok(None);
    }
    let fresh_code: Option<&str> = match &refusal {
        Some(answer) if hold.kind == ProviderRestrictionKind::Breaker => Some(answer.code.as_str()),
        _ => None,
    };
    if !supports_turn_probe(hold.kind) || hold.retry_after.is_some() {
        tx.execute(
            "UPDATE provider_holds SET next_probe_at = NULL, probe_attempts = 0,
                 updated_at = ?1 WHERE scope = ?2 AND state = 'held'",
            params![now, scope],
        )
        .map_err(sql_error!())?;
        return Ok(None);
    }
    let attempts: i64 = tx
        .query_row(
            "SELECT probe_attempts FROM provider_holds WHERE scope = ?1",
            [scope],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    let attempts = attempts.saturating_add(1);
    let next_probe_at =
        (!automatic_probe_paused(&hold)).then(|| next_automatic_probe_at(now, attempts));
    tx.execute(
        "UPDATE provider_holds SET next_probe_at = ?1, probe_attempts = ?2,
             source=CASE WHEN ?5 IS NOT NULL THEN json_set(source,'$.code',?5) ELSE source END,
             updated_at = ?3 WHERE scope = ?4 AND state = 'held'",
        params![next_probe_at, attempts, now, scope, fresh_code],
    )
    .map_err(sql_error!())?;
    Ok(next_probe_at)
}

#[cfg(feature = "provider-clock-test-fixture")]
impl Store {
    /// Persist only test clock facts; no provider admission or response is simulated.
    #[doc(hidden)]
    pub fn fixture_provider_hold_clocks(
        &mut self,
        scope: &str,
        kind: &str,
        retry_after: Option<i64>,
        next_probe_at: Option<i64>,
    ) -> Result<()> {
        db!(self.connection.execute(
            "INSERT INTO provider_holds(scope,kind,state,updated_at,held_since,retry_after,next_probe_at)
             VALUES (?1,?2,'held',1,1,?3,?4)
             ON CONFLICT(scope) DO UPDATE SET retry_after=excluded.retry_after,
                 next_probe_at=excluded.next_probe_at",
            params![scope, kind, retry_after, next_probe_at],
        ));
        Ok(())
    }
}
