//! Agent turn and command settlement against exact probe claims.
use super::*;

const INTERVENING_RESTRICTION_BATCH: i64 = 64;

/// Persist structured restrictions only from the exact controlled terminal
/// effect; resolve a probe claim only from its exact terminal command binding.
pub(crate) fn terminal_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    effect: &core::Effect,
    native_event: &core::NativeEvent,
    now: i64,
) -> Result<Vec<core::Event>> {
    let core::Effect::TurnTerminal {
        command_id,
        turn_id,
        state,
        status,
        outcome,
        ..
    } = effect
    else {
        return Ok(Vec::new());
    };
    // A live-host projection gap settles the turn unknown with no provider
    // signal: no restriction is recorded and no probe claim resolves.
    if native_event.kind == "turn.unknown"
        || *state == TurnState::Unknown
        || outcome.is_some_and(|outcome| outcome == core::TurnOutcome::Unknown)
        || (outcome.is_none()
            && core::TurnOutcome::classify_legacy_status(status.as_deref())
                == core::TurnOutcome::Unknown)
    {
        return Ok(Vec::new());
    }
    let agent_num = parse_agent_id(&agent.id)?;
    let generation = agent.generation;
    if native_event.kind != "turn.completed"
        || native_event.data.get("command_id").and_then(Value::as_str) != command_id.as_deref()
        || native_event.data.get("turn_id").and_then(Value::as_str) != Some(turn_id.as_str())
        || agent.observe_only
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "provider hold fact is not bound to the controlled terminal turn",
        ));
    }
    // A self-started native turn has no command: its refusal still records
    // the restriction, and only a bound send can resolve a probe claim.
    let command = command_id
        .as_deref()
        .map(|command_id| -> Result<_> {
            let command = crate::load_command_record(tx, command_id)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "provider hold terminal references an unknown command",
                )
            })?;
            if command.target != Some(agent_num)
                || command.command.generation != Some(generation)
                || command.command.verb != "send"
                || command.command.turn_id.as_deref() != Some(turn_id.as_str())
                || command.state != CommandState::Applied
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "provider hold terminal is not bound to the exact applied SEND",
                ));
            }
            Ok((command_id, command))
        })
        .transpose()?;

    let restriction_value = native_event.data.get("provider_restriction");
    let restriction = restriction_value
        .and_then(|value| serde_json::from_value::<ProviderRestriction>(value.clone()).ok())
        .filter(|restriction| {
            restriction.kind != ProviderRestrictionKind::ModelMismatch
                && restriction.validate().is_ok()
        });
    let mut events = Vec::new();
    let probe_command = command
        .as_ref()
        .filter(|(_, record)| record.command.probe)
        .map(|(id, _)| *id);
    let quota_model = native_event
        .data
        .get("provider_quota_model")
        .and_then(Value::as_str);
    if let Some(restriction) = &restriction
        && let Some(event) = record_restriction_tx(
            tx,
            agent,
            turn_id,
            restriction,
            RestrictionEvidence::QuotaModel(quota_model),
            probe_command,
            now,
        )?
    {
        let reaction = core::AttentionStep {
            incident_id: format!("provider-refusal-{}", event.seq),
            step: "hold_provider".to_owned(),
            outcome: event.data["state"].as_str().unwrap_or("unknown").to_owned(),
            command_id: None,
            turn_id: Some(turn_id.clone()),
        };
        events.push(event);
        events.push(crate::attention_steps::insert_attention_step(
            tx, agent_num, generation, &reaction, now,
        )?);
    }

    if probe_command.is_none()
        && *state == TurnState::Completed
        && outcome.unwrap_or_else(|| core::TurnOutcome::classify_legacy_status(status.as_deref()))
            == core::TurnOutcome::Success
        && restriction_value.is_none()
        && let Some(route) = crate::definitions::frozen_binding(agent)?
    {
        let scope = route.scope()?;
        let turn_evidence: Option<(i64, i64, Option<i64>)> = tx
            .query_row(
                "SELECT t.started_at,e.seq,
                    (SELECT MIN(s.seq) FROM events s WHERE s.agent=t.agent
                      AND s.generation=t.generation AND s.kind='turn.started'
                      AND s.seq<e.seq AND s.native_id IS NOT NULL
                      AND json_extract(s.data,'$.turn_id')=t.turn_id)
                  FROM turns t JOIN events e
                  ON e.agent=t.agent AND e.generation=t.generation
                 WHERE t.agent=?1 AND t.generation=?2 AND t.turn_id=?3
                   AND t.effective_model=?4 AND t.started_at IS NOT NULL
                   AND e.kind='turn.completed' AND e.native_id=?5
                   AND json_extract(e.data,'$.turn_id')=t.turn_id
                   AND EXISTS (SELECT 1 FROM provider_holds WHERE scope=?6 OR mapped_scope=?6)",
                params![
                    agent_num,
                    generation,
                    turn_id,
                    route.model,
                    native_event.native_id,
                    scope,
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some((started_at, terminal_seq, Some(start_seq))) = turn_evidence {
            let started_at = command.as_ref().map_or(started_at, |(_, record)| {
                started_at.min(record.command.created_at)
            });
            events.extend(clear_hold_after_route_success(
                tx,
                &scope,
                started_at,
                start_seq,
                terminal_seq,
                now,
            )?);
        }
    }

    let Some((command_id, command)) = command else {
        return Ok(events);
    };
    if command.command.probe {
        let Some(hold) = probe_hold(tx, command_id)? else {
            return Ok(events);
        };
        // The probe claim and its SEND use the same admission timestamp.
        // A newer refusal advances the Hold version even in the same tick.
        // Decide currency here, from the Hold version loaded before the
        // release: the release below stamps updated_at with now, so a later
        // read can no longer tell which version this probe claimed.
        let admitted_at = command.command.created_at;
        let refusal = if hold.updated_at == admitted_at
            && outcome
                .unwrap_or_else(|| core::TurnOutcome::classify_legacy_status(status.as_deref()))
                == core::TurnOutcome::Failure
            && !native_event
                .data
                .get("origin")
                .and_then(Value::as_str)
                .is_some_and(|origin| {
                    origin == "local"
                        || matches!(
                            core::FailureOrigin::parse(origin),
                            Some(
                                core::FailureOrigin::Swarm
                                    | core::FailureOrigin::HarnessContractMismatch
                                    | core::FailureOrigin::Environment
                            )
                        )
                })
            && restriction_value.is_none()
        {
            native_event
                .data
                .get("native_error")
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                .and_then(decode_native_refusal)
        } else {
            None
        };
        let successful = *state == TurnState::Completed
            && status.as_deref() == Some("completed")
            && restriction_value.is_none()
            && supports_turn_probe(hold.kind)
            && hold.updated_at == admitted_at
            && !has_intervening_same_scope_restriction_tx(
                tx,
                &hold,
                command_id,
                agent_num,
                generation,
                native_event,
            )?;
        let scope = hold.scope;
        if successful {
            let changed = tx
                .execute(
                    writes::CLEAR_SUCCESSFUL_PROBE,
                    params![scope, command_id, admitted_at],
                )
                .map_err(sql_error!())?;
            if changed != 1 {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "provider probe hold changed before successful terminal commit",
                ));
            }
            close_hold_wait_tx(tx, &scope, now)?;
            tx.execute(writes::CLEAR_ROUTE_STREAK, [&scope])
                .map_err(sql_error!())?;
            events.push(crate::insert_daemon_event(
                tx,
                now,
                "provider.hold_cleared",
                "provider",
                None,
                None,
                json!({
                    "scope": scope,
                    "probe_command": command_id,
                    "reason": "probe_succeeded",
                }),
            )?);
            events.push(crate::insert_daemon_event(
                tx,
                now,
                "provider.hold_probe_finished",
                "provider",
                None,
                None,
                json!({
                    "scope": scope,
                    "probe_command": command_id,
                    "outcome": "succeeded",
                }),
            )?);
        } else {
            if release_probe_claim_tx(tx, command_id, now)? {
                let next_probe_at = reschedule_failed_probe_tx(tx, &scope, now, refusal)?;
                events.push(crate::insert_daemon_event(
                    tx,
                    now,
                    "provider.hold_updated",
                    "provider",
                    Some(agent_num),
                    Some(generation),
                    json!({
                        "scope": scope,
                        "probe_command": command_id,
                        "state": ProviderHoldState::Held.as_str(),
                        "reason": restriction.as_ref().map_or("probe_terminal", |r| r.kind.as_str()),
                        "next_probe_at": next_probe_at,
                    }),
                )?);
                events.push(crate::insert_daemon_event(
                    tx,
                    now,
                    "provider.hold_probe_finished",
                    "provider",
                    None,
                    None,
                    json!({
                        "scope": scope,
                        "probe_command": command_id,
                        "outcome": "held",
                        "next_probe_at": next_probe_at,
                    }),
                )?);
            }
        }
    }
    Ok(events)
}

/// A known terminal command result releases only that exact probe claim. An
/// unknown command keeps the claim, and applied sends are resolved by turn fact.
pub(crate) fn command_terminal_tx(
    tx: &Transaction<'_>,
    command_id: &str,
    previous: CommandState,
    state: CommandState,
    now: i64,
) -> Result<()> {
    if state == CommandState::Rejected
        || state == CommandState::Failed
        || (state == CommandState::Cancelled
            && matches!(previous, CommandState::Accepted | CommandState::Queued))
    {
        let launch_probe: Option<String> = tx
            .query_row(
                "SELECT id FROM commands WHERE parent_command = ?1 AND link_kind = 'send'
                   AND probe = 1 LIMIT 1",
                [command_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        let (probe_id, outcome) = match launch_probe {
            Some(probe_id) => (probe_id, "launch_failed"),
            None => (command_id.to_owned(), "send_failed"),
        };
        let scope: Option<String> = tx
            .query_row(
                "SELECT scope FROM provider_holds WHERE probe_command = ?1 AND state = 'probing'",
                [&probe_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some(scope) = scope
            && release_probe_claim_tx(tx, &probe_id, now)?
        {
            // A failed launch or send carries no terminal answer: keep the
            // base schedule.
            let next_probe_at = reschedule_failed_probe_tx(tx, &scope, now, None)?;
            crate::insert_daemon_event(
                tx,
                now,
                "provider.hold_probe_finished",
                "provider",
                None,
                None,
                json!({
                    "scope": scope,
                    "probe_command": probe_id,
                    "outcome": outcome,
                    "next_probe_at": next_probe_at,
                }),
            )?;
        }
    }
    Ok(())
}

pub(crate) fn model_mismatch_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    event: &core::NativeEvent,
    now: i64,
) -> Result<Option<core::Event>> {
    let Some(evidence) = event.data.get("model_mismatch") else {
        return Ok(None);
    };
    let turn = event.data["turn_id"]
        .as_str()
        .filter(|turn| Some(*turn) == agent.active_turn.as_deref());
    if agent.observe_only
        || !core::api::HarnessCapabilities::of(&agent.harness).provider_response_model_verification
        || turn.is_none()
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "model mismatch is not bound to the owned turn",
        ));
    }
    let mismatch: core::ProviderModelMismatch = serde_json::from_value(evidence.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "invalid model mismatch hold evidence"))?;
    mismatch.validate()?;
    let turn_id = turn.unwrap_or_default();
    clear_turn_effective_model(tx, parse_agent_id(&agent.id)?, agent.generation, turn_id)
        .map_err(sql_error!())?;
    let restriction = ProviderRestriction {
        kind: ProviderRestrictionKind::ModelMismatch,
        retry_after: None,
        code: Some("model_mismatch".to_owned()),
        http_status: None,
    };
    record_restriction_tx(
        tx,
        agent,
        turn_id,
        &restriction,
        RestrictionEvidence::ModelMismatch(mismatch),
        None,
        now,
    )
}

fn has_intervening_same_scope_restriction_tx(
    tx: &Transaction<'_>,
    hold: &ProviderHold,
    probe_command: &str,
    probe_agent: i64,
    generation: i64,
    terminal: &core::NativeEvent,
) -> Result<bool> {
    let scope = hold.scope.as_str();
    let accepted_seq: Option<i64> = tx
        .query_row(
            "SELECT MIN(seq) FROM events
             WHERE agent = ?1 AND generation = ?2
               AND (kind = 'command.accepted'
                    OR (kind = 'command.queued' AND json_type(data, '$.parent_command') = 'text'))
               AND json_extract(data, '$.command_id') = ?3",
            params![probe_agent, generation, probe_command],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    // A pruned admission event fails here instead of clearing a hold on
    // incomplete history: pruning deletes a contiguous prefix, so a surviving
    // accepted event means the whole (accepted, terminal] range survives and
    // the scan below is complete.
    let accepted_seq = accepted_seq.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "provider probe has no durable admission event",
        )
    })?;
    let terminal_seq: Option<i64> = tx
        .query_row(
            "SELECT seq FROM events
             WHERE agent = ?1 AND generation = ?2 AND kind = 'turn.completed'
               AND native_id = ?3 AND json_extract(data, '$.command_id') = ?4
               AND json_extract(data, '$.turn_id') = ?5
             ORDER BY seq DESC LIMIT 1",
            params![
                probe_agent,
                generation,
                terminal.native_id,
                probe_command,
                terminal.data.get("turn_id").and_then(Value::as_str),
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let terminal_seq = terminal_seq.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "provider probe terminal event was not stored before settlement",
        )
    })?;
    if has_intervening_task_refusal_tx(tx, hold, accepted_seq, terminal_seq)? {
        return Ok(true);
    }
    let mut after = accepted_seq;
    loop {
        let candidates = {
            let mut statement = tx
                .prepare(
                    "SELECT e.seq, e.agent, json_extract(e.data, '$.command_id'),
                            json_extract(e.data, '$.provider_restriction')
                     FROM events e JOIN agents a ON a.id = e.agent
                     WHERE e.seq > ?1 AND e.seq < ?2 AND e.kind = 'turn.completed'
                       AND e.native_id IS NOT NULL AND a.observe_only = 0
                       AND e.source NOT IN ('daemon','os','git','workspace_process')
                       AND json_type(e.data, '$.provider_restriction') = 'object'
                     ORDER BY e.seq LIMIT ?3",
                )
                .map_err(sql_error!())?;
            let rows = statement
                .query_map(
                    params![after, terminal_seq, INTERVENING_RESTRICTION_BATCH],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, Option<String>>(2)?,
                            row.get::<_, Option<String>>(3)?,
                        ))
                    },
                )
                .map_err(sql_error!())?;
            let mut candidates = Vec::new();
            for row in rows {
                candidates.push(row.map_err(sql_error!())?);
            }
            candidates
        };
        if candidates.is_empty() {
            return Ok(false);
        }
        for (seq, candidate_agent_num, candidate_command, raw_restriction) in candidates {
            after = seq;
            if candidate_command.as_deref() == Some(probe_command) {
                continue;
            }
            let Some(raw_restriction) = raw_restriction else {
                continue;
            };
            let Ok(restriction) = serde_json::from_str::<ProviderRestriction>(&raw_restriction)
            else {
                continue;
            };
            if restriction.validate().is_err() {
                continue;
            }
            let Some(candidate_agent) = load_agent_by_num(tx, candidate_agent_num)? else {
                continue;
            };
            if crate::observer::require_controlled(&candidate_agent).is_ok()
                && applicable_holds(tx, &candidate_agent)?.contains_key(scope)
            {
                return Ok(true);
            }
        }
    }
}
