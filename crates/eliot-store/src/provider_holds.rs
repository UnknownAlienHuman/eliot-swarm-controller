//! The same route deadline gates a chat and a Task. Expiry admits real work.
use super::*;
use eliot_core::{
    self as core, Agent, ErrorCode, ProviderHold, ProviderHoldSource, ProviderRestriction,
    ProviderRestrictionKind,
    api::{
        ProviderClearHoldRequest, ProviderClearHoldResponse, ProviderHoldsRequest,
        ProviderHoldsResponse,
    },
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::json;
use std::collections::BTreeMap;

pub(crate) fn task_route_hold_on(
    conn: &Connection,
    binding: &core::AcceptedRouteBinding,
) -> Result<Option<(String, Option<i64>)>> {
    for scope in [
        binding.scope()?,
        core::AcceptedRouteBinding::account_scope(&binding.account_id),
    ] {
        if let Some(hold) = get(conn, &scope)? {
            return Ok(Some((scope, hold.retry_at)));
        }
    }
    Ok(None)
}

pub(crate) const HANDOFF_HOLD_KINDS: &[ProviderRestrictionKind] = &[
    ProviderRestrictionKind::Quota,
    ProviderRestrictionKind::RateLimit,
    ProviderRestrictionKind::Outage,
];

pub(crate) fn route_scope(conn: &Connection, agent: &Agent) -> Result<String> {
    match route_binding(conn, agent)? {
        Some(binding) => binding.scope(),
        None => Ok(format!("profile:{}", agent.profile)),
    }
}

fn route_binding(
    connection: &Connection,
    agent: &Agent,
) -> Result<Option<core::AcceptedRouteBinding>> {
    if let Some(binding) = crate::definitions::frozen_binding(agent)? {
        return Ok(Some(binding));
    }
    let accepted = crate::definitions::routes(connection)?;
    let Some(routes) = accepted.definition else {
        return Ok(None);
    };
    match crate::definitions::resolve_route(connection, accepted.routes_rev, &routes, agent) {
        Ok(binding) => Ok(Some(binding)),
        Err(error) if error.code == ErrorCode::ProfileError => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) fn applicable_scopes(connection: &Connection, agent: &Agent) -> Result<Vec<String>> {
    if let Some(binding) = route_binding(connection, agent)? {
        let mut scopes = vec![
            core::AcceptedRouteBinding::account_scope(&binding.account_id),
            binding.scope()?,
        ];
        if let Some(alias) =
            crate::definitions::current_agent_route_alias(connection, agent, &binding)?
        {
            scopes.push(alias.scope()?);
        }
        Ok(scopes)
    } else {
        Ok(vec![format!("profile:{}", agent.profile)])
    }
}

pub(crate) fn read_hold(row: &rusqlite::Row<'_>) -> Result<ProviderHold> {
    let source: Option<String> = db!(row.get(2));
    Ok(ProviderHold {
        scope: db!(row.get(0)),
        kind: parse_enum(&db!(row.get::<_, String>(1)), "provider restriction")?,
        source: source.as_deref().map(decode_typed_json).transpose()?,
        retry_at: db!(row.get(3)),
        updated_at: db!(row.get(4)),
    })
}

pub(crate) fn get(db: &Connection, scope: &str) -> Result<Option<ProviderHold>> {
    let mut stmt = db!(db.prepare_cached(
        "SELECT scope,kind,source,retry_at,updated_at FROM provider_holds WHERE scope=?1"
    ));
    let mut rows = db!(stmt.query([scope]));
    db!(rows.next()).map(read_hold).transpose()
}

pub(crate) fn handoff_provider_holds(
    conn: &Connection,
    agent: &Agent,
) -> Result<Vec<ProviderHold>> {
    let mut holds = Vec::new();
    for scope in applicable_scopes(conn, agent)? {
        if let Some(hold) = get(conn, &scope)?
            && HANDOFF_HOLD_KINDS.contains(&hold.kind)
        {
            holds.push(hold);
        }
    }
    Ok(holds)
}

pub(crate) fn require_unheld_tx(conn: &Connection, agent: &Agent) -> Result<()> {
    for scope in applicable_scopes(conn, agent)? {
        if let Some(hold) = get(conn, &scope)? {
            let until = if let Some(at) = hold.retry_at {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default();
                let wait = (at as u64).saturating_sub(now.as_millis() as u64);
                format!(
                    "retry in {}",
                    core::elapsed_milliseconds_words(wait.div_ceil(1000) * 1000)
                )
            } else {
                "Sign in".to_owned()
            };
            return Err(Error::new(
                ErrorCode::ProviderHeld,
                format!(
                    "{} ({}): {}; {until}",
                    agent.profile,
                    agent.harness,
                    hold.kind.as_str()
                ),
            )
            .with_launch_wait(
                format!("{} ({})", agent.profile, agent.harness),
                hold.retry_at,
            ));
        }
    }
    Ok(())
}

pub(crate) fn retry_at(now: i64, failures: u32) -> i64 {
    now.saturating_add((60_000_i64 << failures.saturating_sub(1).min(6)).min(3_600_000))
}

pub(crate) fn record_route_failure_tx(
    tx: &Transaction<'_>,
    scope: &str,
    kind: ProviderRestrictionKind,
    source: ProviderHoldSource,
    retry_after: Option<i64>,
    now: i64,
    turn: Option<(&Agent, &core::Event)>,
) -> Result<Vec<core::Event>> {
    let failures: u32 = db!(tx
        .query_row(
            "SELECT failures FROM route_limits WHERE scope=?1",
            [scope],
            |r| r.get(0)
        )
        .optional())
    .unwrap_or(0)
        + 1;
    let retry_at = (kind != ProviderRestrictionKind::Auth).then(|| {
        retry_after
            .filter(|at| *at > now)
            .unwrap_or_else(|| retry_at(now, failures))
    });
    db!(tx.execute(
        "INSERT OR REPLACE INTO route_limits(scope,kind,source,retry_at,failures,updated_at)
                 VALUES (?1,?2,?3,?4,?5,?6)",
        params![
            scope,
            kind.as_str(),
            encode_json(&source)?,
            retry_at,
            failures,
            now
        ]
    ));
    let agent = turn.map(|(a, _)| parse_agent_id(&a.id)).transpose()?;
    Ok(vec![insert_daemon_event(
        tx,
        now,
        "provider.hold_updated",
        "provider",
        agent,
        turn.map(|(a, _)| a.generation),
        json!({"scope":scope,"kind":kind,"source":source,"retry_at":retry_at,"turn_id":turn.map(|(_,event)|&event.data["turn_id"]),"task_terminal_seq":turn.map(|(_,event)|event.seq)}),
    )?])
}

pub(crate) fn clear_route_tx(
    tx: &Transaction<'_>,
    scope: &str,
    now: i64,
) -> Result<Vec<core::Event>> {
    if db!(tx.execute("DELETE FROM route_limits WHERE scope=?1", [scope])) == 0 {
        return Ok(Vec::new());
    }
    Ok(vec![insert_daemon_event(
        tx,
        now,
        "provider.hold_cleared",
        "provider",
        None,
        None,
        json!({"scope":scope}),
    )?])
}

/// Called in the same transaction as the real turn, before another launch can use the route.
pub(crate) fn observe_turn_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    event: &core::Event,
    now: i64,
) -> Result<Vec<core::Event>> {
    let data = &event.data;
    let outcome = match event.kind.as_str() {
        "turn.completed" => serde_json::from_value(data["outcome"].clone()).unwrap_or_else(|_| {
            core::TurnOutcome::classify_legacy_status_for_harness(
                &agent.harness,
                data["status"].as_str(),
            )
        }),
        "turn.notice"
            if data["origin"] == "provider"
                && data["kind"] == "error"
                && data["will_retry"] == false
                && data["provider_restriction"].is_object() =>
        {
            core::TurnOutcome::Failure
        }
        _ => return Ok(Vec::new()),
    };
    let assignment = crate::task_attempts::agent_task_scope_on(tx, parse_agent_id(&agent.id)?)?;
    let turn_id = data["turn_id"].as_str().unwrap_or_default();
    let scope = route_scope(tx, agent)?;
    let restriction = data
        .get("provider_restriction")
        .and_then(|v| serde_json::from_value::<ProviderRestriction>(v.clone()).ok());
    if outcome == core::TurnOutcome::Success && restriction.is_none() {
        return clear_route_tx(tx, &scope, now);
    }
    if (outcome != core::TurnOutcome::Failure && restriction.is_none())
        || (assignment.is_some() && data["current"] != true)
        || (event.kind == "turn.notice" && assignment.is_none())
    {
        return Ok(Vec::new());
    }
    let cyber = data["native_error"]["code"] == core::CYBER_POLICY_REFUSAL;
    let mut events = Vec::new();
    if !cyber
        && data["origin"] != "provider_policy"
        && (restriction.is_some() || data["origin"] == "provider")
    {
        let source = ProviderHoldSource {
            harness: agent.harness.clone(),
            code: restriction.as_ref().and_then(|r| r.code.clone()),
            http_status: restriction.as_ref().and_then(|r| r.http_status),
            quota_model: data["provider_quota_model"].as_str().map(str::to_owned),
        };
        events = record_route_failure_tx(
            tx,
            &scope,
            restriction
                .as_ref()
                .map_or(ProviderRestrictionKind::Outage, |r| r.kind),
            source,
            restriction.and_then(|r| r.retry_after),
            now,
            Some((agent, event)),
        )?;
    }
    if let Some(task) = assignment {
        if cyber || !events.is_empty() {
            events.extend(crate::task_attempts::provider_failed_tx(
                tx, &task, event, &scope, cyber, now,
            )?);
        }
        events.extend(crate::task_attempts::settle_observed_report_tx(
            tx, &task, turn_id, outcome, now,
        )?);
    }
    Ok(events)
}

impl Store {
    pub fn next_provider_retry(&self) -> Result<Option<i64>> {
        Ok(db!(self.connection.query_row(
            "SELECT min(retry_at) FROM provider_holds",
            [],
            |row| row.get(0)
        )))
    }

    pub fn list_provider_holds(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<ProviderHoldsResponse> {
        let request = ProviderHoldsRequest {
            after: after.map(str::to_owned),
            limit: Some(limit),
        };
        request.validate()?;
        let mut stmt = db!(self.connection.prepare_cached(
            "SELECT scope,kind,source,retry_at,updated_at FROM provider_holds
              WHERE scope>coalesce(?1,'') ORDER BY scope LIMIT ?2"
        ));
        let mut rows = db!(stmt.query(params![after, request.effective_limit() as i64]));
        let mut holds = Vec::new();
        while let Some(row) = db!(rows.next()) {
            holds.push(read_hold(row)?);
        }
        Ok(ProviderHoldsResponse {
            next: holds.last().map(|h| h.scope.clone()),
            holds,
        })
    }

    pub fn provider_holds_for_scopes(
        &self,
        scopes: &[String],
    ) -> Result<BTreeMap<String, ProviderHold>> {
        let mut stmt = db!(self.connection.prepare_cached(
            "SELECT scope,kind,source,retry_at,updated_at FROM provider_holds
            WHERE scope IN (SELECT value FROM json_each(?1))"
        ));
        let mut rows = db!(stmt.query([encode_json(&scopes)?]));
        let mut holds = BTreeMap::new();
        while let Some(row) = db!(rows.next()) {
            let hold = read_hold(row)?;
            holds.insert(hold.scope.clone(), hold);
        }
        Ok(holds)
    }

    pub fn clear_provider_hold(
        &mut self,
        principal: &str,
        request: &ProviderClearHoldRequest,
        now: i64,
    ) -> Result<Change<ProviderClearHoldResponse>> {
        const METHOD: &str = "provider.clear_hold";
        request.validate()?;
        if principal != "owner" {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Only the owner can clear a provider hold",
            ));
        }
        let digest = canonical::digest(&json!({"scope":request.scope}))?;
        self.task_write(|tx| {
            if let Some(value) = replay_owner_write(tx, principal, &request.id, METHOD, &digest)? {
                return Ok(Change::without_events(value));
            }
            validate_id_age(&request.id, now)?;
            // The Inbox shows one sign-in per harness, so clearing it clears them all.
            let scopes: Vec<String> = {
                let mut stmt = db!(tx.prepare(
                    "SELECT other.scope FROM provider_holds h JOIN provider_holds other
                     ON other.scope=h.scope OR (h.kind='auth' AND other.kind='auth'
                        AND json_extract(other.source,'$.harness')=json_extract(h.source,'$.harness'))
                     WHERE h.scope=?1"
                ));
                db!(
                    db!(stmt.query_map([&request.scope], |row| row.get(0)))
                        .collect::<rusqlite::Result<_>>()
                )
            };
            let mut events = Vec::new();
            for scope in &scopes {
                events.extend(clear_route_tx(tx, scope, now)?);
            }
            let value = ProviderClearHoldResponse {
                id: request.id.clone(),
                scope: request.scope.clone(),
                cleared: !events.is_empty(),
            };
            insert_write_tx(
                tx,
                &request.id,
                principal,
                METHOD,
                &digest,
                &encode_json(&value)?,
                now,
            )?;
            Ok(Change { value, events })
        })
    }
}
