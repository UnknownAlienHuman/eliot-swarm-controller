use super::super::{Error, Result, encode_json};
use eliot_core::ErrorCode;
use eliot_core::{
    ProviderHold, ProviderHoldState, ProviderRestrictionKind,
    api::{ProviderHoldsRequest, ProviderHoldsResponse},
};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use std::collections::BTreeMap;

type RawHold = (
    String,
    String,
    Option<i64>,
    Option<i64>,
    Option<String>,
    String,
    i64,
    i64,
    u32,
    bool,
    Option<String>,
);

pub(super) fn get(connection: &Connection, scope: &str) -> Result<Option<ProviderHold>> {
    let raw = connection
        .query_row(
            "SELECT scope, kind, retry_after, next_probe_at, probe_command, state, updated_at,
                    held_since, automatic_probes, probe_outcome_unknown, source
             FROM provider_holds WHERE scope = ?1",
            [scope],
            raw_hold_from_row,
        )
        .optional()
        .map_err(sql_error!())?;
    raw.map(hold_from_raw).transpose()
}

pub(super) fn get_many(
    connection: &Connection,
    scopes: &[String],
) -> Result<BTreeMap<String, ProviderHold>> {
    query_scopes(connection, scopes, false)
}

pub(super) fn projected_scopes(
    connection: &Connection,
    scopes: &[String],
) -> Result<BTreeMap<String, ProviderHold>> {
    query_scopes(connection, scopes, true)
}

fn query_scopes(
    connection: &Connection,
    scopes: &[String],
    project: bool,
) -> Result<BTreeMap<String, ProviderHold>> {
    if scopes.is_empty() {
        return Ok(BTreeMap::new());
    }
    let encoded = encode_json(&scopes)?;
    let mut statement = connection
        .prepare(
            "SELECT h.scope, h.kind, h.retry_after, h.next_probe_at, h.probe_command,
                    h.state, h.updated_at, h.held_since, h.automatic_probes, h.probe_outcome_unknown,
                    h.source, requested.value
             FROM json_each(?1) AS requested
             CROSS JOIN provider_holds AS h
             WHERE h.scope = requested.value OR h.mapped_scope = requested.value
             ORDER BY h.updated_at DESC, h.scope",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![encoded], |row| {
            Ok((raw_hold_from_row(row)?, row.get::<_, String>(11)?))
        })
        .map_err(sql_error!())?;
    let mut holds = BTreeMap::new();
    for row in rows {
        let (raw, requested) = row.map_err(sql_error!())?;
        let hold = hold_from_raw(raw)?;
        let key = if project {
            requested
        } else {
            hold.scope.clone()
        };
        holds.entry(key).or_insert(hold);
    }
    Ok(holds)
}

pub(super) fn list_page(
    connection: &Connection,
    after: Option<&str>,
    limit: usize,
) -> Result<ProviderHoldsResponse> {
    let request = ProviderHoldsRequest {
        after: after.map(str::to_owned),
        limit: Some(limit),
    };
    request.validate()?;
    let sql_limit = i64::try_from(request.effective_limit())
        .map_err(|_| Error::new(ErrorCode::Invalid, "provider hold page limit is invalid"))?;

    let mut statement = connection
        .prepare(
            "SELECT scope, kind, retry_after, next_probe_at, probe_command, state, updated_at,
                    held_since, automatic_probes, probe_outcome_unknown, source
             FROM provider_holds
             WHERE (?1 IS NULL OR scope > ?1)
             ORDER BY scope
             LIMIT ?2",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(params![after, sql_limit], raw_hold_from_row)
        .map_err(sql_error!())?;
    let mut holds = Vec::new();
    for row in rows {
        holds.push(hold_from_raw(row.map_err(sql_error!())?)?);
    }

    let response = ProviderHoldsResponse {
        next: holds.last().map(|hold| hold.scope.clone()),
        holds,
    };
    request.validate_response(&response)?;
    Ok(response)
}

pub(super) fn attention(connection: &Connection, limit: usize) -> Result<Vec<ProviderHold>> {
    let mut statement = connection
        .prepare(
            "SELECT scope, kind, retry_after, next_probe_at, probe_command, state, updated_at,
                held_since, automatic_probes, probe_outcome_unknown, source
         FROM provider_holds
         WHERE probe_outcome_unknown = 1 OR (automatic_probes >= ?1 AND retry_after IS NULL)
            OR (scope LIKE 'account:%' AND instr(substr(scope, 9), '.') = 0)
         ORDER BY scope LIMIT ?2",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(
            params![eliot_core::MAX_AUTOMATIC_PROVIDER_PROBES, limit as i64],
            raw_hold_from_row,
        )
        .map_err(sql_error!())?;
    rows.map(|row| hold_from_raw(row.map_err(sql_error!())?))
        .collect()
}

pub(super) fn clear_hold_tx(
    transaction: &Transaction<'_>,
    scope: &str,
    expected_probe: Option<&str>,
) -> Result<bool> {
    let Some(hold) = get(transaction, scope)? else {
        return if expected_probe.is_none() {
            Ok(false)
        } else {
            Err(Error::new(
                ErrorCode::BadState,
                "provider hold probe binding is no longer present",
            ))
        };
    };

    let task_probe: bool = transaction
        .query_row(
            "SELECT task_probe_op IS NOT NULL FROM provider_holds WHERE scope=?1",
            [scope],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if task_probe || (hold.state == ProviderHoldState::Probing && hold.probe_command.is_some()) {
        return Err(Error::new(
            ErrorCode::BadState,
            "provider hold probe is unresolved",
        ));
    }
    if hold.probe_command.as_deref() != expected_probe {
        return Err(Error::new(
            ErrorCode::BadState,
            "provider hold probe binding changed",
        ));
    }

    let changed = transaction
        .execute(
            "DELETE FROM provider_holds
             WHERE scope = ?1 AND state = 'held' AND probe_command IS NULL AND task_probe_op IS NULL",
            [scope],
        )
        .map_err(sql_error!())?;
    Ok(changed == 1)
}

fn raw_hold_from_row(row: &Row<'_>) -> rusqlite::Result<RawHold> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
        row.get(9)?,
        row.get(10)?,
    ))
}

fn hold_from_raw(raw: RawHold) -> Result<ProviderHold> {
    let (
        scope,
        kind,
        retry_after,
        next_probe_at,
        probe_command,
        state,
        updated_at,
        held_since,
        automatic_probes,
        probe_outcome_unknown,
        source,
    ) = raw;
    let kind = match kind.as_str() {
        "rate_limit" => ProviderRestrictionKind::RateLimit,
        "quota" => ProviderRestrictionKind::Quota,
        "auth" => ProviderRestrictionKind::Auth,
        "model_removed" => ProviderRestrictionKind::ModelRemoved,
        "model_mismatch" => ProviderRestrictionKind::ModelMismatch,
        "breaker" => ProviderRestrictionKind::Breaker,
        "outage" => ProviderRestrictionKind::Outage,
        _ => {
            return Err(Error::new(
                ErrorCode::Internal,
                "unknown provider hold kind",
            ));
        }
    };
    let state = match state.as_str() {
        "held" => ProviderHoldState::Held,
        "probing" => ProviderHoldState::Probing,
        _ => {
            return Err(Error::new(
                ErrorCode::Internal,
                "unknown provider hold state",
            ));
        }
    };
    let hold = ProviderHold {
        scope,
        kind,
        source: source
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| Error::new(ErrorCode::Internal, "invalid stored provider hold source"))?,
        retry_after,
        next_probe_at,
        probe_command,
        state,
        updated_at,
        held_since,
        automatic_probes,
        probe_outcome_unknown,
    };
    hold.validate_retained()
        .map_err(|_| Error::new(ErrorCode::Internal, "provider hold row is invalid"))?;
    Ok(hold)
}
