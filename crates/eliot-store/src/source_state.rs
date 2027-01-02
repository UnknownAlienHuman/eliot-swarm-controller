//! SQL ownership for durable source-state writes.

use rusqlite::{Connection, params, types::Value};

/// Which sources a bulk close targets: exactly one, or all but a set.
pub(super) enum SourceSet<'a> {
    Only(&'a str),
    Excluding(&'a [&'a str]),
}

/// The shared outcome of a bulk close: the target state, the health to
/// assign (callers that only close leave it `None`), and whether the
/// close is restricted to still-open rows.
pub(super) struct SourceClose<'a> {
    pub sources: SourceSet<'a>,
    pub state: &'a str,
    pub health: Option<&'a str>,
    pub only_open: bool,
}

pub(super) fn set_source_status(
    connection: &Connection,
    state: &str,
    health: &str,
    updated_at: i64,
    agent: i64,
    generation: i64,
    source: &str,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET state = ?1, health = ?2, updated_at = ?3
         WHERE agent = ?4 AND generation = ?5 AND source = ?6",
        params![state, health, updated_at, agent, generation, source],
    )
}

/// Close sources of one generation with the outcome `close` describes.
pub(super) fn close_sources(
    connection: &Connection,
    updated_at: i64,
    agent: i64,
    generation: i64,
    close: SourceClose<'_>,
) -> rusqlite::Result<usize> {
    let mut sql = String::from("UPDATE source_state SET state = ?, updated_at = ?");
    let mut values: Vec<Value> = vec![Value::Text(close.state.to_owned()), Value::from(updated_at)];
    if let Some(health) = close.health {
        sql.push_str(", health = ?");
        values.push(Value::Text(health.to_owned()));
    }
    sql.push_str(" WHERE agent = ? AND generation = ?");
    values.push(Value::from(agent));
    values.push(Value::from(generation));
    match close.sources {
        SourceSet::Only(source) => {
            sql.push_str(" AND source = ?");
            values.push(Value::Text(source.to_owned()));
        }
        SourceSet::Excluding(excluded) => {
            sql.push_str(" AND source NOT IN (");
            for (index, source) in excluded.iter().enumerate() {
                if index > 0 {
                    sql.push_str(", ");
                }
                sql.push('?');
                values.push(Value::Text((*source).to_owned()));
            }
            sql.push(')');
        }
    }
    if close.only_open {
        sql.push_str(" AND state = 'open'");
    }
    connection.execute(&sql, rusqlite::params_from_iter(values.iter()))
}

pub(super) fn close_native(
    tx: &rusqlite::Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
) -> super::Result<Vec<String>> {
    let mut close=db!(tx.prepare(
        "UPDATE source_state SET state='closed',updated_at=?3 WHERE agent=?1 AND generation=?2
         AND source NOT IN ('daemon','os','git','workspace_process') AND state='open' RETURNING source"));
    let rows = db!(close.query_map(params![agent, generation, now], |row| row
        .get::<_, String>(0)));
    let mut sources = db!(rows.collect::<rusqlite::Result<Vec<_>>>());
    sources.sort_unstable();
    Ok(sources)
}

pub(super) fn record_gap(
    connection: &Connection,
    agent: i64,
    gap: &eliot_core::SourceGap,
    digest: &[u8],
    seq: i64,
    now: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET gap_id=?1, gap_digest=?2, gap_from=?3, gap_to=?4, gap_seq=?5, updated_at=?6
         WHERE agent=?7 AND generation=?8 AND source=?9",
        params![gap.gap_id,digest,gap.from,gap.to,seq,now,agent,gap.generation,gap.source],
    )
}

pub(super) fn stale_observe_only_at_restart(
    connection: &Connection,
    updated_at: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET health = 'stale', updated_at = ?1 WHERE state = 'open'
         AND EXISTS(SELECT 1 FROM agents a WHERE a.id = source_state.agent AND a.observe_only = 1)",
        params![updated_at],
    )
}

pub(super) fn stale_native_at_restart(
    connection: &Connection,
    updated_at: i64,
    excluded_os_agents_json: &str,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET health = 'stale', updated_at = ?1
         WHERE source IN ('os', 'git', 'workspace_process') AND state = 'open'
           AND (source <> 'os' OR agent NOT IN (SELECT value FROM json_each(?2)))",
        params![updated_at, excluded_os_agents_json],
    )
}

pub(super) fn open_source(
    connection: &Connection,
    agent: i64,
    generation: i64,
    source: &str,
    updated_at: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "INSERT INTO source_state(agent, generation, source, state, health, updated_at)
         VALUES (?1, ?2, ?3, 'open', 'ok', ?4)",
        params![agent, generation, source, updated_at],
    )
}

pub(super) fn stale_observed_sources(
    connection: &Connection,
    updated_at: i64,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET health = 'stale', updated_at = ?1 WHERE agent = ?2 AND generation = ?3
         AND source NOT IN ('daemon','os','git','workspace_process') AND state = 'open'",
        params![updated_at, agent, generation],
    )
}

pub(super) fn update_observed_health(
    connection: &Connection,
    health: &str,
    updated_at: i64,
    agent: i64,
    generation: i64,
    source: &str,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET health = ?1, updated_at = ?2
         WHERE agent = ?3 AND generation = ?4 AND source = ?5 AND state = 'open'",
        params![health, updated_at, agent, generation, source],
    )
}

pub(super) fn advance_source_seq(
    connection: &Connection,
    last_store_seq: Option<i64>,
    updated_at: i64,
    agent: i64,
    generation: i64,
    source: &str,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET last_store_seq = COALESCE(?1, last_store_seq), updated_at = ?2
         WHERE agent = ?3 AND generation = ?4 AND source = ?5",
        params![last_store_seq, updated_at, agent, generation, source],
    )
}

pub(super) fn commit_batch_receipt(
    tx: &rusqlite::Transaction<'_>,
    agent: i64,
    batch: &super::PreparedSourceBatch,
    ack: &eliot_core::BatchAck,
    terminal: bool,
    now: i64,
) -> super::Result<()> {
    let source = batch.as_batch();
    db!(tx.execute(
        "UPDATE source_state SET cursor=?1, last_store_seq=CASE WHEN ?2>coalesce(last_store_seq,0) THEN ?2 ELSE last_store_seq END,
         last_batch_id=?3, last_batch_digest=?4, last_batch_ack=?5, state=?6, updated_at=?7
         WHERE agent=?8 AND generation=?9 AND source=?10",
        params![
            ack.cursor,
            ack.last_seq,
            source.batch_id,
            batch.digest,
            super::encode_json(ack)?,
            if terminal { "closed" } else { "open" },
            now,
            agent,
            source.generation,
            source.source
        ],
    ));
    Ok(())
}

pub(super) fn record_handoff_receipt(
    connection: &Connection,
    last_handoff_digest: &[u8],
    last_handoff: &str,
    updated_at: i64,
    agent: i64,
    generation: i64,
    source: &str,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET last_handoff_digest = ?1, last_handoff = ?2, updated_at = ?3
         WHERE agent = ?4 AND generation = ?5 AND source = ?6 AND state = 'open'",
        params![
            last_handoff_digest,
            last_handoff,
            updated_at,
            agent,
            generation,
            source
        ],
    )
}

pub(super) fn mark_handoff_source_stale(
    connection: &Connection,
    state: &str,
    updated_at: i64,
    agent: i64,
    generation: i64,
    source: &str,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET health = 'stale', state = ?1, updated_at = ?2
         WHERE agent = ?3 AND generation = ?4 AND source = ?5",
        params![state, updated_at, agent, generation, source],
    )
}

pub(super) fn delete_agent_tree_rows(connection: &Connection) -> rusqlite::Result<usize> {
    connection.execute(
        "DELETE FROM source_state WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}
