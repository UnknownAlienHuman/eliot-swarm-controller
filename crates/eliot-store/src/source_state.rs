//! SQL ownership for durable source-state writes.

use rusqlite::{Connection, params, types::Value};

/// One gap record for a source row. `updated_at` is `None` for the git
/// gaps, which predate the column's use in gap writes and leave it alone;
/// `empty_only` guards the git restart seed so it cannot overwrite an
/// already acknowledged gap.
pub(super) struct GapWrite<'a> {
    pub id: &'a str,
    pub digest: Option<&'a [u8]>,
    pub from: Option<&'a str>,
    pub to: Option<&'a str>,
    pub seq: i64,
    pub updated_at: Option<i64>,
    pub agent: i64,
    pub generation: i64,
    pub source: &'a str,
    pub empty_only: bool,
}

pub(super) struct BatchReceiptWrite<'a> {
    pub cursor: Option<&'a str>,
    pub last_store_seq: i64,
    pub batch_id: &'a str,
    pub batch_digest: &'a [u8],
    pub first_seq: i64,
    pub last_seq: i64,
    pub state: &'a str,
    pub updated_at: i64,
    pub agent: i64,
    pub generation: i64,
    pub source: &'a str,
    pub dropped: i64,
    pub replay: &'a str,
}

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

pub(super) fn record_gap(
    connection: &Connection,
    write: GapWrite<'_>,
    only_open: bool,
) -> rusqlite::Result<usize> {
    let mut sql = String::from(
        "UPDATE source_state SET gap_id = ?, gap_digest = ?, gap_from = ?, gap_to = ?, gap_seq = ?",
    );
    let mut values: Vec<Value> = vec![
        Value::Text(write.id.to_owned()),
        write
            .digest
            .map_or(Value::Null, |digest| Value::Blob(digest.to_vec())),
        write
            .from
            .map_or(Value::Null, |text| Value::Text(text.to_owned())),
        write
            .to
            .map_or(Value::Null, |text| Value::Text(text.to_owned())),
        Value::from(write.seq),
    ];
    if let Some(updated_at) = write.updated_at {
        sql.push_str(", updated_at = ?");
        values.push(Value::from(updated_at));
    }
    sql.push_str(" WHERE agent = ? AND generation = ? AND source = ?");
    values.push(Value::from(write.agent));
    values.push(Value::from(write.generation));
    values.push(Value::Text(write.source.to_owned()));
    if write.empty_only {
        sql.push_str(
            " AND gap_id IS NULL AND gap_digest IS NULL AND gap_from IS NULL
              AND gap_to IS NULL AND gap_seq IS NULL",
        );
    }
    if only_open {
        sql.push_str(" AND state = 'open'");
    }
    connection.execute(&sql, rusqlite::params_from_iter(values.iter()))
}

pub(super) fn advance_git_cursor(
    connection: &Connection,
    cursor: &str,
    last_store_seq: Option<i64>,
    updated_at: i64,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET cursor = ?1, last_store_seq = COALESCE(?2, last_store_seq), updated_at = ?3
         WHERE agent = ?4 AND generation = ?5 AND source = 'git'",
        params![cursor, last_store_seq, updated_at, agent, generation],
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

pub(super) fn advance_process_source_seq(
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
    connection: &Connection,
    write: BatchReceiptWrite<'_>,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state
         SET cursor = ?1, last_store_seq = COALESCE(NULLIF(?2, 0), last_store_seq), last_batch_id = ?3,
             last_batch_digest = ?4, last_batch_first_seq = ?5,
             last_batch_last_seq = ?6, state = ?7, updated_at = ?8,
             last_batch_dropped = ?12, last_batch_replay = ?13
         WHERE agent = ?9 AND generation = ?10 AND source = ?11",
        params![write.cursor, write.last_store_seq, write.batch_id, write.batch_digest, write.first_seq, write.last_seq, write.state, write.updated_at, write.agent, write.generation, write.source, write.dropped, write.replay],
    )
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
