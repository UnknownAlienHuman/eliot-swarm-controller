//! SQL ownership for durable source-state writes.

use rusqlite::{Connection, params};

pub(super) struct GitRestartGap<'a> {
    pub id: &'a str,
    pub digest: &'a [u8],
    pub from: &'a str,
    pub to: &'a str,
    pub seq: i64,
    pub agent: i64,
    pub generation: i64,
}

pub(super) struct GitObservationGap<'a> {
    pub id: &'a str,
    pub digest: &'a [u8],
    pub from: Option<&'a str>,
    pub to: Option<&'a str>,
    pub seq: i64,
    pub agent: i64,
    pub generation: i64,
}

pub(super) struct OpenEndedGap<'a> {
    pub id: &'a str,
    pub digest: &'a [u8],
    pub from: Option<&'a str>,
    pub seq: i64,
    pub updated_at: i64,
    pub agent: i64,
    pub generation: i64,
    pub source: &'a str,
}

pub(super) struct SourceGapWrite<'a> {
    pub id: &'a str,
    pub digest: Option<&'a [u8]>,
    pub from: Option<&'a str>,
    pub to: Option<&'a str>,
    pub seq: i64,
    pub updated_at: i64,
    pub agent: i64,
    pub generation: i64,
    pub source: &'a str,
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

pub(super) fn close_os(
    connection: &Connection,
    updated_at: i64,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET state = 'closed', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND source = 'os' AND state = 'open'",
        params![updated_at, agent, generation],
    )
}

pub(super) fn close_non_native_for_resume(
    connection: &Connection,
    updated_at: i64,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET state = 'closed', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND state = 'open' AND source NOT IN ('os', 'git', 'workspace_process')",
        params![updated_at, agent, generation],
    )
}

pub(super) fn record_git_restart_gap(
    connection: &Connection,
    write: GitRestartGap<'_>,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET gap_id=?1,gap_digest=?2,gap_from=?3,gap_to=?4,gap_seq=?5
         WHERE agent=?6 AND generation=?7 AND source='git'
           AND gap_id IS NULL AND gap_digest IS NULL AND gap_from IS NULL
           AND gap_to IS NULL AND gap_seq IS NULL",
        params![
            write.id,
            write.digest,
            write.from,
            write.to,
            write.seq,
            write.agent,
            write.generation
        ],
    )
}

pub(super) fn set_git_source_status(
    connection: &Connection,
    state: &str,
    health: &str,
    updated_at: i64,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET state = ?1, health = ?2, updated_at = ?3
         WHERE agent = ?4 AND generation = ?5 AND source = 'git'",
        params![state, health, updated_at, agent, generation],
    )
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

pub(super) fn record_git_observation_gap(
    connection: &Connection,
    write: GitObservationGap<'_>,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET gap_id = ?1, gap_digest = ?2, gap_from = ?3,
         gap_to = ?4, gap_seq = ?5 WHERE agent = ?6 AND generation = ?7 AND source = 'git'",
        params![
            write.id,
            write.digest,
            write.from,
            write.to,
            write.seq,
            write.agent,
            write.generation
        ],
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

pub(super) fn set_process_source_status(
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

pub(super) fn close_workspace_process_source(
    connection: &Connection,
    state: &str,
    health: &str,
    updated_at: i64,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET state = ?1, health = ?2, updated_at = ?3
         WHERE agent = ?4 AND generation = ?5 AND source = 'workspace_process' AND state = 'open'",
        params![state, health, updated_at, agent, generation],
    )
}

pub(super) fn close_unspawned_start_sources(
    connection: &Connection,
    updated_at: i64,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET state='closed', health='error', updated_at=?1
         WHERE agent=?2 AND generation=?3 AND source NOT IN ('git','workspace_process')",
        params![updated_at, agent, generation],
    )
}

pub(super) fn close_lost_sources(
    connection: &Connection,
    updated_at: i64,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET state = 'closed', health = 'stale', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND source NOT IN ('os', 'git', 'workspace_process')",
        params![updated_at, agent, generation],
    )
}

pub(super) fn close_failed_sources(
    connection: &Connection,
    updated_at: i64,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET state = 'closed', health = 'error', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND source NOT IN ('os', 'git', 'workspace_process')",
        params![updated_at, agent, generation],
    )
}

pub(super) fn close_stopped_sources(
    connection: &Connection,
    updated_at: i64,
    agent: i64,
    generation: i64,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET state = 'closed', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND source NOT IN ('os', 'git', 'workspace_process')",
        params![updated_at, agent, generation],
    )
}

pub(super) fn record_child_gap(
    connection: &Connection,
    write: OpenEndedGap<'_>,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET gap_id = ?1, gap_digest = ?2, gap_from = ?3,
         gap_to = NULL, gap_seq = ?4, updated_at = ?5
         WHERE agent = ?6 AND generation = ?7 AND source = ?8",
        params![
            write.id,
            write.digest,
            write.from,
            write.seq,
            write.updated_at,
            write.agent,
            write.generation,
            write.source
        ],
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

pub(super) fn record_source_gap(
    connection: &Connection,
    write: SourceGapWrite<'_>,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET gap_id = ?1, gap_digest = ?2, gap_from = ?3, gap_to = ?4,
         gap_seq = ?5, updated_at = ?6 WHERE agent = ?7 AND generation = ?8 AND source = ?9",
        params![
            write.id,
            write.digest,
            write.from,
            write.to,
            write.seq,
            write.updated_at,
            write.agent,
            write.generation,
            write.source
        ],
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

pub(super) fn close_handoff_predecessor(
    connection: &Connection,
    updated_at: i64,
    agent: i64,
    generation: i64,
    source: &str,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET state = 'closed', updated_at = ?1
         WHERE agent = ?2 AND generation = ?3 AND source = ?4 AND state = 'open'",
        params![updated_at, agent, generation, source],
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

pub(super) fn record_handoff_unavailable_gap(
    connection: &Connection,
    write: OpenEndedGap<'_>,
) -> rusqlite::Result<usize> {
    connection.execute(
        "UPDATE source_state SET gap_id = ?1, gap_digest = ?2, gap_from = ?3,
         gap_to = NULL, gap_seq = ?4, updated_at = ?5
         WHERE agent = ?6 AND generation = ?7 AND source = ?8 AND state = 'open'",
        params![
            write.id,
            write.digest,
            write.from,
            write.seq,
            write.updated_at,
            write.agent,
            write.generation,
            write.source
        ],
    )
}

pub(super) fn delete_agent_tree_rows(connection: &Connection) -> rusqlite::Result<usize> {
    connection.execute(
        "DELETE FROM source_state WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}
