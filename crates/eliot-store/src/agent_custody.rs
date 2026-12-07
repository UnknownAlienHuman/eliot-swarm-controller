//! Retained process, artifact, and source evidence for Agent custody.

use super::Result;
use rusqlite::{Connection, OptionalExtension, params};

pub(super) struct CustodyBlocker {
    pub(super) detail: String,
    pub(super) unknown_artifact: bool,
}

/// A settled managed workspace keeps its process source open until removal.
/// Only delete preflight can defer that exact generation's source. Every
/// live process remains a blocker, and record deletion requires closure.
pub(super) fn custody_blocker_tx(
    tx: &Connection,
    agent: i64,
    observers: bool,
    workspace_cleanup_generation: Option<i64>,
) -> Result<Option<CustodyBlocker>> {
    tx.query_row(
        "SELECT state||' '||role||' process '||pid||' ('||owner||')',0 AS unknown_artifact FROM processes
             WHERE state IN ('running','unknown')
               AND (owner GLOB 'agent:a'||?1||'#*' OR owner GLOB 'workspace:a'||?1||'#*')
         UNION ALL SELECT 'unknown artifact '||id,1 FROM artifacts WHERE agent=?1 AND json_extract(body,'$.state')='unknown'
         UNION ALL SELECT 'open '||source||' source (generation '||generation||')',0 FROM source_state
             WHERE agent=?1 AND state='open' AND source!='daemon'
               AND (?2 OR source NOT IN ('os','git','workspace_process'))
               AND NOT (source='workspace_process' AND generation IS ?3)
         ORDER BY unknown_artifact LIMIT 1",
        params![agent, observers, workspace_cleanup_generation],
        |row| Ok(CustodyBlocker {
            detail: row.get(0)?,
            unknown_artifact: row.get(1)?,
        }),
    )
    .optional()
    .map_err(sql_error!())
}
