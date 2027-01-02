//! Writes to retained Git edit attribution.

use rusqlite::{Transaction, params};

pub(super) fn record_edit_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    workspace: &str,
    path: &str,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
            "INSERT INTO agent_edits(agent,generation,workspace,path,updated_at) VALUES (?1,?2,?3,?4,?5)
             ON CONFLICT(agent,generation,path) DO UPDATE SET updated_at=excluded.updated_at",
            params![agent,generation,workspace,path,now],
        )?;
    Ok(())
}

pub(super) fn retain_changed_paths_tx(
    tx: &Transaction<'_>,
    workspace: &str,
    paths: &str,
    observed_at: i64,
) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM agent_edits WHERE workspace=?1
            AND path NOT IN (SELECT value FROM json_each(?2)) AND updated_at <= ?3",
        params![workspace, paths, observed_at],
    )
}

pub(super) fn delete_workspace_edits_tx(
    tx: &Transaction<'_>,
    workspace: &str,
) -> rusqlite::Result<usize> {
    tx.execute("DELETE FROM agent_edits WHERE workspace = ?1", [workspace])
}

pub(super) fn delete_agent_tree_edits_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM agent_edits WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}
