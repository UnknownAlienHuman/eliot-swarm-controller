//! Writes to retained Git edit attribution.

use rusqlite::{Transaction, params};

pub(super) struct AttributedEdit<'a> {
    pub(super) agent: i64,
    pub(super) generation: i64,
    pub(super) workspace: &'a str,
    pub(super) path: &'a str,
    pub(super) updated_at: i64,
}

pub(super) fn upsert_attributed_edit_tx(
    tx: &Transaction<'_>,
    edit: AttributedEdit<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO agent_edits(agent, generation, workspace, path, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(agent, generation, path) DO UPDATE
             SET updated_at = MAX(agent_edits.updated_at, excluded.updated_at)",
        params![
            edit.agent,
            edit.generation,
            edit.workspace,
            edit.path,
            edit.updated_at
        ],
    )
}

pub(super) struct CleanEditPaths<'a> {
    pub(super) workspace: &'a str,
    pub(super) paths_json: &'a str,
    pub(super) observed_at: i64,
}

pub(super) fn delete_clean_edit_paths_tx(
    tx: &Transaction<'_>,
    clean: CleanEditPaths<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM agent_edits WHERE workspace = ?1
                         AND path IN (SELECT value FROM json_each(?2)) AND updated_at <= ?3",
        params![clean.workspace, clean.paths_json, clean.observed_at],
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
