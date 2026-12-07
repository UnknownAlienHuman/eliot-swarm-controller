//! Writes to the display-only chat organization overlay.

use rusqlite::{Transaction, params};

pub(super) struct ChatOverlayUpdate<'a> {
    pub(super) agent: i64,
    pub(super) project_link: Option<&'a str>,
    pub(super) tags_json: &'a str,
    pub(super) revision: i64,
    pub(super) content_source: Option<&'a str>,
}

pub(super) fn upsert_chat_overlay_tx(
    tx: &Transaction<'_>,
    overlay: ChatOverlayUpdate<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO chat_organization(agent, project_link, tags, revision, content_source)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(agent) DO UPDATE SET project_link = excluded.project_link,
                         tags = excluded.tags, revision = excluded.revision,
                         content_source = excluded.content_source",
        params![
            overlay.agent,
            overlay.project_link,
            overlay.tags_json,
            overlay.revision,
            overlay.content_source,
        ],
    )
}

pub(super) struct ChatContinuation<'a> {
    pub(super) agent: i64,
    pub(super) continued_from: &'a str,
}

pub(super) fn record_chat_continuation_tx(
    tx: &Transaction<'_>,
    continuation: ChatContinuation<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT INTO chat_organization(agent, project_link, tags, continued_from)
                             VALUES (?1, NULL, '[]', ?2)
                             ON CONFLICT(agent) DO UPDATE SET continued_from = excluded.continued_from,
                                 revision = chat_organization.revision + 1",
        params![continuation.agent, continuation.continued_from],
    )
}

pub(super) fn delete_agent_tree_chat_overlays_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM chat_organization WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}
