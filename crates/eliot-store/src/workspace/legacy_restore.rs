//! Recovery for inherited checkpoint writes. No new restore is admitted.

use super::*;

// The destination need not belong to an Agent. Compare the original
// checkout and Git identity even after moving or replacing a worktree.
pub(crate) fn restore_reservation(
    db: &Connection,
    path: Option<&str>,
    common_dir: Option<&str>,
) -> Result<Option<String>> {
    let mut stmt = db
        .prepare_cached("SELECT id, workspace, common_dir FROM checkpoint_restore_intents")
        .map_err(sql_error!())?;
    let mut rows = stmt.query([]).map_err(sql_error!())?;
    let mut reserved = std::collections::BTreeMap::new();
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let id: String = row.get(0).map_err(sql_error!())?;
        let root: String = row.get(1).map_err(sql_error!())?;
        let git: String = row.get(2).map_err(sql_error!())?;
        if path.is_some_and(|path| !root.is_empty() && workspace_paths_overlap(path, &root)) {
            return Ok(Some(id));
        }
        if !git.is_empty() {
            reserved.insert(core::workspace_path_key(&git).into_owned(), id);
        }
    }
    if reserved.is_empty() {
        return Ok(None);
    }
    if let Some(id) =
        common_dir.and_then(|dir| reserved.get(core::workspace_path_key(dir).as_ref()))
    {
        return Ok(Some(id.clone()));
    }
    // Path-only launch and cleanup can name a subdirectory of a known
    // linked checkout. Use the same overlap rule as for the original.
    let Some(path) = path else { return Ok(None) };
    let mut linked = db
        .prepare_cached(
            "SELECT worktree_path, repo_common_dir FROM workspaces WHERE phase<>'removed'
             UNION ALL SELECT checkout, repo_common_dir FROM project_registrations
             UNION ALL SELECT json_extract(workspace_json,'$.worktree_path'),
                              json_extract(workspace_json,'$.repo_common_dir')
               FROM task_attempt_custody WHERE workspace_json IS NOT NULL
                 AND workspace_state NOT IN ('removed','not_reserved')",
        )
        .map_err(sql_error!())?;
    let mut checkouts = linked.query([]).map_err(sql_error!())?;
    while let Some(checkout) = checkouts.next().map_err(sql_error!())? {
        let dir: String = checkout.get(1).map_err(sql_error!())?;
        if let Some(id) = reserved.get(core::workspace_path_key(&dir).as_ref()) {
            let root: String = checkout.get(0).map_err(sql_error!())?;
            if !root.is_empty() && workspace_paths_overlap(path, &root) {
                return Ok(Some(id.clone()));
            }
        }
    }
    Ok(None)
}

pub(crate) fn reconcile_checkpoint_restores(store: &mut Store) -> Result<()> {
    if store
        .connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM checkpoint_restore_intents)",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error!())?
    {
        let tx = store
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        settle_proven_restores(&tx)?;
        commit_transaction(tx, &store.write_faulted)?;
    }
    Ok(())
}

// 8d2660f3, work_truth::settle_checkpoint_restore. Only a successful
// original receipt proves completion. Neither applying=0 nor missing writer
// fields rule out a later effect outside the restored SQLite snapshot.
fn settle_proven_restores(tx: &Transaction<'_>) -> Result<()> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Restored {
        head: String,
        paths: Vec<String>,
    }
    let mut stmt = tx
        .prepare(
            "SELECT r.id,r.workspace,r.common_dir,w.payload_digest,w.result
             FROM checkpoint_restore_intents r JOIN writes w ON w.id=r.id
             WHERE w.principal='owner' AND w.method='checkpoint.restore' AND w.result<>'null'
               AND typeof(w.payload_digest)='blob' AND length(w.payload_digest)=32
               AND r.writer_boot IS NULL AND r.writer_identity IS NULL
               AND r.writer_namespace IS NULL AND r.custody_error IS NULL",
        )
        .map_err(sql_error!())?;
    let mut rows = stmt.query([]).map_err(sql_error!())?;
    let mut settled = Vec::new();
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let result: String = row.get(4).map_err(sql_error!())?;
        let Ok(Ok(restored)) =
            serde_json::from_str::<std::result::Result<Restored, Value>>(&result)
        else {
            continue;
        };
        let id: String = row.get(0).map_err(sql_error!())?;
        let path: String = row.get(1).map_err(sql_error!())?;
        let dir: String = row.get(2).map_err(sql_error!())?;
        let digest: Vec<u8> = row.get(3).map_err(sql_error!())?;
        if !core::api::is_git_oid(&restored.head)
            || restored.paths.iter().any(String::is_empty)
            || require_absolute_workspace_path(&path).is_err()
            || require_absolute_workspace_path(&dir).is_err()
        {
            continue;
        }
        // Older requests hashed the supplied checkout before canonicalization.
        // If it cannot be reconstructed exactly, keep the original fence.
        let mut refs = tx
            .prepare_cached(
                "SELECT agent,generation,checkpoint_ref FROM git_checkpoint_restore_points
                 UNION ALL SELECT agent,generation,checkpoint_ref FROM git_checkpoints
                 WHERE checkpoint_ref IS NOT NULL AND oid IS NOT NULL",
            )
            .map_err(sql_error!())?;
        let mut candidates = refs.query([]).map_err(sql_error!())?;
        while let Some(candidate) = candidates.next().map_err(sql_error!())? {
            let agent = format_agent_id(candidate.get(0).map_err(sql_error!())?);
            let generation: i64 = candidate.get(1).map_err(sql_error!())?;
            let checkpoint_ref: String = candidate.get(2).map_err(sql_error!())?;
            if canonical::digest(&json!({
                "id":id, "workspace":path, "agent":agent,
                "generation":generation, "checkpoint_ref":checkpoint_ref
            }))? == digest
            {
                settled.push(id);
                break;
            }
        }
    }
    for id in settled {
        tx.execute("DELETE FROM checkpoint_restore_intents WHERE id=?1", [id])
            .map_err(sql_error!())?;
    }
    Ok(())
}
