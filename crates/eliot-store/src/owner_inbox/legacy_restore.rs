use super::*;

pub(super) fn project_legacy_restores(
    db: &Connection,
    now: i64,
    items: &mut dyn OwnerInboxItemSink,
    id: Option<&str>,
) -> eliot_core::Result<()> {
    let mut stmt = db
        .prepare_cached(&format!(
            "SELECT w.id, w.created_at, r.workspace, r.common_dir
             FROM writes w LEFT JOIN checkpoint_restore_intents r ON r.id=w.id
             WHERE w.principal='owner' AND w.method='checkpoint.restore'
               AND (r.id IS NOT NULL OR ({})) AND (?1 IS NULL OR w.id=?1)",
            crate::retention::UNKNOWN_RESTORE,
        ))
        .map_err(sql_error!())?;
    let mut rows = stmt.query([id]).map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let id: String = row.get(0).map_err(sql_error!())?;
        let since = row.get(1).map_err(sql_error!())?;
        let workspace: Option<String> = row.get(2).map_err(sql_error!())?;
        let git: Option<String> = row.get(3).map_err(sql_error!())?;
        let mut pending = item(
            OwnerInboxKind::WorkNotInGit,
            format!("checkpoint.restore:{id}"),
            json!([workspace, git]).to_string(),
            now,
            since,
            "checkpoint_restore_unknown",
            None,
            Vec::new(),
        );
        pending.outcome_unknown = true;
        pending.detail = Some(match (workspace, git) {
            (Some(path), Some(dir)) => {
                pending.blocks_work = true;
                format!("Reserved checkout {path}, Git common directory {dir}")
            }
            _ => "Unscoped restore receipt. Original Workspace unknown.".to_owned(),
        });
        pending.instructions = Some(
            "Preserve checkpoint refs. Follow legacy checkpoint recovery in operations.md with the original Store and writer evidence. Do not repeat the restore.".to_owned(),
        );
        items.push(pending);
    }
    Ok(())
}
