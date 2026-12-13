//! In-memory reservations shared by the Store writer and cleanup workers.
use super::*;
use std::sync::{Mutex, Weak};

// The sole writer checks every overlapping checkout. Blocking workers own
// their tokens through the last file handle, including after cancellation.
pub(crate) type CacheWorkspaceSlot = Arc<Mutex<Vec<Weak<String>>>>;

pub(crate) fn cache_workspace_slot(connection: &Connection) -> Result<CacheWorkspaceSlot> {
    let slot: CacheWorkspaceSlot = Arc::default();
    let read_slot = Arc::clone(&slot);
    connection
        .create_scalar_function(
            "swarm_cache_workspace_busy",
            1,
            rusqlite::functions::FunctionFlags::SQLITE_DIRECTONLY,
            move |args| {
                let path = args.get::<String>(0)?;
                if !Path::new(&path).is_absolute() {
                    return Ok(false);
                }
                let live = read_slot
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .iter()
                    .filter_map(Weak::upgrade)
                    .any(|root| workspace::workspace_paths_overlap(&root, &path));
                Ok(live)
            },
        )
        .map_err(sql_error!())?;
    Ok(slot)
}

pub(crate) fn require_workspace_unreserved(
    connection: &Connection,
    path: &str,
    common_dir: Option<&str>,
) -> Result<()> {
    if let Some(id) = workspace::restore_reservation(connection, Some(path), common_dir)? {
        return Err(Error::new(
            ErrorCode::Busy,
            format!("legacy checkpoint restore {id} is unresolved; inspect the Owner inbox"),
        ));
    }
    let busy: bool = connection
        .query_row("SELECT swarm_cache_workspace_busy(?1)", [path], |row| {
            row.get(0)
        })
        .map_err(sql_error!())?;
    if busy {
        return Err(Error::new(
            ErrorCode::Busy,
            "worktree cache cleanup is in progress",
        ));
    }
    Ok(())
}

impl Store {
    /// Called under the Store lock after rechecking the exact workspace custody.
    pub fn reserve_worktree_cache(
        &self,
        path: &str,
        scope: &core::ExecutionScope,
        expected_identity: &str,
    ) -> Result<Option<Arc<String>>> {
        self.ensure_writer_healthy()?;
        if expected_identity.trim().is_empty()
            || self.worktree_cache_identity(scope, path)?.as_deref() != Some(expected_identity)
        {
            return Ok(None);
        }
        self.reserve_cache_workspace(path)
    }

    pub fn reserve_worktree_scratch(
        &self,
        workspace: &core::WorkspacePreparation,
        expected: &WorktreeScratchBinding,
    ) -> Result<Option<Arc<String>>> {
        self.ensure_writer_healthy()?;
        if self.worktree_scratch_binding(workspace)?.as_ref() != Some(expected) {
            return Ok(None);
        }
        self.reserve_cache_workspace(&workspace.worktree_path)
    }

    fn reserve_cache_workspace(&self, path: &str) -> Result<Option<Arc<String>>> {
        if workspace::restore_reservation(&self.connection, Some(path), None)?.is_some() {
            return Ok(None);
        }
        if self
            .cleanup_attempts
            .iter()
            .filter_map(Weak::upgrade)
            .any(|paths| {
                // Native session readers can depend on an implicit checkout.
                paths.iter().any(|root| {
                    !Path::new(root).is_absolute() || workspace::workspace_paths_overlap(root, path)
                })
            })
        {
            return Ok(None);
        }
        let mut slot = self
            .cache_workspace
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        slot.retain(|token| token.strong_count() != 0);
        if slot
            .iter()
            .filter_map(Weak::upgrade)
            .any(|root| workspace::workspace_paths_overlap(&root, path))
        {
            return Ok(None);
        }
        let token = Arc::new(path.to_owned());
        slot.push(Arc::downgrade(&token));
        Ok(Some(token))
    }
}
