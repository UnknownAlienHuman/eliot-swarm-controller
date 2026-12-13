//! Reusable read connections. Each call owns a fresh SQLite snapshot.
use super::*;
use std::{path::PathBuf, sync::Mutex};

pub struct ProjectionReaders {
    path: PathBuf,
    limits: core::api::HierarchyLimits,
    idle: Mutex<Vec<Store>>,
}

impl Store {
    /// Multi-query projections share a pinned read-only snapshot. Standalone
    /// callers still need a transaction of their own.
    pub(crate) fn begin_projection(&self) -> Result<Option<Transaction<'_>>> {
        self.ensure_committed_reads()?;
        self.connection
            .is_autocommit()
            .then(|| self.connection.unchecked_transaction())
            .transpose()
            .map_err(sql_error!())
    }
}

impl ProjectionReaders {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            limits: Default::default(),
            idle: Mutex::new(Vec::new()),
        }
    }

    pub fn with_hierarchy_limits(mut self, limits: core::api::HierarchyLimits) -> Self {
        self.limits = limits;
        self
    }

    pub fn read<T>(&self, project: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        let cached = self
            .idle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop();
        let store = match cached {
            Some(store) => store,
            None => {
                let mut store = Store::open_read_only(&self.path)?;
                store.set_hierarchy_limits(self.limits)?;
                store
                    .connection
                    .execute_batch("PRAGMA cache_size = -8192;")
                    .map_err(sql_error!())?;
                store.connection.set_prepared_statement_cache_capacity(128);
                store
            }
        };
        let snapshot = store
            .connection
            .unchecked_transaction()
            .map_err(sql_error!())?;
        // BEGIN DEFERRED does not pin a snapshot until the first database read.
        // Pin it before the callback can recheck an external Grant, so the
        // authorized scope and projected rows refer to the same Store state.
        let _: i64 = store
            .connection
            .query_row("SELECT EXISTS(SELECT 1 FROM agents)", [], |row| row.get(0))
            .map_err(sql_error!())?;
        // Source and workspace views repeatedly resolve the same Agent.
        // Reuse that row only inside this read transaction.
        *store.snapshot_agent.borrow_mut() = Some(SnapshotAgentCache::default());
        let result = project(&store);
        *store.snapshot_agent.borrow_mut() = None;
        // End the snapshot before returning the connection to the pool.
        // A failed rollback drops the connection rather than reusing it.
        snapshot.rollback().map_err(sql_error!(@ "ROLLBACK"))?;
        // Only the writer receives recovery probes. Retire a faulted reader
        // instead of carrying its connection-local fence into the next read.
        if store.is_write_faulted() {
            return result;
        }
        let mut idle = self
            .idle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if idle.len() < 4 {
            idle.push(store);
        }
        result
    }
}
