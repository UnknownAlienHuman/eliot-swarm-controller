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
        let store = self.checkout()?;
        let result = Self::project(&store, project);
        if result.is_ok() && !store.is_write_faulted() {
            self.recycle(store);
        }
        result
    }

    pub fn discover_command_retention(
        &self,
        cursor: Option<(i64, String)>,
        days: i64,
        now: i64,
    ) -> Result<CommandRetention> {
        let store = self.checkout()?;
        let version = retention::projection_version(&store.connection)?;
        let mut plan = Self::project(&store, |reader| {
            reader.discover_command_retention(cursor, days, now)
        })?;
        if let Some(store) = plan.finish_discovery(store, version)? {
            self.recycle(store);
        }
        Ok(plan)
    }

    fn checkout(&self) -> Result<Store> {
        let cached = self
            .idle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop();
        Ok(match cached {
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
        })
    }

    fn project<T>(store: &Store, project: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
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
        let result = project(store);
        *store.snapshot_agent.borrow_mut() = None;
        // End the snapshot before returning the connection to the pool.
        // A failed rollback drops the connection rather than reusing it.
        snapshot.rollback().map_err(sql_error!(@ "ROLLBACK"))?;
        result
    }

    fn recycle(&self, store: Store) {
        let mut idle = self
            .idle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if idle.len() < 4 {
            idle.push(store);
        }
    }
}
