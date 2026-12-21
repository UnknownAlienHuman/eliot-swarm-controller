//! Reusable read connections. Each call owns a fresh SQLite snapshot.
use super::*;
use std::{path::PathBuf, sync::Mutex};

pub struct ProjectionReaders {
    path: PathBuf,
    limits: core::api::HierarchyLimits,
    idle: Mutex<Vec<Store>>,
    routing: std::sync::Arc<settings::TaskRouting>,
}

/// One pinned, read-only SQLite connection. This is never the Store writer.
/// A multi-query caller can use early returns without leaving the WAL pinned.
pub struct Projection<'a> {
    pool: &'a ProjectionReaders,
    reader: Option<Store>,
    _local: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl std::ops::Deref for Projection<'_> {
    type Target = Store;
    fn deref(&self) -> &Store {
        self.reader.as_ref().expect("live projection")
    }
}

impl Projection<'_> {
    /// The SQLite progress handler requires mutable connection access. Keep
    /// it local to a read-only checkout, never the live writer.
    pub fn cleanup_manual_inventory(
        mut self,
        principal: &str,
        request: &core::api::CleanupPlanRequest,
        page: &core::api::PlanContinuation,
        limit: usize,
        deadline: std::time::Instant,
    ) -> Result<CleanupInventoryPage> {
        let result = self
            .reader
            .as_mut()
            .expect("live projection")
            .cleanup_manual_inventory(principal, request, page, limit, deadline);
        if result.is_err() {
            // The handler may have failed to detach. Discard this checkout.
            self.reader.take();
        } else {
            self.release()?;
        }
        result
    }

    fn release(&mut self) -> Result<()> {
        if let Some(reader) = self.reader.take() {
            *reader.snapshot_agent.borrow_mut() = None;
            reader
                .connection
                .execute_batch("ROLLBACK")
                .map_err(sql_error!(@ "ROLLBACK"))?;
            self.pool.recycle(reader);
        }
        Ok(())
    }
}

impl Drop for Projection<'_> {
    fn drop(&mut self) {
        // Failed rollback discards the connection, including on early return.
        let _ = self.release();
    }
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
            routing: Default::default(),
        }
    }

    pub fn bind_task_routing(
        &self,
        writer: &Store,
        routing: Result<core::RoutingConfig>,
    ) -> Result<()> {
        self.publish_task_routing(settings::settings_revision(&writer.connection)?, routing);
        self.routing.bind(&writer.connection)
    }

    pub fn publish_task_routing(&self, revision: i64, routing: Result<core::RoutingConfig>) {
        self.routing
            .publish(self.routing.reserve(), revision, routing);
    }

    pub fn refresh_task_routing(&self) -> Result<()> {
        let ticket = self.routing.reserve();
        let revision =
            self.with_reader(|reader| settings::settings_revision(&reader.connection))?;
        if revision >= 0 {
            let routing = settings::read_task_routing(&self.path);
            self.routing.publish(ticket, revision, routing);
        }
        Ok(())
    }

    #[track_caller]
    pub fn read_with_task_routing<T>(
        &self,
        project: impl FnOnce(&Store) -> Result<T>,
    ) -> Result<T> {
        self.refresh_task_routing()?;
        self.read_classified(ReaderFamily::for_callsite(std::panic::Location::caller().file()), project)
    }

    pub fn with_hierarchy_limits(mut self, limits: core::api::HierarchyLimits) -> Self {
        self.limits = limits;
        self
    }

    #[track_caller]
    pub fn read<T>(&self, project: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        self.read_classified(ReaderFamily::for_callsite(std::panic::Location::caller().file()), project)
    }

    pub fn read_classified<T>(
        &self, family: ReaderFamily, project: impl FnOnce(&Store) -> Result<T>,
    ) -> Result<T> {
        use crate::reader_family_stage::{pager, record};
        let started = std::time::Instant::now();
        let mut reused = None;
        let mut counters = None;
        let result = (|| {
            let (mut snapshot, from_pool, before) = self.snapshot_measured(true)?;
            reused = Some(from_pool);
            let result = project(&snapshot);
            counters = before.zip(pager(&snapshot.connection));
            snapshot.release()?;
            result
        })();
        record(family, started.elapsed().as_micros() as u64, reused, result.is_err(), counters);
        result
    }

    pub fn snapshot(&self) -> Result<Projection<'_>> {
        self.snapshot_measured(false).map(|(projection, _, _)| projection)
    }

    fn snapshot_measured(&self, measure: bool) -> Result<(Projection<'_>, bool, Option<(u64, u64)>)> {
        let (reader, reused) = self.checkout()?;
        let pager = measure.then(|| crate::reader_family_stage::pager(&reader.connection)).flatten();
        // Pin before checking an external Grant. BEGIN DEFERRED alone does
        // not establish the database version the projection will observe.
        reader
            .connection
            .execute_batch("BEGIN DEFERRED")
            .map_err(sql_error!())?;
        let _: i64 = reader
            .connection
            .query_row("SELECT EXISTS(SELECT 1 FROM agents)", [], |row| row.get(0))
            .map_err(sql_error!())?;
        *reader.snapshot_agent.borrow_mut() = Some(SnapshotAgentCache::default());
        Ok((Projection {
            pool: self,
            reader: Some(reader),
            _local: std::marker::PhantomData,
        }, reused, pager))
    }

    /// Only for projections that open their own read transaction. Never
    /// return a connection with a pending transaction to the idle pool.
    #[track_caller]
    pub fn with_reader<T>(&self, project: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        use crate::reader_family_stage::{pager, record};
        let family = ReaderFamily::for_callsite(std::panic::Location::caller().file());
        let started = std::time::Instant::now();
        let mut reused = None;
        let mut counters = None;
        let result = (|| {
            let (reader, from_pool) = self.checkout()?;
            reused = Some(from_pool);
            let before = pager(&reader.connection);
            let result = project(&reader);
            counters = before.zip(pager(&reader.connection));
            self.recycle(reader);
            result
        })();
        record(family, started.elapsed().as_micros() as u64, reused, result.is_err(), counters);
        result
    }

    fn checkout(&self) -> Result<(Store, bool)> {
        let cached = self
            .idle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop();
        let reused = cached.is_some();
        let store = match cached {
            Some(store) => store,
            None => {
                let mut store = Store::open_read_only(&self.path)?;
                self.routing.bind(&store.connection)?;
                store.set_hierarchy_limits(self.limits)?;
                store
                    .connection
                    .execute_batch("PRAGMA cache_size = -8192;")
                    .map_err(sql_error!())?;
                store.connection.set_prepared_statement_cache_capacity(128);
                store
            }
        };
        Ok((store, reused))
    }

    fn recycle(&self, store: Store) {
        // Only the writer receives recovery probes. Retire a faulted reader
        // instead of carrying its connection-local fence into the next read.
        if !store.connection.is_autocommit() || store.is_write_faulted() {
            return;
        }
        let mut idle = self
            .idle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if idle.len() < 4 {
            idle.push(store);
        }
    }
}
