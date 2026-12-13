use super::*;

/// Stand cleanup and rollback checks read older Stores without migration.
/// Install the connection-local projection before enabling SQLite query_only.
pub(crate) fn prepare_offline_workspace_reader(connection: &Connection) -> Result<()> {
    if db!(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('task_attempt_custody') WHERE name='workspace_json')",
        [], |row| row.get::<_,bool>(0),
    )) {
        db!(connection.execute_batch(
            "CREATE TEMP VIEW task_custody_with_workspace AS SELECT * FROM main.task_attempt_custody;"
        ));
    }
    Ok(())
}

/// A read-only connection to a stopped daemon's Store, or `None` when the
/// file or the named table does not exist yet.
pub(crate) fn open_stopped_store_table(db_path: &Path, table: &str) -> Result<Option<Connection>> {
    if !db_path.exists() {
        return Ok(None);
    }
    let connection = Connection::open_with_flags(
        db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(sql_error!())?;
    connection
        .busy_timeout(std::time::Duration::from_secs(5))
        .map_err(sql_error!())?;
    let exists: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            [table],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    Ok(exists.then_some(connection))
}

/// SQLite failure metadata safe to retain independently of the input values.
pub struct SqliteDiagnostic {
    pub statement: &'static str,
    pub primary_code: Option<i32>,
    pub extended_code: Option<i32>,
    pub input_offset: Option<i32>,
}

type SqliteErrorObserver = fn(&Error, SqliteDiagnostic);
static SQLITE_ERROR_OBSERVER: OnceLock<SqliteErrorObserver> = OnceLock::new();

/// Install a process-local sink for Store SQLite diagnostics.
pub fn observe_sqlite_errors(observer: SqliteErrorObserver) {
    let _ = SQLITE_ERROR_OBSERVER.set(observer);
}

pub(crate) fn translate_sql_error(
    error: rusqlite::Error,
    statement: &'static str,
    report_lock_failure: bool,
) -> Error {
    let (failure, input_offset) = match &error {
        rusqlite::Error::SqliteFailure(failure, _) => (Some(failure), None),
        rusqlite::Error::SqlInputError { error, offset, .. } => (Some(error), Some(*offset)),
        _ => (None, None),
    };
    let translated = map_sql_error(&error, failure, statement);
    if (translated.code == ErrorCode::Internal
        || translated.is_persistence_failure()
        || (report_lock_failure && translated.code == ErrorCode::Busy))
        && let Some(observe) = SQLITE_ERROR_OBSERVER.get()
    {
        observe(
            &translated,
            SqliteDiagnostic {
                statement,
                primary_code: failure.map(|failure| failure.extended_code & 0xff),
                extended_code: failure.map(|failure| failure.extended_code),
                input_offset,
            },
        );
    }
    translated
}

fn map_sql_error(
    error: &rusqlite::Error,
    failure: Option<&rusqlite::ffi::Error>,
    statement: &'static str,
) -> Error {
    use rusqlite::ErrorCode as SqliteCode;

    let Some(failure) = failure else {
        return match error {
            rusqlite::Error::QueryReturnedNoRows => {
                Error::new(ErrorCode::Internal, "SQLite query returned no rows")
                    .with_where("store.sqlite.mapping")
            }
            rusqlite::Error::InvalidColumnType(index, _, kind) => Error::new(
                ErrorCode::Internal,
                format!("SQLite column {index} has unexpected type {kind}"),
            )
            .with_where("store.sqlite.mapping"),
            _ => Error::new(ErrorCode::Internal, error.to_string()),
        };
    };
    if matches!(
        error,
        rusqlite::Error::SqliteFailure(_, Some(message))
            if message == "switch_child_id_reserved"
    ) {
        return Error::new(
            ErrorCode::IdConflict,
            "mutation id is reserved by an unsettled switch",
        );
    }
    if matches!(
        failure.code,
        SqliteCode::DatabaseBusy | SqliteCode::DatabaseLocked
    ) {
        return Error::new(
            ErrorCode::Busy,
            format!("SQLite lock unavailable for Store operation: {failure} at {statement}"),
        );
    }
    // Display the extended result code and its static SQLite description.
    // The optional driver message can include SQL, trigger text or values.
    let error = Error::new(
        ErrorCode::Internal,
        format!("SQLite {failure} at {statement}"),
    );
    if matches!(
        failure.code,
        SqliteCode::DatabaseCorrupt | SqliteCode::NotADatabase
    ) || matches!(
        failure.extended_code,
        rusqlite::ffi::SQLITE_IOERR_DATA | rusqlite::ffi::SQLITE_IOERR_CORRUPTFS
    ) {
        return error
            .with_where(SQLITE_CORRUPTION)
            .with_persistence_failure();
    }
    match failure.code {
        SqliteCode::SystemIoFailure
        | SqliteCode::DiskFull
        | SqliteCode::ReadOnly
        | SqliteCode::CannotOpen
        | SqliteCode::OutOfMemory
        | SqliteCode::OperationInterrupted => error
            .with_code(ErrorCode::Unavailable)
            .with_where(core::STORE_WRITER_RECOVERING)
            .with_persistence_failure(),
        SqliteCode::ConstraintViolation => error.with_where("store.sqlite.constraint"),
        _ => error.with_where("store.sqlite.statement"),
    }
}

const SQLITE_CORRUPTION: &str = "store.sqlite.corruption";
pub(crate) const WRITER_PROBE_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
pub(crate) struct WriterRecovery {
    pub(crate) incident: Ulid,
    pub(crate) probe_at: Instant,
    pub(crate) undo_failed_seal: bool,
}

#[derive(Default)]
pub(crate) struct WriterFault {
    pub(crate) corrupt: Cell<bool>,
    pub(crate) recovery: Cell<Option<WriterRecovery>>,
}

impl WriterFault {
    fn ensure_not_corrupt(&self) -> Result<()> {
        if self.corrupt.get() {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "Store corruption fenced writes and dispatch; restore the Store before resuming",
            )
            .with_where("store.writer_fence"));
        }
        Ok(())
    }

    pub(crate) fn defer_recovery(&self) {
        if !self.corrupt.get() && self.recovery.get().is_none() {
            self.recovery.set(Some(WriterRecovery {
                incident: Ulid::generate(),
                probe_at: Instant::now() + WRITER_PROBE_INTERVAL,
                undo_failed_seal: false,
            }));
        }
    }

    pub(super) fn record(&self, error: &Error) {
        if error.failure_where.as_deref() == Some(SQLITE_CORRUPTION) {
            self.corrupt.set(true);
        } else if error.is_persistence_failure() {
            self.defer_recovery();
        }
    }
}

pub(crate) fn commit_transaction(tx: Transaction<'_>, write_faulted: &WriterFault) -> Result<()> {
    write_faulted.ensure_not_corrupt()?;
    let Err(error) = commit_sql(&tx) else {
        return Ok(());
    };
    let error = sql_error!(error, "COMMIT");
    write_faulted.record(&error);
    if !tx.is_autocommit() {
        match tx.rollback().map_err(sql_error!(@ "ROLLBACK")) {
            Ok(()) => return Err(error),
            Err(rollback) => write_faulted.record(&rollback),
        }
    }
    write_faulted.defer_recovery();
    Err(error.with_code(ErrorCode::Unknown))
}

pub(crate) fn commit_sql(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    let started = COMMIT_OBSERVATION.with(|sample| sample.get().is_some().then(Instant::now));
    let result = tx.execute_batch("COMMIT");
    if let Some(started) = started
        && result.is_ok()
    {
        let committed = Instant::now();
        COMMIT_OBSERVATION.with(|sample| sample.set(Some(Some((committed, committed - started)))));
    }
    result
}

thread_local! {
    static COMMIT_OBSERVATION: Cell<Option<Option<(Instant, Duration)>>> = const { Cell::new(None) };
}

/// Observe the successful SQL COMMIT in one synchronous Store operation.
/// Readbacks and unsuccessful commits leave the observation empty.
pub fn observe_commit<T>(operation: impl FnOnce() -> T) -> (T, Option<(Instant, Duration)>) {
    struct Restore(Option<Option<(Instant, Duration)>>);

    impl Drop for Restore {
        fn drop(&mut self) {
            COMMIT_OBSERVATION.with(|sample| sample.set(self.0));
        }
    }

    let _restore = Restore(COMMIT_OBSERVATION.with(|sample| sample.replace(Some(None))));
    let result = operation();
    (result, COMMIT_OBSERVATION.with(Cell::get).flatten())
}

/// A single SQLite connection is the Store's writer. All mutations use an
/// IMMEDIATE transaction and return events only after commit succeeds.
pub struct Store {
    pub(crate) connection: Connection,
    pub(crate) has_first_owner_message: bool,
    pub(crate) has_event_prune_coverage: bool,
    pub(crate) write_faulted: WriterFault,
    // Live applies fence overlapping cache work until their effects and
    // settlement end. Reconciliation still requires all applies to be idle.
    pub(crate) cleanup_attempts: Vec<std::sync::Weak<Vec<String>>>,
    pub(crate) initial_cleanup_discovery: cleanup::InitialCleanupDiscovery,
    pub(crate) cache_workspace: cleanup::CacheWorkspaceSlot,
    /// One exact autonomy response for this pooled connection. SQLite's
    /// connection-local data_version invalidates it; no TTL is involved.
    pub(crate) autonomy_cache: RefCell<Option<autonomy::AutonomyCache>>,
    pub(crate) fleet_summaries: RefCell<Option<fleet::FleetSummaries>>,
    pub(crate) snapshot_agent: RefCell<Option<SnapshotAgentCache>>,
    /// Persistent keyset cursor for retention command pruning: the last
    /// examined expired root `(created_at, id)`, or `None` at the oldest.
    /// Successive passes resume here instead of restarting at the oldest
    /// root, so kept roots are not revisited every pass under the Store lock.
    pub(crate) retention_commands_cursor: Option<(i64, String)>,
    pub(crate) retention_processes_cursor: Option<(i64, i64)>,
    /// Keyset cursor for bounded scans of legacy unread advisory mail.
    pub(crate) retention_attention_advisory_cursor: Option<(i64, i64)>,
    /// Opaque owner of this handle's Goal round markers. A `running` marker
    /// from another holder is a crashed round: it reads as `unknown`.
    pub(crate) goal_holder: String,
    pub(crate) hierarchy_limits: core::api::HierarchyLimits,
    pub(crate) startup_recovery: Option<capacity::StartupRecovery>,
    pub(crate) capacity_policy: Option<std::sync::Arc<capacity::PolicyLoader>>,
    pub(crate) remote_manager_policy: Option<std::sync::Arc<remote_managers::PolicyLoader>>,
    pub(crate) remote_access_grant_policy: Option<std::sync::Arc<tasks::RemoteAccessGrantLoader>>,
    /// Armed only for one synchronous remote manager mutation.
    pub(crate) delegated_task_fence: Option<tasks::DelegatedTaskFence>,
    /// Live readback watermark, including unchanged probes. This is not a
    /// durable heartbeat; committed Git views and HEAD transitions fence restart.
    pub(crate) git_observed_at: BTreeMap<String, i64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreOpenPhase {
    ConnectionOpened,
    PragmasApplied,
    Migrated,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_observer(path, |_| {}, |_, _| Ok(()))
    }

    pub fn open_read_only(path: &Path) -> Result<Self> {
        core::api::HarnessCapabilities::require_registered()?;
        #[cfg(windows)]
        let owned_path = core::verbatim_path(path);
        #[cfg(windows)]
        let path: &Path = &owned_path;
        let connection =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(sql_error!())?;
        connection
            .busy_timeout(Duration::from_secs(1))
            .map_err(sql_error!())?;
        prepare_offline_workspace_reader(&connection)?;
        connection
            .execute_batch("PRAGMA query_only = ON; BEGIN DEFERRED;")
            .map_err(sql_error!())?;
        schema::validate_read_only_schema(&connection)?;
        let cache_workspace = cleanup::cache_workspace_slot(&connection)?;
        // A read-only stand can contain an older Store, which it cannot migrate.
        let has_first_owner_message = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('agents')
                               WHERE name = 'first_owner_command')",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let has_event_prune_coverage = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'event_prune_coverage')",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        // Only the opening probes share this snapshot. Idle readers must not pin the WAL.
        connection
            .execute_batch("ROLLBACK")
            .map_err(sql_error!(@ "ROLLBACK"))?;
        Ok(Self {
            connection,
            has_first_owner_message,
            has_event_prune_coverage,
            write_faulted: WriterFault::default(),
            cleanup_attempts: Vec::new(),
            initial_cleanup_discovery: cleanup::InitialCleanupDiscovery::default(),
            cache_workspace,
            autonomy_cache: RefCell::new(None),
            fleet_summaries: RefCell::new(None),
            snapshot_agent: RefCell::new(None),
            retention_commands_cursor: None,
            retention_processes_cursor: None,
            retention_attention_advisory_cursor: None,
            goal_holder: String::new(),
            hierarchy_limits: core::api::HierarchyLimits::default(),
            startup_recovery: None,
            capacity_policy: None,
            remote_manager_policy: None,
            remote_access_grant_policy: None,
            delegated_task_fence: None,
            git_observed_at: BTreeMap::new(),
        })
    }

    pub fn open_with_observer<F>(
        path: &Path,
        mut on_phase: F,
        before_migration: impl FnOnce(&Store, i64) -> Result<()>,
    ) -> Result<Self>
    where
        F: FnMut(StoreOpenPhase),
    {
        core::api::HarnessCapabilities::require_registered()?;
        #[cfg(windows)]
        let owned_path = core::verbatim_path(path);
        #[cfg(windows)]
        let path: &Path = &owned_path;
        #[cfg(unix)]
        if path != Path::new(":memory:") {
            // Create the database file current-user-only (0600). SQLite's
            // `-wal`/`-shm`/`-journal` siblings inherit the database file's
            // permissions, unadulterated by the umask (see `os_unix.c`: "We
            // want those files to have *exactly* the same permissions as
            // their original database, unadulterated by the umask.",
            // https://sqlite.org/src/artifact?ci=trunk&filename=src/os_unix.c);
            // no process-wide umask is needed. Windows keeps its ACL checks.
            // The `:memory:` sentinel is not a filesystem path: bypass
            // pre-creation so no literal file is created.
            use std::os::unix::fs::OpenOptionsExt;
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
            {
                Ok(file) => drop(file),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(Error::new(
                        ErrorCode::PlatformIo,
                        format!("create private Store database: {error}"),
                    ));
                }
            }
        }
        let connection = Connection::open(path).map_err(sql_error!())?;
        connection
            .busy_timeout(Duration::from_secs(5))
            .map_err(sql_error!())?;
        on_phase(StoreOpenPhase::ConnectionOpened);
        let has_schema: bool = connection
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM sqlite_schema
                    WHERE type IN ('table', 'index') AND name NOT LIKE 'sqlite_%'
                 )",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if !has_schema {
            // Set this before migrations create the first table. Existing
            // databases keep their current mode until an owner opts into the
            // startup VACUUM path; retention still reuses their freed pages.
            connection
                .execute_batch("PRAGMA auto_vacuum=INCREMENTAL;")
                .map_err(sql_error!())?;
        }
        let mode: String = connection
            .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
            .map_err(sql_error!())?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(Error::new(
                ErrorCode::Unavailable,
                format!("Store requires WAL, but SQLite returned journal_mode={mode}"),
            ));
        }
        connection
            .execute_batch(
                "PRAGMA synchronous=FULL;
                 PRAGMA foreign_keys=ON;
                 PRAGMA journal_size_limit=67108864;",
            )
            .map_err(sql_error!())?;
        on_phase(StoreOpenPhase::PragmasApplied);
        let cache_workspace = cleanup::cache_workspace_slot(&connection)?;

        let mut store = Self {
            connection,
            has_first_owner_message: true,
            has_event_prune_coverage: true,
            write_faulted: WriterFault::default(),
            cleanup_attempts: Vec::new(),
            initial_cleanup_discovery: cleanup::InitialCleanupDiscovery::default(),
            cache_workspace,
            autonomy_cache: RefCell::new(None),
            fleet_summaries: RefCell::new(None),
            snapshot_agent: RefCell::new(None),
            retention_commands_cursor: None,
            retention_processes_cursor: None,
            retention_attention_advisory_cursor: None,
            git_observed_at: BTreeMap::new(),
            goal_holder: Ulid::generate().to_string(),
            hierarchy_limits: core::api::HierarchyLimits::default(),
            startup_recovery: None,
            capacity_policy: None,
            remote_manager_policy: None,
            remote_access_grant_policy: None,
            delegated_task_fence: None,
        };
        store.migrate(before_migration)?;
        // The project-only index orders peers by rowid for FIFO head reads.
        // The older (project, id) index orders by caller-supplied ID instead.
        store
            .connection
            .execute_batch(
                "CREATE INDEX IF NOT EXISTS launch_intents_fifo ON launch_intents(project);
             CREATE INDEX IF NOT EXISTS pending_var_writes ON writes(method)
                 WHERE method='var.set.pending';
             CREATE INDEX IF NOT EXISTS commands_noncanonical_id ON commands(upper(id))
                 WHERE length(id)=26 AND id<>upper(id);
             CREATE INDEX IF NOT EXISTS writes_noncanonical_id ON writes(upper(id))
                 WHERE length(id)=26 AND id<>upper(id);
             CREATE INDEX IF NOT EXISTS task_admissions_noncanonical_id
                 ON task_admissions(upper(id)) WHERE length(id)=26 AND id<>upper(id);
             CREATE INDEX IF NOT EXISTS completion_digests_noncanonical_id
                 ON completion_digests(upper(id)) WHERE length(id)=26 AND id<>upper(id);",
            )
            .map_err(sql_error!())?;
        store.bind_custody_namespace(path)?;
        workspace::reconcile_checkpoint_restores(&mut store)?;
        on_phase(StoreOpenPhase::Migrated);
        Ok(store)
    }

    /// Install the owner `[daemon.limits]` fanout bounds loaded once at daemon
    /// startup. Until then (and in tests) the coordination-contract defaults
    /// apply. Limits gate launch/selector/re-parent admission, never reads.
    pub fn set_hierarchy_limits(&mut self, limits: core::api::HierarchyLimits) -> Result<()> {
        limits.validate()?;
        self.hierarchy_limits = limits;
        Ok(())
    }

    pub(crate) fn ensure_writer_healthy(&self) -> Result<()> {
        self.write_faulted.ensure_not_corrupt()?;
        if self.write_faulted.recovery.get().is_some() || !self.connection.is_autocommit() {
            self.write_faulted.defer_recovery();
            return Err(Error::new(
                ErrorCode::Unavailable,
                "Store writer recovery is pending; retry with the original operation ID",
            )
            .with_where(core::STORE_WRITER_RECOVERING));
        }
        Ok(())
    }

    pub(crate) fn fault_on_persistence_error<T>(&self, result: &Result<T>) {
        if let Err(error) = result {
            self.write_faulted.record(error);
            if !self.connection.is_autocommit() {
                self.write_faulted.defer_recovery();
            }
        }
    }

    /// Whether corruption or pending recovery currently prevents writes and dispatch.
    pub fn is_write_faulted(&self) -> bool {
        self.write_faulted.corrupt.get() || self.write_faulted.recovery.get().is_some()
    }

    /// Connection-local revision for derived projections. Callers compare
    /// stamps from the same writer before and after reading a snapshot.
    pub fn projection_revision(&self) -> Result<(i64, u64)> {
        self.ensure_committed_reads()?;
        autonomy::revision(&self.connection)
    }

    /// A read-only connection can pin a committed snapshot. A writer outside
    /// autocommit could still observe transaction-local rows after a failure.
    pub fn ensure_committed_reads(&self) -> Result<()> {
        if !self.connection.is_autocommit() && !db!(self.connection.is_readonly("main")) {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "Store transaction state is uncertain; retained commands cannot be read",
            ));
        }
        Ok(())
    }

    /// Install the daemon-owned policy reader. The Store calls it only for a
    /// fresh start, while holding the same writer transaction that reserves it.
    pub fn set_capacity_policy(
        &mut self,
        load: impl Fn() -> Result<core::api::ScopeLimits> + Send + Sync + 'static,
    ) {
        self.capacity_policy = Some(std::sync::Arc::new(load));
    }
}
