//! The single SQLite writer and the committed reader pool.
use crate::{
    common::now_ms,
    rpc_latency::{StoreWait, WriterHolds, WriterSite, current_method},
};
use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::sync::LockExt;
use eliot_store::Store;
use std::{
    cell::OnceCell,
    collections::BTreeMap,
    panic::Location,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Mutex as AsyncMutex, MutexGuard, Notify, TryLockError};

pub(crate) mod command_submissions;
pub(crate) type StoreHandle = Arc<StoreLock>;

mod user_events;
pub(crate) use user_events::UserEventDispatchContext;

// Re-read the caller's Grant after any route work. This loader
// exists only in the authenticated RPC task and never reaches the Store.
tokio::task_local! {
    pub(crate) static REMOTE_GRANT: Box<dyn Fn() -> Result<(eliot_core::RemoteIdentity, eliot_core::RemoteAccessGrant)> + Send + Sync>;
}

struct GrantSnapshot<'a> {
    _publication: tokio::sync::RwLockReadGuard<'a, ()>,
    grant: Result<(
        eliot_core::RemoteIdentity,
        Arc<eliot_core::RemoteAccessGrant>,
    )>,
}

pub(crate) struct StoreLock {
    writer: AsyncMutex<Store>,
    /// Held while ordinary work waits for the writer: a control then finds
    /// at most one ordinary write ahead of it.
    ordinary: AsyncMutex<()>,
    mode_fence: tokio::sync::RwLock<()>,
    /// File publication excludes changes to project use and policy-dependent
    /// admission only. Always acquire before queueing for the SQL writer.
    pub(crate) settings: tokio::sync::RwLock<()>,
    readers: Arc<eliot_store::ProjectionReaders>,
    last_write_faulted: AtomicBool,
    released: Notify,
    active: Mutex<Option<(Instant, WriterSite)>>,
    pub(crate) holds: Mutex<BTreeMap<WriterSite, WriterHolds>>,
    pub(crate) log_holds: bool,
    user_events: user_events::UserEventQueue,
}

type ManagerPolicy = Arc<Result<Vec<eliot_core::RemoteManagerGrant>>>;

/// Holds the admission fences and one committed snapshot until the next write.
pub(crate) struct StoreAdmission<'a> {
    store: &'a StoreLock,
    snapshot: OnceCell<Result<eliot_store::Projection<'a>>>,
    remote: Option<GrantSnapshot<'a>>,
    managers: Option<ManagerPolicy>,
    // Ordinary admissions share this fence. Only shutdown changes mode.
    _mode: Option<tokio::sync::RwLockReadGuard<'a, ()>>,
    wait: WriterWait,
}

#[derive(Clone, Copy)]
enum WriterWait {
    Ordinary,
    Control,
}

impl StoreAdmission<'_> {
    pub(crate) fn read(&self) -> Result<&Store> {
        self.snapshot
            .get_or_init(|| self.store.readers.snapshot())
            .as_deref()
            .map_err(Clone::clone)
    }

    pub(crate) fn is_write_faulted(&self) -> bool {
        self.store.last_write_faulted()
    }

    #[track_caller]
    pub(crate) fn write<T>(
        &mut self,
        apply: impl FnOnce(&mut Store, i64) -> Result<T>,
    ) -> Result<T> {
        self.snapshot.take();
        self.store.write_on(self.wait, |writer, now| {
            if matches!(self.wait, WriterWait::Control) {
                command_submissions::check_binding(writer)?;
            }
            writer.set_remote_manager_policy(self.managers.clone());
            apply(writer, now)
        })
    }

    #[track_caller]
    pub(crate) fn authorized<T>(
        &mut self,
        caller: &AdmissionCaller,
        commit: impl FnOnce(&mut Store, &str) -> Result<T>,
    ) -> Result<T> {
        let (caller, rev) = match caller {
            AdmissionCaller::Local(name) => return self.write(|store, _| commit(store, name)),
            AdmissionCaller::ProjectManager(actor) => {
                return self.write(|store, _| store.as_project_task_manager(actor, commit));
            }
            AdmissionCaller::Remote {
                call,
                grant_revision,
            } => (call, *grant_revision),
        };
        let grant = self
            .remote
            .as_ref()
            .ok_or_else(eliot_core::remote_scope_refusal)?;
        let (identity, current) = grant.grant.as_ref().map_err(Clone::clone)?;
        if identity != &caller.identity {
            return Err(eliot_core::remote_scope_refusal());
        }
        let current = Arc::clone(current);
        self.write(|store, _| store.as_remote_manager(caller, rev, current, commit))
    }
}

pub(crate) enum AdmissionCaller {
    Local(String),
    ProjectManager(String),
    Remote {
        call: Box<eliot_core::RemoteCallContext>,
        grant_revision: u64,
    },
}

struct WriterLease<'a> {
    guard: Option<MutexGuard<'a, Store>>,
    store: &'a StoreLock,
    site: &'static Location<'static>,
    acquired: Instant,
    method: &'static str,
}

impl Drop for WriterLease<'_> {
    fn drop(&mut self) {
        // A prepared legacy manager policy belongs to this admission only.
        let mut guard = self.guard.take().expect("live writer");
        guard.set_remote_manager_policy(None);
        self.store
            .last_write_faulted
            .store(guard.is_write_faulted(), Ordering::Release);
        let hold = self.acquired.elapsed();
        // Keep aggregation and logging outside the writer.
        *self.store.active.lock_recover() = None;
        drop(guard);
        self.store.released.notify_waiters();
        self.store.record_hold(self.method, self.site, hold);
    }
}

impl StoreLock {
    /// Only the synchronous closure runs under the writer. Sample time after queuing.
    #[track_caller]
    pub(crate) fn write<T>(&self, apply: impl FnOnce(&mut Store, i64) -> Result<T>) -> Result<T> {
        self.write_on(WriterWait::Ordinary, apply)
    }

    #[track_caller]
    fn write_on<T>(
        &self,
        lane: WriterWait,
        apply: impl FnOnce(&mut Store, i64) -> Result<T>,
    ) -> Result<T> {
        let wait = StoreWait::start();
        let raw = self
            .writer
            .try_lock()
            .ok()
            .or_else(|| self.queue_writer(lane))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Busy,
                    "Store writer is busy; retry with the original operation ID",
                )
            })?;
        drop(wait);
        let mut lease = self.guard(raw, Location::caller(), std::any::type_name_of_val(&apply));
        apply(lease.guard.as_deref_mut().expect("live writer"), now_ms())
    }

    pub(crate) fn new(store: Store, readers: eliot_store::ProjectionReaders) -> Self {
        Self {
            settings: tokio::sync::RwLock::new(()),
            readers: Arc::new(readers),
            last_write_faulted: AtomicBool::new(store.is_write_faulted()),
            writer: AsyncMutex::new(store),
            ordinary: AsyncMutex::new(()),
            mode_fence: tokio::sync::RwLock::new(()),
            released: Notify::new(),
            active: Mutex::default(),
            holds: Mutex::default(),
            log_holds: std::env::var_os("SWARM_STORE_HOLD_TIMING").is_some_and(|v| v == "1"),
            user_events: user_events::UserEventQueue::default(),
        }
    }

    pub(crate) fn readers(&self) -> &Arc<eliot_store::ProjectionReaders> {
        &self.readers
    }

    /// A borrowed projection cannot outlive its SQLite snapshot. Hand the
    /// worker back to Tokio for its duration on the daemon's thread pool.
    pub(crate) fn read<T>(&self, read: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        let project = || self.readers.read(read);
        if tokio::runtime::Handle::try_current().is_ok_and(|handle| {
            handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
        }) {
            tokio::task::block_in_place(project)
        } else {
            project()
        }
    }

    /// These recovery reads must not dispatch work while the writer is faulted.
    pub(crate) fn checked_read<T>(&self, read: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        if self.last_write_faulted() {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "Store writer recovery is pending; retry with the original operation ID",
            )
            .with_where(eliot_core::STORE_WRITER_RECOVERING));
        }
        self.read(read)
    }

    pub(crate) fn stalled_writer(&self) -> Option<(Instant, WriterSite)> {
        (*self.active.lock_recover())
            .filter(|(start, _)| start.elapsed() >= Duration::from_secs(60))
    }

    pub(crate) fn last_write_faulted(&self) -> bool {
        self.last_write_faulted.load(Ordering::Acquire) || self.stalled_writer().is_some()
    }

    fn guard<'a>(
        &'a self,
        guard: MutexGuard<'a, Store>,
        site: &'static Location<'static>,
        operation: &'static str,
    ) -> WriterLease<'a> {
        let acquired = Instant::now();
        let method = current_method();
        *self.active.lock_recover() = Some((acquired, (method.unwrap_or(operation), site)));
        WriterLease {
            guard: Some(guard),
            store: self,
            site,
            acquired,
            method: method.unwrap_or("background"),
        }
    }

    async fn prepare_remote(&self) -> Option<GrantSnapshot<'_>> {
        REMOTE_GRANT.try_with(|_| ()).ok()?;
        let publication = self.settings.read().await;
        let grant =
            REMOTE_GRANT.with(|load| load().map(|(identity, grant)| (identity, Arc::new(grant))));
        Some(GrantSnapshot {
            _publication: publication,
            grant,
        })
    }

    /// A project move also excludes admissions that do not consult the
    /// settings file (notably direct Task creation). Never queue for
    /// this fence while holding settings publication or the SQL writer.
    pub(crate) fn fence_project_move(&self) -> Result<tokio::sync::RwLockWriteGuard<'_, ()>> {
        self.mode_fence.try_write().map_err(|_| {
            Error::new(
                ErrorCode::Busy,
                "admission in progress; retry the project move",
            )
        })
    }

    pub(crate) async fn admission(&self) -> StoreAdmission<'_> {
        self.admission_with_managers(None).await
    }

    pub(crate) async fn admission_with_managers(
        &self,
        managers: Option<Result<Vec<eliot_core::RemoteManagerGrant>>>,
    ) -> StoreAdmission<'_> {
        let remote = self.prepare_remote().await;
        let wait = StoreWait::start();
        let mut admission = self.group_admission().await;
        drop(wait);
        admission.remote = remote;
        admission.managers = managers.map(Arc::new);
        admission
    }

    pub(crate) async fn control_admission(&self) -> StoreAdmission<'_> {
        let remote = self.prepare_remote().await;
        let mut admission = self.control_record().await;
        admission.remote = remote;
        admission.wait = WriterWait::Control;
        admission
    }

    pub(crate) async fn control_record(&self) -> StoreAdmission<'_> {
        self.preparation(Some(self.mode_fence.read().await))
    }

    async fn group_admission(&self) -> StoreAdmission<'_> {
        let mode = self.mode_fence.read().await;
        // Collect ready commands after the in-flight writer releases.
        let released = self.released.notified();
        if self.probe().is_err() {
            released.await;
        }
        self.preparation(Some(mode))
    }

    fn preparation<'a>(
        &'a self,
        mode: Option<tokio::sync::RwLockReadGuard<'a, ()>>,
    ) -> StoreAdmission<'a> {
        StoreAdmission {
            store: self,
            snapshot: OnceCell::new(),
            remote: None,
            managers: None,
            _mode: mode,
            wait: WriterWait::Ordinary,
        }
    }

    /// Only the FIFO fast-path selection is nonblocking. The probe drops
    /// the writer before preflight, so a competing write can still win.
    pub(crate) fn try_admission(&self) -> std::result::Result<StoreAdmission<'_>, TryLockError> {
        let mode = self.mode_fence.try_read()?;
        self.probe()?;
        Ok(self.preparation(Some(mode)))
    }

    pub(crate) async fn mode_change(
        &self,
    ) -> (StoreAdmission<'_>, tokio::sync::RwLockWriteGuard<'_, ()>) {
        let mode = self.mode_fence.write().await;
        loop {
            let released = self.released.notified();
            if self.probe().is_ok() {
                break;
            }
            released.await;
            if let Some(guard) = self.queue_writer(WriterWait::Ordinary) {
                drop(guard);
                self.released.notify_waiters();
                break;
            }
        }
        (self.preparation(None), mode)
    }

    // Queue only synchronous work. A suspended future in a stream may
    // need its driver to finish another statement before polling again;
    // handing it the mutex on wake would deadlock that driver.
    fn queue_writer(&self, wait: WriterWait) -> Option<MutexGuard<'_, Store>> {
        let lock = || {
            let _turn =
                (!matches!(wait, WriterWait::Control)).then(|| self.ordinary.blocking_lock());
            self.writer.blocking_lock()
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                Some(tokio::task::block_in_place(lock))
            }
            Err(_) => Some(lock()),
            _ => None,
        }
    }

    fn probe(&self) -> std::result::Result<(), TryLockError> {
        drop(self.writer.try_lock()?);
        self.released.notify_waiters();
        Ok(())
    }
}
