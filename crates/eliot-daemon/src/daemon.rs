mod maintenance_worker;
mod project_operations;
mod restart_recovery;
mod workers;

use crate::{
    bus::Bus,
    common::now_ms,
    logging,
    platform::{DataDir, IpcListener, IpcStream, data_dir::DaemonLock},
    router::{Router, WorkerReporter},
};
use eliot_client::{
    MAX_RPC_FRAME_BYTES,
    data_dir::{AGENT_MCP_PORT_FILE, retained_agent_mcp_port},
};
use eliot_core::ErrorCode;
use eliot_core::rpc::{RpcError, RpcRequest, RpcResponse};
use eliot_core::{
    Error, FailureOrigin, MAX_STDERR_DIAGNOSTIC_BYTES, Result, SecretPolicy,
    bound_stderr_diagnostics,
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs,
    future::Future,
    num::NonZeroU16,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{Mutex, watch},
    task::{JoinHandle, JoinSet},
    time::{Instant, sleep_until, timeout, timeout_at},
};
use tokio_util::codec::{Framed, LinesCodec, LinesCodecError};
use tokio_util::sync::CancellationToken;

const MANAGED_ACL_DIRECTORIES: [&str; 3] = ["logs", "plugins", "worktrees"];
const MONITOR_SHUTDOWN_GRACE: Duration = Duration::from_secs(20);

#[derive(Serialize, Deserialize)]
struct HandleTiming {
    handle_ns: u64,
}

fn nanos(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

const ACCEPT_FAILURE_LIMIT: u32 = 20;
const REQUEST_READ_TIMEOUT: Duration = Duration::from_secs(35);
/// Bound for one server-side response write. A peer that stops reading must
/// not hold its connection task past this deadline: the task ends and finishes
/// response bookkeeping while the committed result stays readable by retry.
const RESPONSE_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Disk-space estimate reported immediately before a Store VACUUM rewrite.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StoreCompactionSpaceEstimate {
    pub main_database_bytes: u64,
    pub wal_bytes: u64,
    pub database_and_wal_bytes: u64,
    pub estimated_required_bytes: u64,
    pub available_bytes: u64,
}

/// Result of explicit offline or opt-in startup Store compaction.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct StoreCompactionOutcome {
    pub estimate: Option<StoreCompactionSpaceEstimate>,
    pub converted: bool,
    pub pages_reclaimed: u64,
    pub freelist_pages: u64,
}

/// Refuse offline Store operations from an inherited managed context.
pub fn require_local_store_owner(operation: &str) -> Result<()> {
    if eliot_client::inherited_non_owner_context() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            format!("offline Store {operation} requires the local Owner"),
        ));
    }
    Ok(())
}

/// Compact an existing private Store while holding its normal DataDir lock.
/// The callback reports the shared disk-space preflight before SQLite can run
/// VACUUM. This local path never starts or contacts a daemon.
pub fn compact_store_offline(
    path: &Path,
    before_vacuum: impl FnMut(&StoreCompactionSpaceEstimate),
) -> Result<StoreCompactionOutcome> {
    require_local_store_owner("compaction")?;
    let data_dir = DataDir::open_existing(path)?;
    let _daemon_lock = data_dir.acquire_offline_daemon_lock()?;
    let store_path = data_dir.path().join("eliot.db");
    crate::platform::data_dir::validate_store_files(data_dir.path())?;
    let metadata = fs::symlink_metadata(&store_path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            Error::new(ErrorCode::Unavailable, "store database does not exist")
        } else {
            Error::new(
                ErrorCode::PlatformIo,
                format!("cannot inspect store database: {error}"),
            )
        }
    })?;
    if !metadata.file_type().is_file() || crate::platform::is_reparse_point(&metadata) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "store database path is not a regular file",
        ));
    }
    let mut store = eliot_store::Store::open(&store_path)?;
    compact_store_with_preflight(&mut store, data_dir.path(), &store_path, before_vacuum)
}

fn compact_store_with_preflight(
    store: &mut eliot_store::Store,
    data_dir: &Path,
    store_path: &Path,
    mut before_vacuum: impl FnMut(&StoreCompactionSpaceEstimate),
) -> Result<StoreCompactionOutcome> {
    let estimate = match store.retention_space_status()?.auto_vacuum_mode {
        2 => None,
        _ => {
            let main_database_bytes = fs::metadata(store_path)
                .map_err(|error| {
                    Error::new(
                        ErrorCode::PlatformIo,
                        format!("cannot inspect Store size before compaction: {error}"),
                    )
                })?
                .len();
            let mut wal_name = store_path.as_os_str().to_os_string();
            wal_name.push("-wal");
            let wal_path = PathBuf::from(wal_name);
            let wal_bytes = match fs::metadata(&wal_path) {
                Ok(metadata) => metadata.len(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
                Err(error) => {
                    return Err(Error::new(
                        ErrorCode::PlatformIo,
                        format!("cannot inspect Store WAL before compaction: {error}"),
                    ));
                }
            };
            let database_and_wal_bytes =
                main_database_bytes.checked_add(wal_bytes).ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "Store file size estimate overflowed")
                })?;
            let estimated_required_bytes =
                database_and_wal_bytes.checked_mul(2).ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "Store compaction estimate overflowed")
                })?;
            let available_bytes = crate::platform::available_disk_space(data_dir)?;
            Some(StoreCompactionSpaceEstimate {
                main_database_bytes,
                wal_bytes,
                database_and_wal_bytes,
                estimated_required_bytes,
                available_bytes,
            })
        }
    };
    if let Some(estimate) = &estimate {
        before_vacuum(estimate);
        if estimate.available_bytes < estimate.estimated_required_bytes {
            return Err(Error::new(
                ErrorCode::InsufficientDiskSpace,
                format!(
                    "Store compaction estimates {} bytes required, but only {} bytes are available",
                    estimate.estimated_required_bytes, estimate.available_bytes
                ),
            ));
        }
    }
    let report = store.compact_to_incremental()?;
    Ok(StoreCompactionOutcome {
        estimate,
        converted: report.converted,
        pages_reclaimed: report
            .pages_before
            .saturating_sub(report.pages_after)
            .max(0) as u64,
        freelist_pages: report.freelist_pages.max(0) as u64,
    })
}

/// Open the private local daemon, recover durable state without replaying any
/// external effects, and serve concurrent local RPC connections.
pub async fn run(path: PathBuf) -> Result<()> {
    run_with_update(path, None, std::future::ready(Ok(None))).await
}

type AgentMcpStartup = (
    NonZeroU16,
    Option<JoinHandle<std::result::Result<(), String>>>,
);

/// Start the local bridge under the daemon lock. The Linux container supervisor
/// can supply its already-bound port without a serving task in this process.
pub async fn run_with_agent_mcp(
    path: PathBuf,
    attempt: Option<&str>,
    start_bridge: impl Future<Output = Result<AgentMcpStartup>>,
) -> Result<()> {
    run_with_update(path, attempt, async { start_bridge.await.map(Some) }).await
}

async fn run_with_update(
    path: PathBuf,
    attempt: Option<&str>,
    start_bridge: impl Future<Output = Result<Option<AgentMcpStartup>>>,
) -> Result<()> {
    eliot_core::api::HarnessCapabilities::require_registered()?;
    #[cfg(windows)]
    if eliot_client::platform::windows::current_process_in_job()? {
        return Err(Error::windows_nested_job());
    }
    // Refuse before any state is created: process birth identity, custody
    // signals and the socket length limit exist only for Linux and Windows.
    if cfg!(not(any(windows, target_os = "linux"))) {
        return Err(Error::new(
            ErrorCode::UnsupportedPlatform,
            "the Swarm daemon runs on Linux and Windows only; macOS is not supported yet (backlog stage 6, docs/swarm/STATUS.md)",
        ));
    }

    // Daemon-private files carry explicit current-user-only creation modes
    // (0600 files, 0700 directories) at each creation site; the process umask
    // is left alone so Agents' files in shared workspaces keep the ambient
    // mask. Windows keeps its ACL checks.
    use crate::platform::data_dir::{repair_existing_managed_dir_acl, repair_startup_data_root};

    #[cfg(windows)]
    let startup = crate::platform::windows::acquire_start_removal_event(&path)?;
    let mut removed = repair_startup_data_root(&path)?;
    let data_dir = DataDir::open(&path)?;
    let daemon_lock = data_dir.acquire_daemon_lock()?;
    #[cfg(windows)]
    drop(startup);
    removed.extend(crate::skill::materialize(data_dir.path())?);
    // The log must be initialized before the periodic checks can report.
    // Plugin and worktree parents can wait for the first live check.
    removed.extend(repair_existing_managed_dir_acl(
        &data_dir.path().join("logs"),
    )?);
    let _log = logging::init(&data_dir, &daemon_lock)?;
    let policy = Arc::new(SecretPolicy::new([data_dir.owner_token()]));
    let build_identity = crate::build_identity::current();
    crate::update_backup::resume_store_replacement(
        &data_dir,
        &daemon_lock,
        build_identity.executable_sha256.as_deref(),
        attempt,
    )
    .map_err(|error| {
        Error::new(
            error.code,
            format!("{}. Dispatch is closed. Preserve the Store restore marker, backup and parked sidecars.", error.message),
        )
        .with_where("update.rollback.store_replacement")
    })?;
    if let Some(attempt) = attempt {
        crate::update_backup::verify_update_backup(data_dir.path(), attempt)?;
        crate::update_backup::record_update_candidate_attempt(
            data_dir.path(),
            attempt,
            build_identity.executable_sha256.as_deref(),
        )?;
    }
    data_dir.initialize_retention_config(&daemon_lock)?;
    let unavailable = "unavailable";
    logging::record(
        &policy,
        "daemon.build_identity",
        &[
            ("version", &build_identity.version),
            (
                "executable_directory",
                build_identity
                    .executable_directory
                    .as_deref()
                    .unwrap_or(unavailable),
            ),
            (
                "git_sha",
                build_identity.git_sha.as_deref().unwrap_or(unavailable),
            ),
            (
                "executable_sha256",
                build_identity
                    .executable_sha256
                    .as_deref()
                    .unwrap_or(unavailable),
            ),
        ],
        None,
    );
    // This start ends the Owner's previous stop: a later exit without a
    // new `daemon.shutdown` is a failure the desktop may restart.
    if let Err(error) = data_dir.clear_owner_stop(&daemon_lock) {
        logging::record(
            &policy,
            "daemon.owner_stop_clear_failed",
            &[
                ("producer", "daemon.startup"),
                ("method", "daemon.owner_stop.clear"),
            ],
            Some(&error),
        );
    }
    // `[daemon] log_level` sets process verbosity at startup; an invalid
    // value fails startup like invalid retention or mail config.
    let daemon_config = crate::config::load_daemon_config(data_dir.path()).map_err(|error| {
        let failure = startup_config_failure(error);
        logging::record(
            &policy,
            "daemon.failed",
            &[
                ("producer", "daemon.startup"),
                ("method", "daemon.config.load"),
            ],
            Some(&failure),
        );
        failure
    })?;
    crate::logging::set_log_level(crate::logging::LogLevel::parse(&daemon_config.log_level)?);
    logging::record(&policy, "daemon.starting", &[], None);
    if let Err(error) =
        crate::platform::data_dir::remove_abandoned_mcp_temps(&data_dir, &daemon_lock)
    {
        logging::record(
            &policy,
            "daemon.mcp_temp_cleanup_failed",
            &[
                ("producer", "daemon.startup"),
                ("method", "daemon.mcp_temp.cleanup"),
            ],
            Some(&error),
        );
    }
    let (agent_mcp_url, bridge) = if let Some((port, bridge)) = start_bridge.await? {
        if retained_agent_mcp_port(data_dir.path()) != Some(port)
            && let Err(error) = crate::platform::data_dir::replace_file_atomically(
                data_dir.path(),
                AGENT_MCP_PORT_FILE,
                port.to_string().as_bytes(),
                true,
            )
        {
            logging::record(
                &policy,
                "daemon.agent_mcp_port_persist_failed",
                &[],
                Some(&error),
            );
        }
        (Some(format!("http://127.0.0.1:{port}/mcp")), bridge)
    } else {
        (None, None)
    };
    // Keep the supervision future out of the parent startup futures while
    // synchronous Store migrations are using the main thread's stack.
    let outcome = Box::pin(run_owned(
        &data_dir,
        &daemon_lock,
        Arc::clone(&policy),
        attempt,
        daemon_config,
        removed,
        agent_mcp_url,
    ))
    .await;
    // Release the listener before another startup can acquire the daemon lock.
    if let Some(bridge) = bridge {
        bridge.abort();
        let _ = bridge.await;
    }
    logging::record(
        &policy,
        if outcome.is_ok() {
            "daemon.stopped"
        } else {
            "daemon.failed"
        },
        &[("producer", "daemon.process"), ("method", "daemon.run")],
        outcome.as_ref().err(),
    );
    outcome
}

async fn run_owned(
    data_dir: &DataDir,
    daemon_lock: &DaemonLock,
    policy: Arc<SecretPolicy>,
    attempt: Option<&str>,
    daemon_config: crate::config::DaemonConfig,
    removed: Vec<crate::platform::ForeignDataDirAce>,
    agent_mcp_url: Option<String>,
) -> Result<()> {
    let runtime = initialize_runtime(
        data_dir,
        policy,
        daemon_config,
        agent_mcp_url,
        attempt.is_some(),
    )
    .await?;
    runtime
        .router
        .report_acl_repairs(&runtime.policy, removed)
        .await;
    let supervision = spawn_workers(data_dir, daemon_lock, runtime, attempt).await?;
    let (outcome, supervision) = supervise(supervision, data_dir.path()).await;
    shutdown_supervision(supervision, outcome).await
}

/// Validated startup state handed from initialization to the spawn phase.
struct DaemonRuntime {
    conversion_backup: Option<crate::update_backup::DirectConversion>,
    pending_catalogues: Vec<eliot_store::ModelCatalogueArtifact>,
    store: crate::rpc_latency::StoreHandle,
    router: Router,
    workspaces: crate::workspaces::WorkspaceManager,
    policy: Arc<SecretPolicy>,
    daemon_config: crate::config::DaemonConfig,
    cloud_mcp_config: Option<crate::cloud_mcp::CloudMcpConfig>,
    attention_config: crate::config::AttentionConfig,
    capacity: restart_recovery::Reconcile,
    first_pass: restart_recovery::Pass,
}

/// Live workers and channels owned by the supervision loop and released by the
/// shutdown drain. Task sets precede their shutdown senders so abort-on-drop
/// preserves ownership if normal draining cannot complete.
struct DaemonSupervision {
    #[cfg(any(windows, target_os = "linux"))]
    supervisor: Option<tokio::process::ChildStdin>,
    store: crate::rpc_latency::StoreHandle,
    connections: JoinSet<()>,
    progress: watch::Receiver<u64>,
    workers: JoinSet<()>,
    worker_stop: watch::Sender<bool>,
    // Never polled: holding the JoinSet keeps the recheck task alive, and its
    // abort-on-drop runs before the IPC listener below closes.
    _capacity_recheck: JoinSet<()>,
    recovery: JoinSet<(&'static str, Result<()>)>,
    monitoring: crate::monitor::Monitoring,
    monitor_tasks: JoinSet<()>,
    monitor_stop: watch::Sender<bool>,
    cloud_mcp_tasks: JoinSet<Result<()>>,
    cloud_mcp_shutdown: CancellationToken,
    listener: IpcListener,
    router: Router,
    policy: Arc<SecretPolicy>,
}

fn catalogue_reader_exited(process: &eliot_core::ProcessIdentity) -> bool {
    if !matches!(crate::platform::exact_process_alive(process), Ok(false)) {
        return false;
    }
    // Windows readers run in kill-on-close Jobs. A Linux process group
    // can outlive both the daemon and the recorded leader on the same boot.
    #[cfg(target_os = "linux")]
    return crate::platform::unix::host_boot_id().is_ok_and(|boot| {
        boot != process.host_boot_id
            || matches!(
                crate::platform::unix::recorded_process_group_empty(process.pid),
                Ok(true)
            )
    });
    #[cfg(not(target_os = "linux"))]
    true
}

fn catalogue_reader_owner(
    row: &eliot_store::ModelCatalogueArtifact,
) -> Option<eliot_store::ScratchOwner> {
    let instance = Path::new(&row.path).parent()?.file_name()?.to_str()?;
    let (_, id) = instance.rsplit_once('-')?;
    Some(eliot_store::ScratchOwner::Reader {
        scope: None,
        reader_id: id.to_owned(),
    })
}

/// A settled catalogue proves family exit. Its parent has an independent
/// receipt for new readers, while legacy readers only have the catalogue.
fn remove_catalogue_instance(
    row: &eliot_store::ModelCatalogueArtifact,
    plan: Option<&eliot_store::ScratchArtifact>,
) -> eliot_store::ScratchOutcome<'static> {
    use crate::platform::script_file::{cleanup, directory_identity};
    use eliot_store::ScratchOutcome;

    if let Some(plan) = plan {
        let path = Path::new(&plan.artifact.path);
        if !fs::canonicalize(path).is_ok_and(|p| Some(p.as_path()) == Path::new(&row.path).parent())
            || !directory_identity(path).is_ok_and(|id| id == plan.artifact.identity)
        {
            return ScratchOutcome::Orphan("Reader directory identity changed.");
        }
    }
    cleanup::remove_empty_catalogue_instance(row);
    if let Some(plan) = plan
        && !fs::symlink_metadata(&plan.artifact.path)
            .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
    {
        return ScratchOutcome::Orphan("Reader closed with remaining directory content.");
    }
    ScratchOutcome::Removed
}

/// Only hand maintenance receipts inherited at boot. New readers have
/// their own close handles and must never race a background sweep.
fn discover_model_catalogues(
    root: &Path,
    store: &mut eliot_store::Store,
) -> Result<Vec<eliot_store::ModelCatalogueArtifact>> {
    use crate::platform::script_file::{Directory, cleanup};

    let root = fs::canonicalize(root)
        .map_err(|_| Error::new(ErrorCode::Unavailable, "model catalogue root unavailable"))?;
    let plugins = root.join("plugins");
    let mut pending = Vec::new();
    for row in store.recover_model_catalogues()? {
        let instance = Path::new(&row.path).parent();
        if instance.and_then(Path::parent) != Some(plugins.as_path()) {
            store.report_model_catalogue(&row.path, "model_catalogue_retained");
            continue;
        }
        if !catalogue_reader_exited(&row.process) {
            store.report_model_catalogue(&row.path, "model_catalogue_retained");
            pending.push(row);
            continue;
        }
        if !store.plan_model_catalogue_removal(&row)? {
            continue;
        }
        let _ = cleanup::remove_model_catalogue_dir(&row);
        match store.settle_model_catalogue(&row, cleanup::confirm_catalogue_absent)? {
            eliot_store::ModelCatalogueSettlement::Removed => {
                let reader = catalogue_reader_owner(&row)
                    .map(|owner| store.active_scratch(&owner))
                    .transpose()?
                    .flatten();
                if let Some(reader) = reader {
                    if reader.artifact.state != "orphan" {
                        let plan = store.plan_scratch_removal(&reader)?;
                        let outcome = remove_catalogue_instance(&row, Some(&plan));
                        store.settle_scratch(&plan, outcome, now_ms())?;
                    }
                } else {
                    remove_catalogue_instance(&row, None);
                }
            }
            eliot_store::ModelCatalogueSettlement::Retry => pending.push(row),
            eliot_store::ModelCatalogueSettlement::Retained => (),
        }
    }
    if fs::symlink_metadata(&plugins).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
        return Ok(pending);
    }
    let scan = Directory::open(&plugins).ok().and_then(|parent| {
        let entries = parent.entries().ok()?;
        Some((parent, entries))
    });
    let Some((parent, entries)) = scan else {
        store.report_model_catalogue(
            &plugins.to_string_lossy(),
            "model_catalogue_scan_unavailable",
        );
        return Ok(pending);
    };
    for entry in entries.flatten() {
        let Ok(meta) = parent.entry_metadata(&entry) else {
            continue;
        };
        if !meta.is_dir()
            || meta.file_type().is_symlink()
            || crate::platform::is_reparse_point(&meta)
        {
            continue;
        }
        let path = plugins
            .join(entry.file_name())
            .join(eliot_plugin::protocol::MODEL_READER_DIR);
        if fs::symlink_metadata(&path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
            continue;
        }
        let reason = match Directory::open(&path).and_then(|dir| cleanup::catalogue_identity(&dir))
        {
            Ok(identity) if store.model_catalogue_bound(&path.to_string_lossy(), &identity)? => {
                continue;
            }
            Ok(_) => "model_catalogue_orphan",
            Err(_) => "model_catalogue_scan_unavailable",
        };
        store.report_model_catalogue(&path.to_string_lossy(), reason);
    }
    Ok(pending)
}

/// Validate configuration, recover durable state without replaying external
/// effects, inventory restart capacity, and load rule seeds. Invalid config
/// fails startup exactly as before; no long-lived worker starts here.
async fn initialize_runtime(
    data_dir: &DataDir,
    policy: Arc<SecretPolicy>,
    daemon_config: crate::config::DaemonConfig,
    agent_mcp_url: Option<String>,
    rollback: bool,
) -> Result<DaemonRuntime> {
    let store_path = data_dir.path().join("eliot.db");
    crate::platform::data_dir::validate_store_files(data_dir.path())?;
    logging::record(&policy, "daemon.store_opening", &[], None);
    // Open and migrate SQLite on a blocking worker before starting admission.
    let open_path = store_path.clone();
    let open_policy = policy.clone();
    let root = data_dir.path().to_owned();
    let (mut store, conversion_backup) = tokio::task::spawn_blocking(move || {
        let mut backup = None;
        let store = eliot_store::Store::open_with_observer(
            &open_path,
            |phase| {
                let code = match phase {
                    eliot_store::StoreOpenPhase::ConnectionOpened => {
                        "daemon.store_connection_opened"
                    }
                    eliot_store::StoreOpenPhase::PragmasApplied => "daemon.store_pragmas_applied",
                    eliot_store::StoreOpenPhase::Migrated => "daemon.store_migrated",
                };
                logging::record(&open_policy, code, &[], None);
            },
            |store, source| {
                let plan = crate::update_backup::UpdatePlan::new(
                    source,
                    eliot_store::Store::SCHEMA_VERSION,
                    rollback,
                )?;
                backup = plan.before_migration(&root, store)?;
                Ok(())
            },
        )?;
        Ok::<_, Error>((store, backup))
    })
    .await
    .map_err(|error| {
        let evidence = Error::new(ErrorCode::Internal, error.to_string());
        logging::record(
            &policy,
            "daemon.store_open_join_failed",
            &[],
            Some(&evidence),
        );
        Error::new(ErrorCode::Internal, "startup Store open did not complete")
    })??;
    let restore_root = data_dir.path().to_owned();
    let restore_policy = policy.clone();
    let (mut store, pending_catalogues) = tokio::task::spawn_blocking(move || {
        crate::update_backup::recover_runtime_restore(&restore_root, &mut store, &restore_policy)?;
        let pending = discover_model_catalogues(&restore_root, &mut store)?;
        #[cfg(windows)]
        crate::update_backup::import_legacy_runtime_scratch(
            &restore_root,
            &mut store,
            &restore_policy,
        )?;
        Ok::<_, Error>((store, pending))
    })
    .await
    .map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "Runtime restore worker did not complete",
        )
    })??;
    if let Err(error) =
        crate::update_backup::recover_task_controls(data_dir.path(), &mut store, &policy)
    {
        let message = format!(
            "{}. Dispatch is closed. Restore an unmodified matching Store backup or WAL and the complete control.log and control.head, then restart the daemon.",
            error.message,
        );
        if let Err(notice) = store.record_task_control_notice(&message, now_ms()) {
            logging::record(
                &policy,
                "daemon.task_control_notice_failed",
                &[],
                Some(&notice),
            );
        }
        return Err(Error::new(error.code, message));
    }
    store.require_legacy_journal_drained()?;
    let converted =
        crate::work_truth::legacy_agent_journal_conversion(data_dir.path(), true).await?;
    if converted != 0 {
        logging::record(
            &policy,
            "daemon.legacy_agent_journals_retired",
            &[("refs", &converted.to_string())],
            None,
        );
    }
    store.retire_completed_review_assignments()?;
    crate::config::load_automation_config(data_dir.path())?;
    // Validate owner policy here. Project operations resolve each checkout
    // independently, and dispatch rechecks the selected registration.
    crate::config::load_project_registration_config(data_dir.path())?;
    store.interrupt_bulk_cleanup_jobs(now_ms())?;
    store.orphan_foreign_scratch(now_ms())?;
    // Native readers have no reattachable process handle after daemon exit.
    // An interrupted removal can prove absence, never infer a safe retry.
    for row in store.scratch_inventory(eliot_core::api::ArtifactKind::ReaderScratch)? {
        // Maintenance still owns the exit check for these boot receipts.
        if pending_catalogues
            .iter()
            .any(|catalogue| catalogue_reader_owner(catalogue).as_ref() == Some(&row.owner))
        {
            continue;
        }
        let absent = std::fs::symlink_metadata(&row.artifact.path)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound);
        if absent {
            let plan = store.plan_scratch_removal(&row)?;
            store.settle_scratch(&plan, eliot_store::ScratchOutcome::Removed, now_ms())?;
        } else {
            store.settle_scratch(
                &row,
                eliot_store::ScratchOutcome::Orphan(
                    "Reader process custody ended without a cleanup receipt.",
                ),
                now_ms(),
            )?;
        }
    }
    crate::config::bootstrap_definitions(data_dir.path(), &mut store, &policy)
        .map_err(startup_config_failure)?;
    let now = now_ms();
    for (harness, capabilities) in eliot_core::api::HarnessCapabilities::declarations() {
        if capabilities.retired_text_quota_holds {
            store.clear_retired_text_quota_holds(harness, now)?;
        }
    }
    // Startup compaction is opt-in because converting an existing DB needs a
    // full VACUUM and temporary disk space. It shares the same preflight as
    // the offline owner command and runs before workers or IPC bind.
    if daemon_config.retention.compact_on_start {
        let report =
            compact_store_with_preflight(&mut store, data_dir.path(), &store_path, |estimate| {
                let main = estimate.main_database_bytes.to_string();
                let wal = estimate.wal_bytes.to_string();
                let required = estimate.estimated_required_bytes.to_string();
                let available = estimate.available_bytes.to_string();
                logging::record(
                    &policy,
                    "daemon.store_compaction_preflight",
                    &[
                        ("main_database_bytes", &main),
                        ("wal_bytes", &wal),
                        ("estimated_required_bytes", &required),
                        ("available_bytes", &available),
                    ],
                    None,
                );
            })?;
        logging::record_counts(
            &policy,
            if report.converted {
                "daemon.store_compaction_converted"
            } else {
                "daemon.store_compaction_already_incremental"
            },
            logging::Counts {
                events: 0,
                pruned_through: 0,
                commands: 0,
                writes: 0,
                mail: 0,
                digests: 0,
                processes: 0,
                pages_reclaimed: report.pages_reclaimed,
                freelist_pages: report.freelist_pages,
                auto_vacuum_mode: 2,
                wal_frames: 0,
                checkpointed_frames: 0,
                checkpoint_busy: 0,
            },
            None,
        );
    }
    // Startup phase markers: a readiness timeout names the phase that stalled.
    logging::record(&policy, "daemon.store_opened", &[], None);
    // Settle crash-left pending settings history rows once at startup: reads
    // never reconcile, so this plus the save path cover every pending row.
    crate::config::settings::reconcile_at_startup(data_dir.path(), &mut store)?;
    let bus = Bus::new(1_024);
    let daemon_config =
        crate::config::load_daemon_config(data_dir.path()).map_err(startup_config_failure)?;
    let previous_crash = {
        let writer = &mut store;
        if let Err(error) = crate::crash::import_restart_failures(data_dir.path(), writer, &policy)
        {
            crate::logging::record(
                &policy,
                "daemon.restart_evidence_pending",
                &[],
                Some(&error),
            );
        }
        if let Err(error) = crate::crash::import_daemon_panics(data_dir.path(), writer, &policy) {
            crate::logging::record(&policy, "daemon.panic_evidence_pending", &[], Some(&error));
        }
        match writer.latest_daemon_panic() {
            Ok(previous) => previous,
            Err(error) => {
                crate::logging::record(&policy, "daemon.panic_evidence_pending", &[], Some(&error));
                None
            }
        }
    };
    let readers = eliot_store::ProjectionReaders::new(data_dir.path().join("eliot.db"))
        .with_hierarchy_limits(daemon_config.limits);
    let store = Arc::new(crate::rpc_latency::StoreLock::new(store, readers));
    // Invalid `[mail]` fails startup like invalid retention; the Router keeps
    // the loaded limits for the run instead of re-reading the file per send.
    let mail_config =
        crate::config::load_mail_config(data_dir.path()).map_err(startup_config_failure)?;
    let (router, workspaces) = Router::new(
        data_dir.path().to_path_buf(),
        data_dir.owner_token().to_owned(),
        std::sync::Arc::clone(&store),
        bus.clone(),
        mail_config,
        &daemon_config,
        agent_mcp_url,
    )?;

    crate::config::settings::ensure_hot_start(data_dir.path(), &store, &policy).await?;

    router.set_previous_crash(previous_crash);
    let mut recovered = router.recover_agent_runtime_sources().await?;
    {
        let mut store = store.admission().await;
        store.inference_recover()?;
        recovered.extend(store.retire_observer_sources(now_ms())?);
    }
    bus.publish(&recovered);
    router.note_events(&recovered);
    logging::record(&policy, "daemon.recovered", &[], None);
    let capacity = restart_recovery::Reconcile {
        store: Arc::clone(&store),
        bus: bus.clone(),
        router: router.clone(),
        policy: Arc::clone(&policy),
        on_restart: daemon_config.on_restart,
    };
    let first_pass = restart_recovery::inventory(&capacity, true).await?;
    let switch_events = store.reconcile_switch_checkout_fences().await?;
    bus.publish(&switch_events);
    router.note_events(&switch_events);
    store
        .bind_startup_recovery(daemon_config.on_restart != crate::config::OnRestart::Hold)
        .await?;
    let automation_config =
        crate::config::load_automation_config(data_dir.path()).map_err(startup_config_failure)?;
    router.set_git_base_notice_config(automation_config.git_base_notices);
    let cloud_mcp_config =
        crate::config::load_cloud_mcp_config(data_dir.path()).map_err(startup_config_failure)?;
    let attention_config = router.attention_config();
    router
        .monitoring()
        .set_heavy_thresholds(daemon_config.heavy_thresholds()?);
    // Install `[daemon.limits]` once, before IPC binds: every launch and
    // selector admission in this run checks these bounds.
    {
        let mut store = store.admission().await;
        store.set_hierarchy_limits(daemon_config.limits)?;
    }
    Ok(DaemonRuntime {
        conversion_backup,
        pending_catalogues,
        store,
        router,
        workspaces,
        policy,
        capacity,
        first_pass,
        daemon_config,
        cloud_mcp_config,
        attention_config,
    })
}

/// Bind IPC, publish readiness, and spawn every background worker. The
/// returned supervision owns all live tasks until the shutdown drain.
async fn spawn_workers(
    data_dir: &DataDir,
    daemon_lock: &DaemonLock,
    runtime: DaemonRuntime,
    attempt: Option<&str>,
) -> Result<DaemonSupervision> {
    let DaemonRuntime {
        conversion_backup,
        pending_catalogues,
        store,
        router,
        workspaces,
        policy,
        capacity,
        first_pass,
        daemon_config,
        cloud_mcp_config,
        attention_config,
    } = runtime;
    let bus = capacity.bus.clone();
    let listener = IpcListener::bind(data_dir, daemon_lock).await?;
    logging::record(&policy, "daemon.ipc_bound", &[], None);
    let info = {
        let _publication = attempt
            .map(|id| crate::update_backup::lock_update_publication(data_dir.path(), id))
            .transpose()?;
        // This durable endpoint change is the admission boundary. Boot
        // recovery workers, automation and RPC handling all follow it.
        data_dir.publish_daemon(
            daemon_lock,
            listener.endpoint(),
            env!("ELIOT_BUILD_VERSION"),
        )?
    };
    #[cfg(any(windows, target_os = "linux"))]
    let supervisor = if std::env::var_os("ELIOT_DAEMON_SUPERVISED").is_none()
        && std::env::var_os("ELIOT_CONTAINER_SUPERVISOR").is_none()
        && std::env::var("SYSTEMD_EXEC_PID")
            .ok()
            .and_then(|pid| pid.parse::<u32>().ok())
            != Some(info.pid)
    {
        // Preserve the PID published to stand/update callers. The watcher
        // pins this birth and owns subsequent children, like Task Scheduler.
        use std::process::Stdio;
        #[cfg(windows)]
        use windows_sys::Win32::System::Threading::{CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW};
        let executable = std::env::current_exe()
            .map_err(|error| Error::new(ErrorCode::PlatformIo, error.to_string()))?;
        #[expect(
            clippy::disallowed_methods,
            reason = "Start the independent daemon supervisor."
        )]
        #[expect(
            clippy::disallowed_types,
            reason = "The daemon hands off its own verified instance."
        )]
        let mut watcher = tokio::process::Command::new(executable);
        #[cfg(windows)]
        watcher.creation_flags(CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW);
        #[cfg(target_os = "linux")]
        watcher.process_group(0);
        let mut child = watcher
            .arg("--data-dir")
            .arg(data_dir.path())
            .args(["daemon", "run-standalone-supervisor", &info.instance_id()])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(false)
            .spawn()
            .map_err(|error| {
                Error::new(
                    ErrorCode::PlatformIo,
                    format!("start daemon supervisor: {error}"),
                )
            })?;
        child.stdin.take()
    } else {
        None
    };
    logging::record(&policy, "daemon.ready", &[("boot_id", &info.boot_id)], None);
    if let Some(binding) = conversion_backup
        && let Err(error) = binding.published(data_dir.path())
    {
        logging::record(
            &policy,
            "daemon.conversion_backup_retained",
            &[("id", &binding.id)],
            Some(&error),
        );
    }

    let cloud_mcp_shutdown = CancellationToken::new();
    let mut cloud_mcp_tasks = JoinSet::new();
    if let Some(config) = cloud_mcp_config {
        logging::record(&policy, "daemon.cloud_mcp_starting", &[], None);
        let data_root = data_dir.path().to_path_buf();
        let shutdown = cloud_mcp_shutdown.clone();
        let credential = router.enable_cloud_mcp(&config)?;
        cloud_mcp_tasks.spawn(async move {
            crate::cloud_mcp::run(config, &data_root, shutdown, credential).await
        });
    }

    // The endpoint is public. Wake the ordinary FIFO worker even if no
    // client retries a write left pending by the previous daemon.
    router.resume_var_writes(true);

    let (monitor_stop, monitor_shutdown) = watch::channel(false);
    let mut monitor_tasks = JoinSet::new();
    let monitoring = router.monitoring();
    let worker_reporter = WorkerReporter::new(router.clone(), Arc::clone(&policy));
    let monitor_instance = monitoring.clone();
    let monitor_failure_state = monitoring.clone();
    let monitor_reporter = worker_reporter.clone();
    let monitor_factory = move |shutdown: watch::Receiver<bool>| {
        let monitoring = monitor_instance.clone();
        let reporter = monitor_reporter.clone();
        async move {
            monitoring
                .run(shutdown, || reporter.running("monitor"))
                .await
        }
    };
    monitor_tasks.spawn(crate::daemon::workers::supervise_with(
        "monitor",
        worker_reporter.clone(),
        monitor_shutdown.clone(),
        monitor_factory,
        move |error| monitor_failure_state.mark_unavailable(error.code.as_str()),
    ));
    let git_monitoring = monitoring.clone();
    let git_failure_state = monitoring.clone();
    let git_reporter = worker_reporter.clone();
    monitor_tasks.spawn(crate::daemon::workers::supervise_with(
        "git_sampler",
        worker_reporter.clone(),
        monitor_shutdown,
        move |shutdown: watch::Receiver<bool>| {
            let monitoring = git_monitoring.clone();
            let reporter = git_reporter.clone();
            async move {
                monitoring
                    .run_git(shutdown, || reporter.running("git_sampler"), &|event| {
                        reporter.project_readback(event)
                    })
                    .await
            }
        },
        move |error| git_failure_state.mark_git_unavailable(error.code.as_str()),
    ));

    let (worker_stop, _) = watch::channel(false);
    let mut workers = JoinSet::new();
    let catalog_router = router.clone();
    workers.spawn(crate::daemon::workers::supervise(
        "catalog_refresh",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        move |shutdown: watch::Receiver<bool>| {
            let router = catalog_router.clone();
            async move { router.run_catalog_refresh(shutdown).await }
        },
    ));
    let trigger_router = router.clone();
    workers.spawn(crate::daemon::workers::supervise(
        "trigger_scheduler",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        move |shutdown: watch::Receiver<bool>| {
            crate::router::run_trigger_scheduler(trigger_router.clone(), shutdown)
        },
    ));
    let attention_router = router.clone();
    let attention_reporter = worker_reporter.clone();
    let attention_factory = move |shutdown: watch::Receiver<bool>| {
        let router = attention_router.clone();
        let reporter = attention_reporter.clone();
        async move { crate::router::run_attention(router, attention_config, shutdown, reporter).await }
    };
    workers.spawn(crate::daemon::workers::supervise(
        "attention",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        attention_factory,
    ));
    let stall_store = store.clone();
    let stall_router = router.clone();
    let stall_reporter = worker_reporter.clone();
    workers.spawn(crate::daemon::workers::supervise(
        "controller_stalls",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        move |shutdown: watch::Receiver<bool>| {
            run_controller_stall_watch(
                stall_store.clone(),
                stall_router.clone(),
                stall_reporter.clone(),
                shutdown,
            )
        },
    ));
    let context_router = router.clone();
    workers.spawn(crate::daemon::workers::supervise(
        "context_notes",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        move |shutdown: watch::Receiver<bool>| {
            crate::router::run_context_notes(context_router.clone(), shutdown)
        },
    ));
    let work_truth_router = router.clone();
    workers.spawn(crate::daemon::workers::supervise(
        "work_truth",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        move |shutdown: watch::Receiver<bool>| {
            crate::router::run_work_truth(work_truth_router.clone(), shutdown)
        },
    ));
    let task_export_router = router.clone();
    workers.spawn(crate::daemon::workers::supervise(
        "task_exports",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        move |shutdown: watch::Receiver<bool>| {
            crate::router::run_task_exports(task_export_router.clone(), shutdown)
        },
    ));
    let task_controller_router = router.clone();
    let (admissions, boot_commands) = tokio::sync::mpsc::channel(1);
    let task_events = bus.clone();
    workers.spawn(crate::daemon::workers::supervise(
        Router::TASK_CONTROLLER,
        worker_reporter.clone(),
        worker_stop.subscribe(),
        move |shutdown: watch::Receiver<bool>| {
            let router = task_controller_router.clone();
            let workspaces = workspaces.clone();
            let bus = task_events.clone();
            let admissions = admissions.clone();
            async move {
                router
                    .run_task_controller(&workspaces, &bus, shutdown, admissions)
                    .await
            }
        },
    ));
    let checkpoints = router.clone();
    workers.spawn(crate::daemon::workers::supervise(
        "task_checkpoints",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        move |shutdown| {
            let router = checkpoints.clone();
            async move { router.run_task_checkpoints(shutdown).await }
        },
    ));
    let task_publication_router = router.clone();
    workers.spawn(crate::daemon::workers::supervise(
        Router::TASK_PUBLICATION,
        worker_reporter.clone(),
        worker_stop.subscribe(),
        move |shutdown: watch::Receiver<bool>| {
            let router = task_publication_router.clone();
            async move { router.run_task_publication(shutdown).await }
        },
    ));
    let mail_router = router.clone();
    let mail_reporter = worker_reporter.clone();
    let mail_factory = move |shutdown: watch::Receiver<bool>| {
        let router = mail_router.clone();
        let reporter = mail_reporter.clone();
        async move { crate::router::run_mail_reoffer(router, shutdown, reporter).await }
    };
    workers.spawn(crate::daemon::workers::supervise(
        "mail_reoffer",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        mail_factory,
    ));
    let wake_router = router.clone();
    let wake_reporter = worker_reporter.clone();
    let wake_factory = move |shutdown: watch::Receiver<bool>| {
        let router = wake_router.clone();
        let reporter = wake_reporter.clone();
        async move { crate::router::run_agent_wakes(router, shutdown, reporter).await }
    };
    workers.spawn(crate::daemon::workers::supervise(
        "agent_wake",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        wake_factory,
    ));
    let (restart_ready, digest_restart_ready) = watch::channel(false);
    let digest_router = router.clone();
    let digest_reporter = worker_reporter.clone();
    let digest_factory = move |shutdown: watch::Receiver<bool>| {
        let router = digest_router.clone();
        let reporter = digest_reporter.clone();
        let restart_ready = digest_restart_ready.clone();
        async move {
            crate::router::run_completion_digest(router, shutdown, reporter, restart_ready).await
        }
    };
    workers.spawn(crate::daemon::workers::supervise(
        "completion_digest",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        digest_factory,
    ));
    let mut recovery = JoinSet::new();
    let recovery_router = router.clone();
    recovery.spawn(async move { ("workspace", recovery_router.recover_workspaces().await) });
    // Owned by supervision; its abort-on-drop runs before the IPC listener
    // closes because the struct declares this field ahead of the listener.
    let mut capacity_recheck = JoinSet::new();
    // Retained scratch is fenced by Store at dispatch. It is not boot
    // evidence and must not delay IPC, restart coverage or other recovery.
    let scratch_router = router.clone();
    capacity_recheck.spawn(async move {
        scratch_router.reconcile_git_integrations(None).await;
    });
    let owner_router = router.clone();
    let mut owner_coverage = restart_ready.subscribe();
    let (owner_inventory, owner_ready) = tokio::sync::oneshot::channel();
    capacity_recheck.spawn(async move {
        if let Ok(order) = owner_ready.await {
            owner_router.recover_boot_owner_batches(order).await;
        }
        // An incomplete inventory or a member without a proven generation
        // needs the original post-boot pass. It rereads exact receipts.
        if owner_coverage.wait_for(|ready| *ready).await.is_ok() {
            owner_router.recover_owner_batches().await;
        }
    });
    // Supervision owns both tasks. Follow keeps processing keyed exits
    // while command recovery and the remaining boot probes run.
    let (boot_done_tx, boot_done_rx) = tokio::sync::oneshot::channel();
    let (probes_done, probes_ready) = tokio::sync::oneshot::channel();
    capacity_recheck.spawn(restart_recovery::follow(
        capacity.clone(),
        first_pass,
        boot_done_rx,
        probes_done,
    ));
    let update_attempt = attempt.map(str::to_owned);
    capacity_recheck.spawn(async move {
        let (accepted, boot) = capacity
            .router
            .dispatch_rebuilt_commands(
                boot_commands,
                update_attempt.as_deref(),
                capacity.on_restart,
                owner_inventory,
            )
            .await;
        let accepted_complete = accepted.is_ok();
        let accepted_retry = matches!(&accepted, Ok(Some(_)));
        if let Err(error) = accepted {
            logging::record(
                &capacity.policy,
                "daemon.command_recovery_failed",
                &[
                    ("producer", "daemon.recovery"),
                    ("method", "commands.recover"),
                ],
                Some(&error),
            );
        }
        let complete = accepted_complete && boot.is_ok();
        let retry_resume = accepted_retry || boot.as_ref().map_or(true, Option::is_some);
        if let Err(error) = boot {
            logging::record(
                &capacity.policy,
                "daemon.restart_agent_recovery_failed",
                &[
                    ("producer", "daemon.recovery"),
                    ("method", "agents.restart_recover"),
                ],
                Some(&error),
            );
        }
        let _ = boot_done_tx.send(retry_resume);
        // Commands only wait on their own custody and ancestors. Final
        // rollback coverage also needs the probes with no Resume candidate.
        if probes_ready.await.is_err() {
            logging::record(
                &capacity.policy,
                "daemon.restart_capacity_failed",
                &[],
                Some(&Error::new(
                    ErrorCode::Unknown,
                    "restart follow ended before settling boot custody",
                )),
            );
            return;
        }
        capacity.router.finish_update_boot(complete);
        restart_ready.send_replace(true);
    });
    let operations_router = router.clone();
    let operations_root = data_dir.path().to_path_buf();
    let operations_bus = bus.clone();
    workers.spawn(crate::daemon::workers::supervise(
        "project_operations",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        move |shutdown: watch::Receiver<bool>| {
            let router = operations_router.clone();
            let data_root = operations_root.clone();
            let bus = operations_bus.clone();
            project_operations::run_project_operations(router, bus, data_root, shutdown)
        },
    ));

    let switch_router = router.clone();
    let switch_reporter = worker_reporter.clone();
    workers.spawn(crate::daemon::workers::supervise(
        "provider_switch",
        worker_reporter.clone(),
        worker_stop.subscribe(),
        move |shutdown| {
            let router = switch_router.clone();
            let events = bus.subscribe();
            let reporter = switch_reporter.clone();
            async move {
                reporter.running("provider_switch");
                router.run_provider_switches(events, shutdown).await
            }
        },
    ));

    let maintenance_router = router.clone();
    let pending_catalogues = Arc::new(Mutex::new(pending_catalogues));
    let initial_maintenance_config = Arc::new(Mutex::new(Some(daemon_config)));
    let maintenance_store = Arc::clone(&store);
    let maintenance_root = data_dir.path().to_path_buf();
    let maintenance_policy = Arc::clone(&policy);
    let maintenance_reporter = worker_reporter.clone();
    let maintenance_initial = Arc::clone(&initial_maintenance_config);
    let maintenance_factory = move |shutdown: watch::Receiver<bool>| {
        let store = Arc::clone(&maintenance_store);
        let data_root = maintenance_root.clone();
        let policy = Arc::clone(&maintenance_policy);
        let reporter = maintenance_reporter.clone();
        let initial = Arc::clone(&maintenance_initial);
        let router = maintenance_router.clone();
        let catalogues = Arc::clone(&pending_catalogues);
        async move {
            let config = match initial.lock().await.take() {
                Some(config) => config,
                None => crate::config::load_daemon_config(&data_root)?,
            };
            reporter.running("maintenance");
            maintenance_worker::run(
                store, data_root, policy, config, router, shutdown, catalogues,
            )
            .await
        }
    };
    workers.spawn(crate::daemon::workers::supervise(
        "maintenance",
        worker_reporter,
        worker_stop.subscribe(),
        maintenance_factory,
    ));
    let progress = router.progress_receiver();
    let connections = JoinSet::new();
    Ok(DaemonSupervision {
        #[cfg(any(windows, target_os = "linux"))]
        supervisor,
        store,
        connections,
        progress,
        workers,
        worker_stop,
        _capacity_recheck: capacity_recheck,
        recovery,
        monitoring,
        monitor_tasks,
        monitor_stop,
        cloud_mcp_tasks,
        cloud_mcp_shutdown,
        listener,
        router,
        policy,
    })
}

async fn run_controller_stall_watch(
    store: crate::rpc_latency::StoreHandle,
    router: Router,
    reporter: WorkerReporter,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    reporter.running("controller_stalls");
    loop {
        tokio::select! {
            _ = shutdown.wait_for(|stop| *stop) => return Ok(()),
            _ = tick.tick() => {
                let pending = crate::common::read_snapshot(store.readers(), |reader| reader.pending_controller_work(now_ms())).await?;
                let policy = router.secret_policy_snapshot();
                store.admission().await.sync_controller_stalls(&pending, &policy, now_ms())?;
            }
        }
    }
}

struct AclCheck {
    path: PathBuf,
    due: Instant,
    last_problem: Instant,
    delay: Duration,
}

impl AclCheck {
    fn new(path: PathBuf) -> Self {
        let now = Instant::now();
        Self {
            path,
            due: now,
            last_problem: now,
            delay: Duration::from_secs(1),
        }
    }

    /// Defer retries for this path and report when the backoff advances.
    fn defer(&mut self) -> bool {
        let now = Instant::now();
        let previous = if now.duration_since(self.last_problem) >= Duration::from_secs(60) {
            Duration::from_secs(1)
        } else {
            self.delay
        };
        self.delay = (previous * 2).min(Duration::from_secs(30));
        self.due = now + self.delay;
        self.last_problem = now;
        self.delay != previous
    }
}

/// Drive the accept loop and worker supervision. Returns the loop outcome with
/// supervision intact so the shutdown drain releases workers in order.
async fn supervise(
    mut supervision: DaemonSupervision,
    data_root: &Path,
) -> (Result<()>, DaemonSupervision) {
    let DaemonSupervision {
        router,
        policy,
        listener,
        workers,
        monitor_tasks,
        recovery,
        cloud_mcp_tasks,
        progress,
        connections,
        ..
    } = &mut supervision;
    let router = router.clone();
    let policy = Arc::clone(policy);
    let mut accept_failures = 0_u32;
    let mut accept_retry_at: Option<Instant> = None;
    let mut acl_tick = tokio::time::interval(Duration::from_secs(1));
    acl_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut acl_checks: Vec<_> = std::iter::once(data_root.to_path_buf())
        .chain(MANAGED_ACL_DIRECTORIES.map(|name| data_root.join(name)))
        .map(AclCheck::new)
        .collect();
    let outcome = 'serve: loop {
        // Reap the whole ready set even when accept stays continuously ready.
        while let Some(joined) = connections.try_join_next() {
            report_connection_exit(&policy, joined);
        }
        match router.should_exit().await {
            Ok(true) => break Ok(()),
            Ok(false) => {}
            Err(error) => break Err(error),
        }
        tokio::select! {
            _ = acl_tick.tick(), if cfg!(windows) => {
                for check in &mut acl_checks {
                    if Instant::now() < check.due {
                        continue;
                    }
                    let root = check.path.as_path() == data_root;
                    let repaired = if root {
                        crate::platform::data_dir::repair_live_data_root(&check.path)
                    } else {
                        crate::platform::data_dir::repair_existing_managed_dir_acl(&check.path)
                    };
                    match repaired {
                        Ok(removed) => {
                            if router.report_acl_repairs(&policy, removed).await
                                && check.defer()
                            {
                                let operation = format!("Recurring grant. Next ACL check in {} s", check.delay.as_secs());
                                logging::record(
                                    &policy,
                                    "daemon.data_dir_acl_backoff",
                                    &[("path", &check.path.to_string_lossy()), ("operation", &operation)],
                                    None,
                                );
                            }
                        }
                        Err(error) => {
                            logging::record(
                                &policy,
                                "daemon.data_dir_acl_check_failed",
                                &[("path", &check.path.to_string_lossy())],
                                Some(&error),
                            );
                            if root && crate::platform::data_dir::unrepairable_root_acl(&error) {
                                break 'serve Err(error);
                            }
                            check.defer();
                        }
                    }
                }
            }
            accepted = listener.accept(), if accept_retry_at.is_none() => {
                match accepted {
                    Ok(stream) => {
                        let accepted_at = Instant::now();
                        accept_failures = 0;
                        let router = router.clone();
                        let policy = Arc::clone(&policy);
                        connections.spawn(async move {
                            serve_connection(stream, router, policy, accepted_at).await;
                        });
                    }
                    Err(error) => {
                        if router.is_force_requested() {
                            break Ok(());
                        }
                        accept_failures = accept_failures.saturating_add(1);
                        if accept_failures >= ACCEPT_FAILURE_LIMIT {
                            break Err(report_accept_exhausted(&router, &policy, accept_failures, &error).await);
                        }
                        accept_retry_at = Some(note_accept_retry(&policy, accept_failures, &error));
                    }
                }
            }
            _ = async {
                if let Some(retry_at) = accept_retry_at {
                    sleep_until(retry_at).await;
                }
            }, if accept_retry_at.is_some() => {
                accept_retry_at = None;
            }
            changed = progress.changed() => {
                if changed.is_err() {
                    break Err(Error::new(ErrorCode::Internal, "daemon progress channel closed"));
                }
            }
            joined = workers.join_next(), if !workers.is_empty() => {
                if matches!(joined, Some(Err(_))) {
                    let error = Error::new(
                        ErrorCode::WorkerSupervisorFailed,
                        "daemon worker supervisor observed a panicked or cancelled task",
                    );
                    logging::record(
                        &policy,
                        "daemon.worker_supervisor_failed",
                        &[
                            ("producer", "daemon.worker_supervisor"),
                            ("method", "worker.join"),
                        ],
                        Some(&error),
                    );
                    break Err(Error::new(
                        ErrorCode::WorkerSupervisorFailed,
                        "daemon worker supervisor stopped unexpectedly",
                    ));
                }
            }
            joined = monitor_tasks.join_next(), if !monitor_tasks.is_empty() => {
                if matches!(joined, Some(Err(_))) {
                    let error = Error::new(
                        ErrorCode::MonitorSupervisorFailed,
                        "monitor supervisor observed a panicked or cancelled task",
                    );
                    logging::record(
                        &policy,
                        "daemon.monitor_supervisor_failed",
                        &[
                            ("producer", "daemon.monitor_supervisor"),
                            ("method", "monitor.join"),
                        ],
                        Some(&error),
                    );
                    break Err(Error::new(
                        ErrorCode::MonitorSupervisorFailed,
                        "monitor supervisor stopped unexpectedly",
                    ));
                }
            }
            joined = recovery.join_next(), if !recovery.is_empty() => {
                match joined {
                    Some(Ok((_, Ok(())))) => {}
                    Some(Ok((_, Err(error)))) => {
                        logging::record(
                            &policy,
                            "daemon.workspace_recovery_failed",
                            &[
                                ("producer", "daemon.workspace_recovery"),
                                ("method", "workspace.recover"),
                            ],
                            Some(&error),
                        );
                        router.note_workspace_recovery_failure(error.code.as_str());
                    }
                    _ => {
                        let error = Error::new(
                            ErrorCode::WorkspaceRecoveryTaskFailed,
                            "workspace recovery task panicked or was cancelled",
                        );
                        logging::record(
                            &policy,
                            "daemon.workspace_recovery_task_failed",
                            &[
                                ("producer", "daemon.workspace_recovery"),
                                ("method", "workspace.recover.join"),
                            ],
                            Some(&error),
                        );
                        router.note_workspace_recovery_failure("workspace_recovery_task_failed");
                    }
                }
            }
            joined = cloud_mcp_tasks.join_next(), if !cloud_mcp_tasks.is_empty() => {
                match joined {
                    Some(Ok(Ok(()))) => {
                        let error = Error::new(
                            ErrorCode::CloudMcpStopped,
                            "cloud MCP service exited unexpectedly",
                        );
                        logging::record(
                            &policy,
                            "daemon.cloud_mcp_stopped_unexpectedly",
                            &[
                                ("producer", "daemon.cloud_mcp"),
                                ("method", "cloud_mcp.serve"),
                            ],
                            Some(&error),
                        );
                    }
                    Some(Ok(Err(error))) => {
                        logging::record(
                            &policy,
                            "daemon.cloud_mcp_failed",
                            &[
                                ("producer", "daemon.cloud_mcp"),
                                ("method", "cloud_mcp.serve"),
                            ],
                            Some(&error),
                        );
                    }
                    Some(Err(_)) => {
                        let error = Error::new(
                            ErrorCode::CloudMcpTaskFailed,
                            "cloud MCP service task panicked or was cancelled",
                        );
                        logging::record(
                            &policy,
                            "daemon.cloud_mcp_task_failed",
                            &[
                                ("producer", "daemon.cloud_mcp"),
                                ("method", "cloud_mcp.serve.join"),
                            ],
                            Some(&error),
                        );
                    }
                    None => {}
                }
            }
            Some(joined) = connections.join_next(), if !connections.is_empty() => {
                report_connection_exit(&policy, joined);
            }
            signal = tokio::signal::ctrl_c() => {
                if let Err(error) = signal {
                    break Err(Error::new(
                        ErrorCode::PlatformIo,
                        format!("listen for shutdown signal: {error}"),
                    ));
                }
                logging::record(&policy, "daemon.force_requested", &[], None);
                router.request_force().await;
            }
        }
    };
    (outcome, supervision)
}

fn note_accept_retry(policy: &SecretPolicy, attempt: u32, error: &Error) -> Instant {
    let delay = crate::daemon::workers::retry_backoff(attempt);
    let attempt = attempt.to_string();
    let retry_after_ms = delay.as_millis().to_string();
    logging::record(
        policy,
        "daemon.ipc_accept_retry",
        &[
            ("producer", "daemon.ipc_listener"),
            ("method", "ipc.accept"),
            ("attempt", &attempt),
            ("retry_after_ms", &retry_after_ms),
        ],
        Some(error),
    );
    Instant::now() + delay
}

async fn report_accept_exhausted(
    router: &Router,
    policy: &SecretPolicy,
    failures: u32,
    error: &Error,
) -> Error {
    let attempt = failures.to_string();
    let fields = [
        ("producer", "daemon.ipc_listener"),
        ("method", "ipc.accept"),
        ("attempt", attempt.as_str()),
    ];
    logging::record(policy, "daemon.ipc_accept_attention", &fields, Some(error));
    let message = format!(
        "The local IPC listener failed {failures} consecutive times. Swarm is exiting. Check the daemon log for the last accept error."
    );
    if let Err(error) = router.report_daemon_attention(message.clone()).await {
        logging::record(
            policy,
            "daemon.attention_delivery_failed",
            &[
                ("producer", "daemon.attention"),
                ("method", "attention.deliver"),
                ("attempt", fields[2].1),
            ],
            Some(&error),
        );
    }
    Error::new(ErrorCode::IpcAcceptExhausted, message)
        .with_where("daemon.ipc.accept")
        .with_origin(
            FailureOrigin::Swarm,
            "consecutive local IPC accept failures reached the retry limit",
        )
}

/// Drain workers in dependency order after the supervision loop ends. Task
/// sets still owned here abort on drop, matching the previous inline drain at
/// the end of `run_owned`.
async fn shutdown_supervision(
    mut supervision: DaemonSupervision,
    outcome: Result<()>,
) -> Result<()> {
    let DaemonSupervision {
        store,
        router,
        policy,
        workers,
        worker_stop,
        monitor_stop,
        monitor_tasks,
        monitoring,
        cloud_mcp_shutdown,
        cloud_mcp_tasks,
        recovery,
        connections,
        ..
    } = &mut supervision;
    let router = router.clone();
    let policy = Arc::clone(policy);
    if outcome.is_err() {
        // Losing the listener or a supervisor is not an Owner stop. Leave
        // detached families and their Store fences for the next daemon.
        router.close_failed_daemon().await;
    }
    store.finish_var_writes().await;
    cloud_mcp_shutdown.cancel();
    while let Some(joined) = cloud_mcp_tasks.join_next().await {
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                logging::record(
                    &policy,
                    "daemon.cloud_mcp_failed",
                    &[
                        ("producer", "daemon.cloud_mcp"),
                        ("method", "cloud_mcp.serve"),
                    ],
                    Some(&error),
                );
            }
            Err(_) => {
                let error = Error::new(
                    ErrorCode::CloudMcpTaskFailed,
                    "cloud MCP service task panicked or was cancelled",
                );
                logging::record(
                    &policy,
                    "daemon.cloud_mcp_task_failed",
                    &[
                        ("producer", "daemon.cloud_mcp"),
                        ("method", "cloud_mcp.serve.join"),
                    ],
                    Some(&error),
                );
            }
        }
    }
    worker_stop.send_replace(true);
    while let Some(joined) = workers.join_next().await {
        if joined.is_err() {
            let error = Error::new(
                ErrorCode::WorkerSupervisorFailed,
                "daemon worker supervisor observed a panicked or cancelled task",
            );
            logging::record(
                &policy,
                "daemon.worker_supervisor_failed",
                &[
                    ("producer", "daemon.worker_supervisor"),
                    ("method", "worker.join"),
                ],
                Some(&error),
            );
        }
    }
    if router.is_force_requested() {
        router.force_owned_processes().await;
        #[cfg(windows)]
        if let Err(error) = router.force_detached_tasks().await {
            logging::record(
                &policy,
                "daemon.detached_task_inventory_failed",
                &[],
                Some(&error),
            );
        }
    } else if router.is_restart_requested() {
        router.stop_for_restart().await;
    }
    recovery.abort_all();
    while recovery.join_next().await.is_some() {}
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    monitor_stop.send_replace(true);
    let shutdown = timeout(MONITOR_SHUTDOWN_GRACE, async {
        while let Some(joined) = monitor_tasks.join_next().await {
            if joined.is_err() {
                let error = Error::new(
                    ErrorCode::MonitorSupervisorFailed,
                    "monitor supervisor observed a panicked or cancelled task",
                );
                logging::record(
                    &policy,
                    "daemon.monitor_supervisor_failed",
                    &[
                        ("producer", "daemon.monitor_supervisor"),
                        ("method", "monitor.join"),
                    ],
                    Some(&error),
                );
            }
        }
    })
    .await;
    if shutdown.is_err() {
        monitor_tasks.shutdown().await;
        let error = Error::new(
            ErrorCode::MonitorShutdownIncomplete,
            "monitor shutdown timed out",
        );
        monitoring.mark_git_unavailable(error.code.as_str());
        logging::record(
            &policy,
            "daemon.monitor_shutdown_incomplete",
            &[],
            Some(&error),
        );
    }
    monitoring.finish_git().await;
    // RPC and worker producers are gone, but a cancelled control request may
    // have detached its blocking witness (or its successor ACK). The append
    // guard stays with that work through control.head publication and ACK.
    // Join it before run_owned returns and releases the daemon lock: a new
    // daemon must never recover while the old writer can still replace head.
    let _control_journal = store.task_control_journal.append.lock().await;
    #[cfg(any(windows, target_os = "linux"))]
    if outcome.is_ok()
        && let Some(input) = supervision.supervisor.as_mut()
    {
        use tokio::io::AsyncWriteExt;
        let _ = input.write_all(&[1]).await;
        let _ = input.shutdown().await;
    }
    outcome
}

async fn serve_connection(
    stream: IpcStream,
    router: Router,
    policy: Arc<SecretPolicy>,
    accepted_at: Instant,
) {
    serve_connection_with_write_timeout(
        stream,
        router,
        policy,
        accepted_at,
        RESPONSE_WRITE_TIMEOUT,
    )
    .await;
}

fn report_connection_exit(
    policy: &SecretPolicy,
    joined: std::result::Result<(), tokio::task::JoinError>,
) {
    if joined.is_err() {
        logging::record(
            policy,
            "daemon.connection_task_failed",
            &[
                ("producer", "daemon.ipc_connection"),
                ("method", "rpc.connection.join"),
            ],
            Some(&Error::new(
                ErrorCode::ConnectionTaskFailed,
                "RPC connection task panicked or was cancelled",
            )),
        );
    }
}

/// Resolve when the peer that sent this request goes away. A connection
/// carries exactly one request, so after the first frame the read half only
/// ever reports connection state: EOF or a transport error means the client
/// is gone. Unexpected pipelined bytes are ignored while waiting for that.
async fn peer_disconnected(framed: &mut Framed<IpcStream, LinesCodec>) {
    loop {
        match framed.next().await {
            None => return,
            Some(Err(LinesCodecError::Io(_))) => return,
            Some(_) => {}
        }
    }
}

/// Bound one server-side response write. A peer that stops reading must not
/// hold its connection task past `write_timeout`; the caller ends the task and
/// finishes response bookkeeping instead of retrying the effect.
async fn send_response_frame(
    framed: &mut Framed<IpcStream, LinesCodec>,
    frame: String,
    write_timeout: Duration,
) -> bool {
    match timeout(write_timeout, framed.send(frame)).await {
        Ok(Ok(())) => true,
        Ok(Err(_)) | Err(_) => false,
    }
}

async fn serve_connection_with_write_timeout(
    mut stream: IpcStream,
    router: Router,
    policy: Arc<SecretPolicy>,
    accepted_at: Instant,
    write_timeout: Duration,
) {
    let peer = stream.take_local_peer();
    let mut framed = Framed::new(
        stream,
        LinesCodec::new_with_max_length(MAX_RPC_FRAME_BYTES.saturating_sub(1)),
    );
    let mut arm_shutdown = false;
    #[cfg(debug_assertions)]
    let mut arm_panic = false;
    let incoming = timeout_at(Instant::now() + REQUEST_READ_TIMEOUT, framed.next()).await;
    let handle_started = Instant::now();
    let mut measured = false;
    let mut rpc_context = None;
    let mut store_timing = crate::rpc_latency::RequestTiming::default();
    let mut latency_method = None;
    let response = match incoming {
        Ok(Some(Ok(line))) if line.len().saturating_add(1) <= MAX_RPC_FRAME_BYTES => {
            match decode_request(&line) {
                Ok(request) => {
                    latency_method = Router::rpc_latency_method(&request);
                    measured = request.params.get("_timing") == Some(&Value::Bool(true));
                    let is_shutdown = request.method == "daemon.shutdown"
                        && !matches!(
                            request.params.get("mode").and_then(Value::as_str),
                            Some("prepare_restart" | "cancel_restart")
                        );
                    // Box the handler: its inline dispatch tree already
                    // nears the worker stack, and the disconnect select
                    // below must not grow this task's future further.
                    let handler = Box::pin(crate::rpc_latency::measure_store_wait(
                        latency_method.or_else(|| {
                            eliot_core::api::discovery::method(&request.method).map(|m| m.name)
                        }),
                        // Collect admission percentiles for ordinary production
                        // calls too. Only the wire timing reply is opt-in.
                        latency_method.map(|_| handle_started.into_std()),
                        router.handle_rpc_with_log_context(&request, peer),
                    ));
                    // One connection carries one request. A preview watch
                    // long-poll holds a bounded slot for up to 20 seconds; if
                    // the peer goes away first, drop the handler so its
                    // PreviewWatch releases instead of lingering to timeout.
                    let ((result, context), timing) = if request.method == "turn.preview.watch" {
                        tokio::select! {
                            output = handler => output,
                            () = peer_disconnected(&mut framed) => return,
                        }
                    } else {
                        handler.await
                    };
                    store_timing = timing;
                    let response = match result {
                        Ok(result) => {
                            arm_shutdown = is_shutdown;
                            #[cfg(debug_assertions)]
                            {
                                arm_panic =
                                    request.method == crate::crash::DAEMON_PANIC_TEST_METHOD;
                            }
                            RpcResponse::success(request.id, result)
                        }
                        Err(error) => {
                            // Desktop guard refusals already log once per peer,
                            // rate-limited, at the refusal site; a line per
                            // poll would bury the log.
                            if !crate::router::is_interactive_desktop_refusal(&error) {
                                let mut ids = [
                                    ("principal", context.principal.as_str()),
                                    ("method", context.method.as_str()),
                                    ("", ""),
                                ];
                                let id_count = if context.method == "command.get"
                                    && context.principal != "unauthenticated"
                                    && let Some(command_id) = request
                                        .params
                                        .pointer("/_payload/id")
                                        .and_then(Value::as_str)
                                        .filter(|id| {
                                            ulid::Ulid::from_string(
                                                id.strip_suffix("/send").unwrap_or(id),
                                            )
                                            .is_ok()
                                        }) {
                                    ids[2] = ("command_id", command_id);
                                    3
                                } else {
                                    2
                                };
                                logging::record(
                                    &policy,
                                    "rpc.error",
                                    &ids[..id_count],
                                    Some(&error),
                                );
                            }
                            RpcResponse::failure(
                                request.id,
                                rpc_error(
                                    error,
                                    &policy,
                                    request.params["_auth"]["kind"].as_str() == Some("remote_mcp"),
                                ),
                            )
                        }
                    };
                    rpc_context = Some(context);
                    response
                }
                Err((id, error)) => RpcResponse::failure(id, error),
            }
        }
        Ok(Some(Ok(_))) | Ok(Some(Err(_))) => RpcResponse::failure(
            Value::Null,
            RpcError {
                code: -32600,
                message: "request frame exceeds the 4 MiB limit".to_owned(),
                data: Some(json!({"code": "frame_too_large"})),
            },
        ),
        Ok(None) | Err(_) => return,
    };

    let handle_ns = nanos(handle_started.elapsed());
    let encode_started = store_timing.admission.is_some().then(Instant::now);
    let mut encoded = if measured {
        #[derive(Serialize)]
        struct TimedResponse<'a> {
            #[serde(flatten)]
            response: &'a RpcResponse,
            _timing: HandleTiming,
        }
        serde_json::to_string(&TimedResponse {
            response: &response,
            _timing: HandleTiming { handle_ns },
        })
    } else {
        serde_json::to_string(&response)
    };
    if measured
        && encoded
            .as_ref()
            .is_ok_and(|frame| frame.len().saturating_add(1) > MAX_RPC_FRAME_BYTES)
    {
        // Optional diagnostics never displace a semantic result that fits.
        encoded = serde_json::to_string(&response);
    }
    if let Some(method) = latency_method
        && let Some(admission) = store_timing.admission
        && let Some(encode_started) = encode_started
    {
        router.record_store_admission(method, admission, encode_started.elapsed());
    }
    #[cfg(debug_assertions)]
    let sending_panic_ack = arm_panic
        && encoded
            .as_ref()
            .is_ok_and(|frame| frame.len().saturating_add(1) <= MAX_RPC_FRAME_BYTES);
    let wrote_response = match encoded {
        Ok(frame) if frame.len().saturating_add(1) <= MAX_RPC_FRAME_BYTES => {
            send_response_frame(&mut framed, frame, write_timeout).await
        }
        _ => {
            let fallback = RpcResponse::failure(response.id, undeliverable_response_error());
            match serde_json::to_string(&fallback) {
                Ok(frame) => send_response_frame(&mut framed, frame, write_timeout).await,
                Err(_) => return,
            }
        }
    };
    if wrote_response {
        if let Some(context) = rpc_context.as_ref()
            && context.principal != "unauthenticated"
            && let Some(method) = latency_method
        {
            router.record_rpc_latency(method, accepted_at.elapsed(), store_timing.wait);
        }
    } else {
        let (principal, method) = rpc_context
            .as_ref()
            .map(|context| (context.principal.as_str(), context.method.as_str()))
            .unwrap_or(("unauthenticated", "unavailable"));
        let error = Error::new(
            ErrorCode::RpcResponseWriteFailed,
            "RPC response could not be delivered before the connection ended or its deadline elapsed",
        );
        logging::record(
            &policy,
            "rpc.response_write_failed",
            &[("principal", principal), ("method", method)],
            Some(&error),
        );
    }
    router.response_finished(arm_shutdown);
    #[cfg(debug_assertions)]
    if sending_panic_ack && wrote_response {
        // The one-call client closes after reading its reply. On Windows a
        // successful write alone can leave unread bytes in the named pipe.
        // Give the client a bounded chance to read before dropping the server.
        let _ = timeout(write_timeout, framed.next()).await;
        crate::crash::panic_and_abort();
    }
}

/// Fallback error when a computed response cannot be framed or delivered:
/// the handler already ran, so the request may have committed a write and
/// the effect is unknown, never a pre-admission rejection.
fn undeliverable_response_error() -> RpcError {
    RpcError {
        code: -32603,
        message: "daemon response exceeded the frame limit and was not delivered; the request may have been applied".to_owned(),
        data: Some(json!({"code": "unknown"})),
    }
}

fn decode_request(line: &str) -> std::result::Result<RpcRequest, (Value, RpcError)> {
    let value: Value = serde_json::from_str(line).map_err(|_| {
        (
            Value::Null,
            RpcError {
                code: -32700,
                message: "request is not valid JSON".to_owned(),
                data: Some(json!({"code": "invalid"})),
            },
        )
    })?;
    let Some(object) = value.as_object() else {
        return Err((
            Value::Null,
            RpcError {
                code: -32600,
                message: "JSON-RPC request must be an object".to_owned(),
                data: Some(json!({"code": "invalid"})),
            },
        ));
    };
    let id = object.get("id").cloned().unwrap_or(Value::Null);
    if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Err((
            id,
            RpcError {
                code: -32600,
                message: "JSON-RPC version must be 2.0".to_owned(),
                data: Some(json!({"code": "invalid"})),
            },
        ));
    }
    let request: RpcRequest = serde_json::from_value(value).map_err(|_| {
        (
            id.clone(),
            RpcError {
                code: -32600,
                message: "JSON-RPC request is malformed".to_owned(),
                data: Some(json!({"code": "invalid"})),
            },
        )
    })?;
    if !valid_id(&request.id) || !request.params.is_object() {
        return Err((
            request.id,
            RpcError {
                code: -32600,
                message: "JSON-RPC request requires a scalar id and object params".to_owned(),
                data: Some(json!({"code": "invalid"})),
            },
        ));
    }
    Ok(request)
}

fn redact_schema_strings(policy: &SecretPolicy, value: &mut Value) {
    match value {
        Value::String(text) => *text = policy.redact_text(text),
        Value::Array(values) => {
            for value in values {
                redact_schema_strings(policy, value);
            }
        }
        Value::Object(values) => {
            for value in values.values_mut() {
                redact_schema_strings(policy, value);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

fn rpc_error(mut error: Error, policy: &SecretPolicy, remote: bool) -> RpcError {
    // Log the original error before crossing the wire. Unknown resources are
    // authorization refusals for a remote caller, regardless of lookup order.
    if remote && matches!(error.code, ErrorCode::NotAllowed | ErrorCode::NotFound) {
        error = eliot_core::remote_scope_refusal();
    }
    error.message = policy
        .redact_text(&error.message)
        .chars()
        .take(1_024)
        .collect::<String>()
        .into();
    for diagnostic in error.diagnostics.iter_mut() {
        diagnostic.snapshot.text = policy.redact_text(&diagnostic.snapshot.text);
    }
    if let Some(detail) = error.details.as_mut() {
        detail.field = policy.redact_text(&detail.field);
        redact_schema_strings(policy, &mut detail.expected);
    }
    bound_stderr_diagnostics(&mut error.diagnostics, MAX_STDERR_DIAGNOSTIC_BYTES);
    let code = match error.code.as_str() {
        "unsupported" => -32601,
        "invalid" | "frame_too_large" => -32602,
        _ => -32000,
    };
    let mut data = serde_json::to_value(&error).unwrap_or_else(|_| json!({"code": error.code}));
    if let Some(object) = data.as_object_mut() {
        object.remove("message");
    }
    RpcError {
        code,
        message: *error.message,
        data: Some(data),
    }
}

fn valid_id(id: &Value) -> bool {
    id.is_string() || id.is_number()
}

fn startup_config_failure(error: Error) -> Error {
    let evidence = eliot_client::startup_config_evidence(&error.message);
    error
        .with_where(eliot_client::startup::CONFIG_STARTUP_LOCATION)
        .with_origin(FailureOrigin::Swarm, evidence)
}
