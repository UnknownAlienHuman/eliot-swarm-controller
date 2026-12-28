//! Reclamation of Runtime scratch and retirement of covered journal chains.
use super::*;
use crate::{
    platform::data_dir::{OperatorLock, lock_retention},
    rpc_latency::{RetentionWait, StoreHandle},
};
use eliot_core::api::OwnerWait;
use eliot_core::{AttemptStatus, CommandScope, ExecutionScope};
use serde_json::Value;

pub(super) const RETIREMENT_SUFFIX: &str = ".retiring";
const MAX_PARTS: u64 = 16;
const MAX_RESTORE_POINTS: usize = 16;
const MAX_JOURNAL_PROOF_BYTES: u64 = 512 * 1024 * 1024;
type PartIdentity = (PathBuf, eliot_plugin::FileIdentity, u64, SystemTime);

#[cfg(windows)]
use eliot_store::{ScratchArtifact, ScratchOutcome, ScratchOwner};

pub(crate) const RUNTIME_TEMP_VARIABLES: [&str; 3] = ["TEMP", "TMP", "TMPDIR"];

pub(crate) fn apply_runtime_temp_environment(
    environment: &mut serde_json::Map<String, Value>,
    temp: Option<&str>,
) {
    if let Some(temp) = temp {
        environment.retain(|name, _| {
            !RUNTIME_TEMP_VARIABLES
                .iter()
                .any(|key| name.eq_ignore_ascii_case(key))
        });
        environment.extend(
            RUNTIME_TEMP_VARIABLES.map(|name| (name.to_owned(), Value::String(temp.to_owned()))),
        );
    }
}

/// Create scratch before passing its path to a child. An unknown directory at
/// this name is never adopted, even if its name matches the binding.
pub(crate) async fn prepare_runtime_temp(
    root: &Path,
    binding: &Binding,
    store: &StoreHandle,
) -> Result<Option<String>> {
    #[cfg(not(windows))]
    {
        let _ = (root, binding, store);
        Ok(None)
    }
    #[cfg(windows)]
    {
        use crate::platform::script_file::Directory;
        let plugins = crate::platform::data_dir::ensure_private_data_dir(root.join("plugins"))?;
        let parent = Directory::open(&plugins)?;
        let owner = runtime_owner(binding);
        // Check only this start. A missing marker after maintenance retired it
        // implies the import is already visible to the following Store read.
        let journal = binding.path(&parent.path)?;
        let name = journal
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| restore_gap("Runtime journal name is invalid"))?;
        let marker = format!("{name}{LEGACY_SCRATCH_SUFFIX}");
        let pending = existing_store_file(&parent.path.join(&marker))?;
        let mut active = store.read(|snapshot| snapshot.active_scratch(&owner))?;
        if pending && active.is_none() {
            let import = async {
                let mut file = parent.pinned_file(&marker)?;
                let bytes = crate::platform::script_file::read(&mut file)?;
                import_legacy_receipt(&parent, name, &bytes, store, Some(binding)).await
            }
            .await;
            // Maintenance may have committed and retired the marker between
            // the lookup and open. Never allocate a second path on a miss.
            active = store.read(|snapshot| snapshot.active_scratch(&owner))?;
            if active.is_none() {
                import?;
                return Err(restore_gap(
                    "legacy Runtime scratch import lost its binding",
                ));
            }
        }
        let path = if let Some(row) = active {
            let leaf = runtime_leaf(&parent.path, &row)?;
            if row.artifact.state != "live"
                || Directory::open(&parent.path.join(leaf))?.creation_identity()?
                    != row.artifact.identity
            {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "Runtime scratch changed",
                ));
            }
            row.artifact.path
        } else {
            let leaf = format!("temp-{}", ulid::Ulid::generate());
            let row = store
                .reserve_scratch(owner, &parent.path.join(&leaf))
                .await?;
            let created = parent
                .create_directory(&leaf)
                .and_then(|dir| dir.creation_identity());
            let identity = match created {
                Ok(identity) => identity,
                Err(error) => {
                    store
                        .settle_scratch(
                            &row,
                            ScratchOutcome::Orphan(
                                "Runtime creation did not establish directory identity.",
                            ),
                        )
                        .await?;
                    return Err(error);
                }
            };
            store.bind_scratch(&row, &identity).await?;
            row.artifact.path
        };
        Ok(Some(eliot_core::display_path(&path)))
    }
}

#[cfg(windows)]
pub(super) fn runtime_owner(binding: &Binding) -> ScratchOwner {
    ScratchOwner::Runtime {
        scope: binding.scope.clone(),
        start_op_id: binding.start_op_id.clone(),
        start_rev: binding.start_rev,
    }
}

#[cfg(windows)]
pub(super) fn runtime_directory_name(name: &str) -> bool {
    name.strip_prefix("temp-").is_some_and(|id| {
        id.parse::<ulid::Ulid>()
            .is_ok_and(|parsed| parsed.to_string() == id)
    })
}

#[cfg(windows)]
fn runtime_leaf<'a>(parent: &Path, row: &'a ScratchArtifact) -> Result<&'a str> {
    let path = Path::new(&row.artifact.path);
    let leaf = path
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|name| runtime_directory_name(name))
        .ok_or_else(|| Error::new(ErrorCode::IdentityChanged, "Runtime scratch path changed"))?;
    let same_parent = match (path.parent().and_then(Path::to_str), parent.to_str()) {
        (Some(actual), Some(expected)) => eliot_core::workspace_paths_equal(actual, expected),
        _ => path.parent() == Some(parent),
    };
    if !same_parent {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "Runtime scratch path changed",
        ));
    }
    Ok(leaf)
}

#[derive(PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct RetirementReceipt {
    version: u8,
    binding: Binding,
    covered_backups: BTreeMap<String, String>,
    part_hashes: Vec<String>,
}

#[derive(Default)]
pub(crate) struct RuntimeRetention {
    after: Option<String>,
}

struct RetentionStore<'a> {
    readers: ProjectionReaders,
    writer: &'a StoreHandle,
}

impl RetentionStore<'_> {
    fn wait_matches(&self, name: &str, wait: Option<&OwnerWait>) -> Result<bool> {
        self.readers
            .read(|store| store.runtime_retention_wait_matches(name, wait))
    }

    fn sync_wait(&self, name: &str, wait: Option<&OwnerWait>) -> Result<()> {
        if self.wait_matches(name, wait)? {
            return Ok(());
        }
        self.commit(self.writer.apply(RetentionWait(name, wait)))
    }

    #[cfg(windows)]
    fn settle_scratch(&self, row: &ScratchArtifact, outcome: ScratchOutcome<'_>) -> Result<()> {
        self.commit(self.writer.settle_scratch(row, outcome))
    }

    fn commit(&self, write: impl std::future::Future<Output = Result<()>>) -> Result<()> {
        tokio::runtime::Handle::current()
            .block_on(async { tokio::time::timeout(Duration::from_secs(2), write).await })
            .map_err(|_| Error::new(ErrorCode::Busy, "Store writer is busy"))?
    }
}

pub(crate) fn sweep_runtime_retention(
    root: &Path,
    store: &StoreHandle,
    retention: &mut RuntimeRetention,
    journal_retention_ms: i64,
    policy: &eliot_core::SecretPolicy,
) -> Result<()> {
    let store = &RetentionStore {
        readers: ProjectionReaders::new(root.join("eliot.db")),
        writer: store,
    };
    let after = retention.after.as_deref();
    let pending = store
        .readers
        .read(|s| s.next_runtime_retention_wait(after))?
        .filter(|name| runtime_journal_name(name));
    #[cfg(windows)]
    let scratch = store.readers.read(|snapshot| {
        snapshot.scratch_inventory(eliot_core::api::ArtifactKind::RuntimeScratch)
    })?;
    let plugins = root.join("plugins");
    let needs_directory = pending.is_some();
    #[cfg(windows)]
    let needs_directory = needs_directory || !scratch.is_empty();
    if !needs_directory
        && !plugins
            .try_exists()
            .map_err(|error| io_error("inspect Runtime journal directory", error))?
    {
        return Ok(());
    }
    let plugins = crate::platform::data_dir::ensure_private_data_dir(plugins)?;
    // Discovery only selects candidates. Recheck custody under a fresh transition
    // lock for each unit, leaving the operator free between removals.
    #[cfg(windows)]
    for mut row in scratch {
        if let Err(error) = reclaim_runtime_scratch(root, &plugins, store, &mut row) {
            if error.code == ErrorCode::OperatorBusy {
                continue;
            }
            crate::logging::record(
                policy,
                "daemon.runtime_retention_failed",
                &[("artifact", &row.artifact.id)],
                Some(&error),
            );
            let outcome = match error.code {
                ErrorCode::IdentityChanged | ErrorCode::SourceIntegrity | ErrorCode::NotAllowed => {
                    ScratchOutcome::Orphan("Runtime ownership could not be verified.")
                }
                ErrorCode::ProtectedContent => {
                    ScratchOutcome::Retained("Runtime scratch contains protected content.")
                }
                _ => ScratchOutcome::Retained("Runtime scratch removal is incomplete."),
            };
            if let Err(error) = store.settle_scratch(&row, outcome) {
                crate::logging::record(
                    policy,
                    "daemon.runtime_retention_failed",
                    &[("artifact", &row.artifact.id)],
                    Some(&error),
                );
            }
        }
    }
    // Scratch follows process retirement. Only journal retention is age-based.
    let entries = retention_entries(&plugins, after, pending)?;
    if let Some((name, last_part)) = entries.journal {
        if let Err(error) = settle_journal_retention(
            root,
            &plugins,
            &name,
            last_part,
            store,
            journal_retention_ms,
            policy,
        ) {
            if error.code == ErrorCode::OperatorBusy {
                return Ok(());
            }
            crate::logging::record(
                policy,
                "daemon.runtime_retention_failed",
                &[("runtime_journal", &name)],
                Some(&error),
            );
        }
        retention.after = Some(name);
    } else {
        retention.after = None;
    }
    Ok(())
}

#[cfg(windows)]
fn reclaim_runtime_scratch(
    root: &Path,
    plugins: &Path,
    store: &RetentionStore<'_>,
    row: &mut ScratchArtifact,
) -> Result<()> {
    use crate::platform::script_file::{Directory, cleanup};
    let ScratchOwner::Runtime {
        scope,
        start_op_id,
        start_rev,
    } = &row.owner
    else {
        return Err(restore_gap("Runtime scratch owner is invalid"));
    };
    let binding = Binding {
        scope: scope.clone(),
        start_op_id: start_op_id.clone(),
        start_rev: *start_rev,
    };
    let journal = binding.path(plugins)?;
    let name = journal
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| restore_gap("Runtime journal name is invalid"))?;
    let parent = Directory::open(plugins)?;
    let leaf = runtime_leaf(&parent.path, row)?.to_owned();
    // Preserve the evidence needed to replay a committed legacy import.
    if existing_store_file(&parent.path.join(format!("{name}{LEGACY_SCRATCH_SUFFIX}")))? {
        return Ok(());
    }
    let operator = lock_retention(root)?;
    if !store
        .readers
        .read(|snapshot| runtime_temp_is_closed(snapshot, &binding, name))?
    {
        return Ok(());
    }
    // Never queue for the writer under the operator lock. The exact row and
    // its creation identity fence retries after a partial walk or lost reply.
    let Ok(plan) = store.writer.try_apply(crate::rpc_latency::PlanScratch(row)) else {
        return Ok(());
    };
    *row = plan?;
    let data = crate::platform::data_dir::DataDir::open_existing(root)?;
    cleanup::remove_runtime_temp(&parent, &leaf, &row.artifact.identity, || {
        crate::platform::data_dir::transition_entry(&data).map(drop)
    })?;
    drop(operator);
    store.settle_scratch(row, ScratchOutcome::Removed)
}

#[cfg(windows)]
fn runtime_temp_is_closed(store: &Store, binding: &Binding, name: &str) -> Result<bool> {
    if let ExecutionScope::AgentGeneration {
        agent_id,
        generation,
    } = &binding.scope
    {
        use eliot_core::CommandState;
        let Some(agent) = store.get_agent(agent_id)? else {
            // Only an imported receipt can outlive its Agent. Its Runtime
            // scope is closed, but workspace helpers must still be settled.
            return store.workspace_start_temp_quiescent(agent_id, *generation);
        };
        if agent.generation < *generation
            || (agent.generation == *generation && !agent.state.is_terminal())
            || !store.workspace_start_temp_quiescent(agent_id, *generation)?
        {
            return Ok(false);
        }
        if let Some(start) = store.get_command(&binding.start_op_id)? {
            if matches!(start.state, CommandState::Accepted | CommandState::Queued) {
                return Ok(false);
            }
            // A terminal workspace receipt is committed before a native Runtime
            // could launch. Only the separate workspace helper custody applies.
            if matches!(start.state, CommandState::Failed | CommandState::Cancelled)
                && start.target.as_deref() == Some(agent_id)
                && matches!(start.verb.as_str(), "launch" | "resume")
                && start.outcome.as_ref().is_some_and(|outcome| {
                    outcome["stage"] == "workspace"
                        && outcome["target_generation"].as_i64() == Some(*generation)
                })
            {
                return Ok(true);
            }
        }
    }
    let (start, closed) = restore_runtime_binding(store, binding, name)?;
    if !closed {
        return Ok(false);
    }
    // A parked or lost Attempt can resume only while its Task is nonterminal.
    // Publication can settle the Task without rewriting the parked executor.
    let Some(scope) = start else {
        return Ok(true);
    };
    use eliot_core::api::TaskStatus;
    let stopped = store.task_runtime_intent(&scope)?.is_some_and(|intent| {
        intent.attempt.status == AttemptStatus::Stopped
            // A refused start that never recorded a process will never use
            // its temp again; a replacement start reserves its own.
            || (intent.process_identity.is_none()
                && matches!(
                    intent.dispatch_state,
                    eliot_store::TaskDispatchState::Refused
                        | eliot_store::TaskDispatchState::Superseded
                ))
    });
    Ok(stopped
        || matches!(
            store.task_definition(&scope.task)?.0.status,
            TaskStatus::Done | TaskStatus::Cancelled
        ))
}

fn settle_journal_retention(
    root: &Path,
    plugins: &Path,
    name: &str,
    last_part: Option<u64>,
    store: &RetentionStore<'_>,
    retention_ms: i64,
    policy: &eliot_core::SecretPolicy,
) -> Result<()> {
    let retained_since = fs::symlink_metadata(plugins.join(name))
        .and_then(|metadata| metadata.modified())
        .ok();
    let wait = match retire_chain(root, plugins, name, last_part, store) {
        // A retired journal leaves no wait behind: the Envelope was only the
        // sweep cursor, never an Owner item.
        Ok(()) => return store.sync_wait(name, None),
        Err(error) if error.code == ErrorCode::OperatorBusy => return Err(error),
        Err(error) if error.code == ErrorCode::Busy => return Ok(()),
        Err(error) if retained_since.is_none_or(|since| {
            since.elapsed().unwrap_or_default().as_millis() >= retention_ms.max(0) as u128
        }) =>
        {
            OwnerWait {
                reason: policy.redact_bounded(&format!("Runtime journal {name} is retained. {}", error.message), 1024),
                next_step: "The cleanup sweep will recheck the original Runtime receipts and every rollback backup.".to_owned(),
                next_at_ms: None,
                owner_action: None,
            }
        }
        Err(_) => return Ok(()),
    };
    store.sync_wait(name, Some(&wait))
}

struct RetentionEntries {
    journal: Option<(String, Option<u64>)>,
}

fn retention_entries(
    plugins: &Path,
    after: Option<&str>,
    pending: Option<String>,
) -> Result<RetentionEntries> {
    let mut selected = RetentionEntries {
        journal: pending.map(|name| (name, Some(0))),
    };
    // Prefer names beyond the cursor, wrapping to the first chain in the same scan.
    let wrapped = |base: &str| after.is_some_and(|after| base <= after);
    let entries =
        fs::read_dir(plugins).map_err(|error| io_error("list Runtime journals", error))?;
    for entry in entries {
        let entry = entry.map_err(|error| io_error("enumerate Runtime journals", error))?;
        let file = entry.file_name();
        let Some(name) = file.to_str() else { continue };
        let (base, part) = if let Some(base) = name.strip_suffix(RETIREMENT_SUFFIX)
            && runtime_journal_name(base)
        {
            (base, Some(0))
        } else if let Some(part) = runtime_journal_part(name) {
            part
        } else {
            continue;
        };
        if let Some((chosen, last)) = &mut selected.journal
            && chosen == base
        {
            *last = last
                .zip(part)
                .map(|(previous, number)| previous.max(number));
        } else if selected
            .journal
            .as_ref()
            .is_none_or(|(chosen, _)| (wrapped(base), base) < (wrapped(chosen), chosen.as_str()))
        {
            selected.journal = Some((base.to_owned(), part));
        }
    }
    Ok(selected)
}

fn restore_points(root: &Path) -> Result<BTreeMap<String, [PartIdentity; 2]>> {
    let entries =
        fs::read_dir(root).map_err(|error| io_error("list Store restore points", error))?;
    let mut ids = BTreeMap::new();
    for entry in entries {
        let entry = entry.map_err(|error| io_error("enumerate Store restore points", error))?;
        let file = entry.file_name();
        let Some(id) = file.to_str().and_then(update_backup_id) else {
            continue;
        };
        let Ok(path) = update_backup_path(root, id) else {
            continue;
        };
        if ids.len() == MAX_RESTORE_POINTS {
            return Err(restore_gap(format!(
                "Restore point {id} exceeds the cleanup proof budget"
            )));
        }
        require_detached_backup(&path)?;
        let identity = |path: PathBuf| {
            if !existing_store_file(&path)? {
                return Err(restore_gap(format!("Restore point {id} is incomplete")));
            }
            let file = File::open(&path).map_err(|e| io_error("inspect restore point", e))?;
            file_stamp(&file, path)
        };
        ids.insert(
            id.to_owned(),
            [
                identity(path)?,
                identity(root.join(backup_manifest_name(id)))?,
            ],
        );
    }
    if ids.is_empty() {
        return Err(restore_gap(
            "No completed Store restore point covers the journal",
        ));
    }
    Ok(ids)
}

#[derive(Default)]
struct ReceiptKeys {
    commands: BTreeSet<String>,
    sources: BTreeMap<(String, i64, String), BTreeSet<String>>,
    task_commands: Vec<journal::Sending>,
}

impl ReceiptKeys {
    fn record_batch(&mut self, batch: &Batch) {
        let (owner, generation, source, events) = match batch {
            Batch::Agent { batch, .. } | Batch::Child { batch, .. } => (
                &batch.agent_id,
                batch.generation,
                batch.source.as_str(),
                &batch.events,
            ),
            Batch::Task(batch) => {
                self.commands.insert(batch.scope.op_id.clone());
                (
                    &batch.scope.task,
                    batch.scope.r#gen,
                    "runtime",
                    &batch.events,
                )
            }
        };
        self.sources
            .entry((owner.clone(), generation, source.to_owned()))
            .or_default()
            .extend(events.iter().map(|event| event.native_id.clone()));
    }

    fn revision(&self, store: &Store, binding: &Binding) -> Result<[u8; 32]> {
        store.runtime_retirement_revision(
            &binding.scope,
            &binding.start_op_id,
            &self.commands,
            &self.sources,
        )
    }

    fn recheck(&self, store: &Store, binding: &Binding, revision: [u8; 32]) -> Result<()> {
        let start = require_runtime_exit(store, binding)?;
        let changed = || {
            Error::new(
                ErrorCode::Busy,
                "Runtime receipts changed during cleanup proof",
            )
        };
        if self.revision(store, binding)? != revision {
            return Err(changed());
        }
        // Turn control can depend on a terminal fact outside the start's own source.
        for command in &self.task_commands {
            if !prove_runtime_command(store, binding, start.as_ref(), command, true)? {
                return Err(changed());
            }
        }
        Ok(())
    }
}

fn retire_chain(
    root: &Path,
    plugins: &Path,
    name: &str,
    last_part: Option<u64>,
    store: &RetentionStore<'_>,
) -> Result<()> {
    // Do not start a new proof during an update. This probe grants no
    // authority to mutate; every append and retirement enters separately.
    drop(lock_retention(root)?);
    let last_part = last_part.filter(|part| *part < MAX_PARTS).ok_or_else(|| {
        restore_gap("Runtime journal segment number exceeds the cleanup proof budget")
    })?;
    if existing_store_file(&plugins.join(format!("{name}.quarantine")))? {
        return Err(restore_gap(
            "The journal is quarantined pending restore evidence",
        ));
    }
    let path = plugins.join(name);
    let marker = plugins.join(format!("{name}{RETIREMENT_SUFFIX}"));
    let mut budget = MAX_JOURNAL_PROOF_BYTES;
    let existing = read_receipt(plugins, name)?;
    let resuming = existing.is_some();
    // A disappeared base is harmless only when there is no chain left.
    // Never dismiss a partial chain, quarantine or retirement in progress.
    if !resuming && !existing_store_file(&path)? {
        for part in 0..MAX_PARTS {
            if existing_store_file(&part_path(plugins, name, part))?
                || existing_store_file(&staged_path(plugins, name, part))?
            {
                return Err(restore_gap(
                    "Runtime journal base is missing from a retained chain",
                ));
            }
        }
        return store.sync_wait(name, None);
    }
    // Discovery grants no custody. Compare both files of every restore point
    // again under the operator lock before each ACK or retirement.
    let coverage = restore_points(root)?;
    let recheck_files = |expected: Option<&RetirementReceipt>| {
        // Publishing or replacing a sealed image need not change SQLite.
        if restore_points(root)? != coverage
            || existing_store_file(&plugins.join(format!("{name}.quarantine")))?
            || read_receipt(plugins, name)?.as_ref() != expected
        {
            return Err(Error::new(
                ErrorCode::Busy,
                "Runtime retirement custody changed during proof",
            ));
        }
        Ok(())
    };
    let (receipt, live) = if let Some(receipt) = existing {
        for id in coverage.keys() {
            let point = RuntimeRestorePoint::open(root, id.clone())?;
            require_receipt_coverage(&receipt, id, &point.manifest, &point.store)?;
        }
        (receipt, None)
    } else {
        drop(lock_base(&path)?);
        let hashes = (0..=last_part)
            .map(|part| hash_part(&part_path(plugins, name, part), &mut budget))
            .collect::<Result<_>>()?;
        let reader = Store::open_read_only(&root.join("eliot.db"))?;
        // Collect the exact receipt keys before opening a snapshot. Both
        // journal scans use autocommit reads, never a transaction across I/O.
        let (binding, keys) = {
            let backups = coverage
                .keys()
                .map(|id| RuntimeRestorePoint::open_unverified(root, id.clone()))
                .collect::<Result<Vec<_>>>()?;
            prove_retirement(plugins, name, &reader, &backups, last_part, None)?
                .expect("the discovery scan never repairs ACKs")
        };
        let backups = coverage
            .keys()
            .cloned()
            .map(|id| RuntimeRestorePoint::open(root, id))
            .collect::<Result<Vec<_>>>()?;
        // Fence the verification pass and recheck the same receipts before
        // each ACK and the final retirement marker.
        let revision = keys.revision(&reader, &binding)?;
        drop(keys);
        let begin_repair = |binding: &Binding, keys: &ReceiptKeys| {
            let operator = lock_retention(root)?;
            store
                .readers
                .read(|snapshot| keys.recheck(snapshot, binding, revision))?;
            recheck_files(None)?;
            Ok(operator)
        };
        let Some((binding, keys)) = prove_retirement(
            plugins,
            name,
            &reader,
            &backups,
            last_part,
            Some(&begin_repair),
        )?
        else {
            return store.sync_wait(name, None);
        };
        let receipt = RetirementReceipt {
            version: 1,
            binding,
            covered_backups: backups
                .into_iter()
                .map(|point| (point.id, point.manifest.backup_hash))
                .collect(),
            part_hashes: hashes,
        };
        (receipt, Some((keys, revision)))
    };
    let mut lock = existing_store_file(&path)?
        .then(|| lock_base(&path))
        .transpose()?;
    let proof = Some((&mut budget, lock.as_mut()));
    let identities = verify_parts(plugins, last_part, &receipt, resuming, proof)?;
    let raw = (!resuming)
        .then(|| serde_json::to_vec(&receipt))
        .transpose()
        .map_err(|_| restore_gap("Runtime retirement receipt cannot be encoded"))?;
    // The operator and locked base (or durable marker on retry) fence the
    // transition. Check terminal custody and this chain's exact receipts at
    // one fresh committed boundary before the final file identity checks.
    let operator = lock_retention(root)?;
    store.readers.read(|snapshot| {
        if let Some((keys, revision)) = live.as_ref() {
            keys.recheck(snapshot, &receipt.binding, *revision)
        } else {
            require_runtime_exit(snapshot, &receipt.binding).map(|_| ())
        }
    })?;
    recheck_files(resuming.then_some(&receipt))?;
    if verify_parts(plugins, last_part, &receipt, resuming, None)? != identities {
        return Err(restore_gap(
            "Runtime journal changed after retirement proof",
        ));
    }
    if let Some(raw) = raw {
        replace_file_atomically(plugins, &format!("{name}{RETIREMENT_SUFFIX}"), &raw, true)?;
    }
    // Publish the marker and retire the locked base name as one transition.
    // Later backups see a closed Runtime. Rollback checks the durable marker
    // before opening any chain, even if the base rename did not survive.
    stage_part(plugins, name, 0)?;
    drop(operator);
    // Persist the base rename (also on retry) before deleting any payload.
    sync_directory(plugins)?;
    drop(lock);
    unlink_parts(plugins, name, &marker, &receipt, store)
}

type BeginRepair<'a> = dyn Fn(&Binding, &ReceiptKeys) -> Result<OperatorLock> + 'a;

fn prove_retirement(
    plugins: &Path,
    name: &str,
    store: &Store,
    backups: &[RuntimeRestorePoint],
    last_part: u64,
    begin_repair: Option<&BeginRepair<'_>>,
) -> Result<Option<(Binding, ReceiptKeys)>> {
    let path = plugins.join(name);
    let mut start = None;
    let witness = std::cell::OnceCell::new();
    let keys = std::cell::RefCell::new(ReceiptKeys::default());
    let mut repaired_ack = false;
    Journal::reconcile_restore_guarded(
        &path,
        last_part,
        validate_runtime_journal,
        |binding, record| {
            match record {
                RestoreRecord::Start => {
                    if binding.path(plugins)? != path {
                        return Err(restore_gap(
                            "Runtime journal filename differs from its original binding",
                        ));
                    }
                    start = require_runtime_exit(store, binding)?;
                    for backup in backups {
                        require_runtime_exit(&backup.store, binding)
                            .map_err(|error| backup_blocker(backup, error))?;
                    }
                    keys.borrow_mut()
                        .commands
                        .insert(binding.start_op_id.clone());
                    witness.set(binding.clone()).expect("one journal binding");
                }
                RestoreRecord::Command(command) => {
                    let require = |store| {
                        if !prove_runtime_command(store, binding, start.as_ref(), command, true)? {
                            return Err(restore_gap(format!(
                                "Missing terminal receipt for {} operation {}",
                                command.method, command.op_id
                            )));
                        }
                        Ok(())
                    };
                    require(store)?;
                    for backup in backups {
                        require(&backup.store).map_err(|error| backup_blocker(backup, error))?;
                    }
                    let mut keys = keys.borrow_mut();
                    keys.commands.insert(command.op_id.clone());
                    if start.is_some() && begin_repair.is_some() {
                        keys.task_commands.push(command.clone());
                    }
                }
                RestoreRecord::Source {
                    frame,
                    batch,
                    receipt,
                } => {
                    let (source, id) = runtime_batch_identity(batch);
                    let range = receipt.acknowledged_range();
                    let missing = || {
                        restore_gap(format!(
                            "Missing original Store receipt for source {source} batch {id}"
                        ))
                    };
                    let live_ack = runtime_source_ack(store, start.as_ref(), batch, frame)?
                        .filter(|ack| {
                            range.is_none_or(|range| (ack.first_seq, ack.last_seq) == range)
                        })
                        .ok_or_else(missing)?;
                    for backup in backups {
                        let watermarks = backup.manifest.runtime_sources.as_slice();
                        if !has_runtime_watermark(watermarks, binding, source) {
                            return Err(backup_blocker(
                                backup,
                                restore_gap(format!(
                                    "Missing watermark for source {source} batch {id}"
                                )),
                            ));
                        }
                        let ack = runtime_source_ack(&backup.store, start.as_ref(), batch, frame)
                            .map_err(|error| backup_blocker(backup, error))?;
                        if !ack.is_some_and(|ack| {
                            ack.cursor == live_ack.cursor
                                && ack.first_seq == live_ack.first_seq
                                && ack.last_seq == live_ack.last_seq
                                && ack.last_seq <= backup.manifest.event_high_water
                        }) {
                            return Err(backup_blocker(backup, missing()));
                        }
                    }
                    keys.borrow_mut().record_batch(batch);
                    // A rejection settles delivery only. Covered copies still
                    // need the normal Store proof, and only pending frames
                    // can be repaired with an ACK.
                    if begin_repair.is_some() && matches!(receipt, SourceReceipt::Pending) {
                        repaired_ack = true;
                        return Ok(Some(live_ack));
                    }
                }
            }
            Ok(None)
        },
        || {
            // Journal calls this only after visiting every command and batch.
            let binding = witness.get().expect("verified start");
            let keys = keys.borrow();
            begin_repair.expect("only a verified proof queues ACKs")(binding, &keys)
        },
    )?;
    // ACK repair changes the sealed bytes and requires another sweep.
    if repaired_ack {
        return Ok(None);
    }
    let binding = witness.into_inner().expect("Runtime start was verified");
    let keys = keys.into_inner();
    Ok(Some((binding, keys)))
}

fn require_runtime_exit(store: &Store, binding: &Binding) -> Result<Option<CommandScope>> {
    let identity = format!("{:?}, start {}", binding.scope, binding.start_op_id);
    let start = prove_runtime_start(store, binding, &identity)?;
    let closed = match &binding.scope {
        ExecutionScope::AgentGeneration {
            agent_id,
            generation,
        } => {
            let ended = store.get_agent(agent_id)?.is_some_and(|agent| {
                agent.generation > *generation
                    || (agent.generation == *generation && agent.state.is_terminal())
            });
            ended && store.has_owned_exit_and_reader_drain(agent_id, *generation)?
        }
        ExecutionScope::TaskAttempt { .. } => {
            let scope = start.as_ref().expect("verified Task start");
            store.task_source_runtime(scope)?.as_ref() == Some(scope)
                && store.task_runtime_intent(scope)?.is_some_and(|intent| {
                    intent.attempt.status == AttemptStatus::Stopped
                        && intent.workspace.as_ref().is_some_and(|workspace| {
                            matches!(&workspace.stop_proof, Some(eliot_store::TaskStopProof::ProcessExited { identity, .. })
                                if intent.process_identity.as_ref() == Some(identity))
                        })
                })
        }
    };
    if !closed {
        return Err(restore_gap(format!(
            "Missing terminal custody receipt for {identity}"
        )));
    }
    Ok(start)
}

fn backup_blocker(point: &RuntimeRestorePoint, error: Error) -> Error {
    restore_gap(format!(
        "Restore point {} blocks cleanup. {}",
        point.id, error.message
    ))
}

fn require_receipt_coverage(
    receipt: &RetirementReceipt,
    id: &str,
    manifest: &BackupControlManifest,
    store: &Store,
) -> Result<()> {
    if !receipt.covered_backups.contains_key(id) {
        // An update admitted after the marker can seal another backup before
        // cleanup completes. Apply the same closed-start check on both paths.
        let binding = &receipt.binding;
        let identity = format!("{:?}, start {}", binding.scope, binding.start_op_id);
        let (_, closed) = restore_runtime_binding(store, binding, &identity)?;
        if !closed {
            return Err(restore_gap(format!(
                "Restore point {id} does not prove the Runtime was already retired"
            )));
        }
    } else if receipt.covered_backups.get(id) != Some(&manifest.backup_hash) {
        return Err(restore_gap(format!(
            "Restore point {id} differs from the Runtime retirement receipt"
        )));
    }
    Ok(())
}

pub(super) fn verify_restored_retirement(
    plugins: &Path,
    name: &str,
    last_part: u64,
    id: &str,
    manifest: &BackupControlManifest,
    store: &Store,
) -> Result<bool> {
    let Some(receipt) = read_receipt(plugins, name)? else {
        return Ok(false);
    };
    require_receipt_coverage(&receipt, id, manifest, store)?;
    let mut budget = MAX_JOURNAL_PROOF_BYTES;
    let proof = Some((&mut budget, None));
    verify_parts(plugins, last_part, &receipt, true, proof).map(|_| true)
}

fn read_receipt(plugins: &Path, name: &str) -> Result<Option<RetirementReceipt>> {
    let path = plugins.join(format!("{name}{RETIREMENT_SUFFIX}"));
    if !existing_store_file(&path)? {
        return Ok(None);
    }
    let raw = read_private_bytes(&path, 8 * 1024)?;
    let receipt: RetirementReceipt = serde_json::from_slice(&raw)
        .map_err(|_| restore_gap("Runtime retirement receipt is corrupt"))?;
    if receipt.version != 1
        || receipt.binding.path(plugins)? != plugins.join(name)
        || !(1..=MAX_PARTS as usize).contains(&receipt.part_hashes.len())
        || receipt.covered_backups.is_empty()
    {
        return Err(restore_gap(
            "Runtime retirement receipt has invalid custody",
        ));
    }
    Ok(Some(receipt))
}

fn part_path(plugins: &Path, name: &str, part: u64) -> PathBuf {
    if part == 0 {
        plugins.join(name)
    } else {
        plugins.join(format!("{name}.{part}"))
    }
}

fn staged_path(plugins: &Path, name: &str, part: u64) -> PathBuf {
    plugins.join(format!("{name}{RETIREMENT_SUFFIX}.{part}"))
}

fn charge_bytes(path: &Path, budget: &mut u64) -> Result<()> {
    let length = fs::symlink_metadata(path)
        .map_err(|error| io_error("inspect Runtime cleanup evidence", error))?
        .len();
    *budget = budget
        .checked_sub(length)
        .ok_or_else(|| restore_gap("Runtime cleanup evidence exceeds the proof budget"))?;
    Ok(())
}

fn hash_part(path: &Path, budget: &mut u64) -> Result<String> {
    validate_runtime_journal(path)?;
    charge_bytes(path, budget)?;
    hash_file(path, "hash Runtime journal for cleanup")
}

fn lock_base(path: &Path) -> Result<File> {
    validate_runtime_journal(path)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|error| io_error("open Runtime journal for cleanup lock", error))?;
    file.try_lock()
        .map_err(|_| restore_gap("The original Runtime journal is locked"))?;
    Ok(file)
}

fn file_stamp(file: &File, path: PathBuf) -> Result<PartIdentity> {
    let inspect = |error| io_error("inspect Runtime retirement evidence", error);
    let metadata = file.metadata().map_err(inspect)?;
    Ok((
        path,
        file_identity(file).map_err(inspect)?,
        metadata.len(),
        metadata.modified().map_err(inspect)?,
    ))
}

fn verify_parts(
    plugins: &Path,
    last_part: u64,
    receipt: &RetirementReceipt,
    allow_absent: bool,
    mut proof: Option<(&mut u64, Option<&mut File>)>,
) -> Result<Vec<PartIdentity>> {
    if last_part >= receipt.part_hashes.len() as u64 {
        return Err(restore_gap(
            "Runtime journal gained a segment after retirement proof",
        ));
    }
    let base = receipt.binding.path(plugins)?;
    let name = base
        .file_name()
        .and_then(|name| name.to_str())
        .expect("Runtime journal filename is ASCII");
    let mut identities = Vec::new();
    for (part, hash) in receipt.part_hashes.iter().enumerate() {
        let path = part_path(plugins, name, part as u64);
        let staged = staged_path(plugins, name, part as u64);
        let path = match (existing_store_file(&path)?, existing_store_file(&staged)?) {
            (true, false) => path,
            (false, true) if allow_absent => staged,
            (false, false) if allow_absent => continue,
            _ => {
                return Err(restore_gap(format!(
                    "Runtime segment {part} has ambiguous retirement custody"
                )));
            }
        };
        let opened;
        let file: &File = match proof
            .as_mut()
            .and_then(|(_, lock)| lock.take().filter(|_| part == 0))
        {
            Some(lock) => lock,
            None => {
                opened = File::open(&path).map_err(journal_io)?;
                &opened
            }
        };
        identities.push(file_stamp(file, path.clone())?);
        if let Some((budget, _)) = &mut proof {
            validate_runtime_journal(&path)?;
            charge_bytes(&path, budget)?;
            let mut reader = file;
            reader.rewind().map_err(journal_io)?;
            if hash_reader(reader, "hash Runtime journal for cleanup")? != *hash {
                return Err(restore_gap(format!(
                    "Runtime segment {part} changed after retirement proof"
                )));
            }
        }
    }
    Ok(identities)
}

fn stage_part(plugins: &Path, name: &str, part: u64) -> Result<()> {
    let path = part_path(plugins, name, part);
    if existing_store_file(&path)? {
        let staged = staged_path(plugins, name, part);
        require_absent(&staged)?;
        replace_file(&path, &staged)?;
    }
    Ok(())
}

fn unlink_parts(
    plugins: &Path,
    name: &str,
    marker: &Path,
    receipt: &RetirementReceipt,
    store: &RetentionStore<'_>,
) -> Result<()> {
    for part in 0..receipt.part_hashes.len() as u64 {
        if part != 0 {
            stage_part(plugins, name, part)?;
        }
        let staged = staged_path(plugins, name, part);
        if existing_store_file(&staged)? {
            match fs::remove_file(staged) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(io_error("remove covered Runtime journal segment", error));
                }
            }
        }
    }
    sync_directory(plugins)?;
    // A writer timeout must leave a discoverable marker to retry settlement.
    store.sync_wait(name, None)?;
    match fs::remove_file(marker) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_error("finish Runtime journal retirement", error)),
    }
    sync_directory(plugins)
}
