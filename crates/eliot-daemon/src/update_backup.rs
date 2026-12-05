//! Own the private temporary Store copy and the rollback/admission boundary.
use crate::platform::data_dir::{
    DaemonLock, DataDir, MAX_CONFIG_BYTES, create_new_private_file, open_private_log_file,
    read_private_bytes, replace_file, replace_file_atomically, sync_directory,
    validate_private_file,
};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use eliot_plugin::peer::journal::{self, Batch, Binding, Journal, RestoreRecord};
use eliot_store::{
    RollbackControlFrame, RuntimeSourceWatermark, Store, decode_rollback_control_frame,
    read_rollback_control_coords, renumber_rollback_control_frame, retarget_rollback_control_chain,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use eliot_client::DaemonInfo;

mod retention;
pub(crate) use retention::sweep_runtime_retention;

const CONTROL_LOG: &str = "control.log";
const CONTROL_HEAD: &str = "control.head";
const STORE_REPLACEMENT: &str = "store-replacement";
pub const STORE_REPLACEMENT_PROTOCOL: u8 = 1;
/// Control-journal reader version this release speaks: 0 reads only the
/// frozen previous-release frame shape, 1 also reads adoption frames. The
/// next new frame kind bumps this and gates its own surgery.
pub const CONTROL_READER_VERSION: u8 = 1;
/// Store schema version from which every release reads adoption frames,
/// for previous releases that predate the reader-version advertisement
/// (their release info reports 0). Kept conservative: under-calling a
/// capable release only drops journal frames auditably, while over-calling
/// an incapable one bricks its boot.
pub const ADOPT_CONTROL_SCHEMA_VERSION: i64 = 201;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum StoreReplacementReplay {
    Legacy,
    WithConfig,
}
const RUNTIME_RESTORE: &str = "runtime-restore";

/// Every Task Runtime opens the journal for its original start before spawn.
/// Restore and journal retirement preserve that evidence until a backup can
/// account for the start, so an orphaned segment or marker also fences it.
pub(crate) fn restored_task_start_has_journal(
    root: &Path,
    start: &eliot_core::CommandScope,
) -> Result<bool> {
    let plugins = root.join("plugins");
    let journal = Binding::from(start).path(&plugins)?;
    let name = journal
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| restore_gap("Restored Task start has no Runtime journal filename"))?;
    for path in [
        journal.clone(),
        plugins.join(format!("{name}.1")),
        plugins.join(format!("{name}{}", retention::RETIREMENT_SUFFIX)),
        plugins.join(format!("{name}.quarantine")),
        plugins.join(eliot_core::task_source_pending_name(&start.op_id)),
    ] {
        if existing_store_file(&path)? {
            return Ok(true);
        }
    }
    Ok(false)
}
const BACKUP_MANIFEST_VERSION: u8 = 2;
const MAX_BACKUP_MANIFEST_BYTES: u64 = 64 * 1024 * 1024;
const CONFIG_FILE: &str = "config.toml";
const CONFIG_BACKUP_PREFIX: &str = "config.toml.update-";
const LEGACY_CONFIG_BACKUP_PREFIX: &str = ".config.toml.update-";
const MAX_CONFIG_BACKUP_BYTES: usize = MAX_CONFIG_BYTES * 6 + 1024;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlHead {
    version: u8,
    seq: i64,
    hash: String,
    end: u64,
}

impl ControlHead {
    fn empty() -> Self {
        Self {
            version: 1,
            seq: 0,
            hash: String::new(),
            end: 0,
        }
    }

    fn identifies(&self, position: &(i64, String)) -> bool {
        self.seq == position.0 && self.hash == position.1
    }
}

fn control_gap(message: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorCode::SourceIntegrity,
        format!("Owner control journal: {message}"),
    )
}

fn read_control_head(root: &Path) -> Result<Option<ControlHead>> {
    let path = root.join(CONTROL_HEAD);
    if !existing_store_file(&path)? {
        return Ok(None);
    }
    validate_private_file(&path)?;
    let mut raw = Vec::new();
    File::open(&path)
        .and_then(|file| file.take(1024).read_to_end(&mut raw))
        .map_err(|error| io_error("read control.head", error))?;
    let head: ControlHead =
        serde_json::from_slice(&raw).map_err(|_| control_gap("control.head is unreadable"))?;
    if head.version != 1
        || head.seq < 0
        || (head.seq == 0 && (head.end != 0 || !head.hash.is_empty()))
        || (head.seq > 0 && (head.end == 0 || head.hash.len() != 64))
    {
        return Err(control_gap("control.head has an invalid endpoint"));
    }
    Ok(Some(head))
}

fn write_control_head(root: &Path, head: &ControlHead) -> Result<()> {
    let raw = serde_json::to_vec(head).map_err(|_| control_gap("could not encode control.head"))?;
    replace_file_atomically(root, CONTROL_HEAD, &raw, true)
}

fn journal_io(error: std::io::Error) -> Error {
    io_error("access control.log", error)
}

/// One checked frame is buffered at a time. The separately synced head binds
/// the full prefix, including its endpoint, through the previous-frame hashes.
fn read_control_frame(
    reader: &mut BufReader<&mut File>,
    raw: &mut Vec<u8>,
    end: u64,
) -> Result<()> {
    let remaining = end.saturating_sub(reader.stream_position().map_err(journal_io)?);
    raw.clear();
    reader
        .take(remaining.min(eliot_core::limits::MAX_FRAME_BYTES as u64 + 1))
        .read_until(b'\n', raw)
        .map_err(journal_io)?;
    if raw.pop() != Some(b'\n') {
        return Err(control_gap(
            "control.log ends before the witnessed frame boundary",
        ));
    }
    Ok(())
}

fn control_text(raw: &[u8]) -> Result<&str> {
    std::str::from_utf8(raw).map_err(|_| control_gap("control.log contains a non-UTF-8 frame"))
}

fn check_control_suffix(file: &mut File, start: u64, expected: &[u8]) -> Result<usize> {
    let end = file.metadata().map_err(journal_io)?.len();
    let written = end
        .checked_sub(start)
        .and_then(|bytes| usize::try_from(bytes).ok())
        .filter(|bytes| *bytes <= expected.len())
        .ok_or_else(|| control_gap("control.log length differs from the pending frame boundary"))?;
    file.seek(SeekFrom::Start(start)).map_err(journal_io)?;
    let mut prefix = vec![0; written];
    file.read_exact(&mut prefix).map_err(journal_io)?;
    if prefix != expected[..written] {
        return Err(control_gap(
            "unwitnessed bytes differ from the committed pending frame",
        ));
    }
    Ok(written)
}

/// Called while holding the one Store writer guard. Repeating an interrupted
/// append either completes the exact Store frame or settles an already synced head.
pub(crate) fn drain_task_controls(root: &Path, store: &mut Store) -> Result<()> {
    while let Some((seq, hash, raw)) = store.next_task_control(0)? {
        let watermark = store.task_control_watermark()?;
        let (frame_seq, previous, _, _, _) = Store::task_control_coordinates(&raw)?;
        if Some(seq) != watermark.0.checked_add(1)
            || frame_seq != seq
            || previous != watermark.1
            || eliot_core::task_revision_digest(raw.as_bytes()) != hash
        {
            return Err(control_gap(format!(
                "pending record {seq} is out of Store order"
            )));
        }
        let head = read_control_head(root)?
            .ok_or_else(|| control_gap(format!("control.head is missing before record {seq}")))?;
        let mut file = open_private_log_file(&root.join(CONTROL_LOG))?;
        let mut frame = raw.into_bytes();
        frame.push(b'\n');
        if head.identifies(&watermark) {
            let written = check_control_suffix(&mut file, head.end, &frame)?;
            file.write_all(&frame[written..]).map_err(journal_io)?;
            file.sync_all().map_err(journal_io)?;
            let end = file.stream_position().map_err(journal_io)?;
            write_control_head(
                root,
                &ControlHead {
                    version: 1,
                    seq,
                    hash: hash.clone(),
                    end,
                },
            )?;
        } else if head.seq == seq && head.hash == hash {
            let start = head.end.checked_sub(frame.len() as u64).ok_or_else(|| {
                control_gap(format!("invalid witnessed boundary at record {seq}"))
            })?;
            if check_control_suffix(&mut file, start, &frame)? != frame.len() {
                return Err(control_gap(format!("witnessed record {seq} is incomplete")));
            }
            file.sync_all().map_err(journal_io)?;
            sync_directory(root)?;
        } else {
            return Err(control_gap(format!(
                "control.head and the Store disagree before record {seq}"
            )));
        }
        store.acknowledge_task_control(seq, &hash)?;
    }
    Ok(())
}

/// Boot holds the daemon lock and has admitted no work. Validate the complete
/// witnessed prefix and its relation to the snapshot before replaying anything.
pub(crate) fn recover_task_controls(
    root: &Path,
    store: &mut Store,
    secrets: &eliot_core::SecretPolicy,
) -> Result<()> {
    let watermark = store.task_control_watermark()?;
    let path = root.join(CONTROL_LOG);
    let file_exists = existing_store_file(&path)?;
    let head = match read_control_head(root)? {
        Some(head) => head,
        None if watermark.0 == 0
            && (!file_exists || fs::metadata(&path).map_err(journal_io)?.len() == 0) =>
        {
            let head = ControlHead::empty();
            write_control_head(root, &head)?;
            head
        }
        None => {
            return Err(control_gap(
                "control.head is missing, so the tail endpoint is unknown",
            ));
        }
    };
    if head.seq < watermark.0 || (head.end > 0 && !file_exists) {
        return Err(control_gap(format!(
            "control.log does not reach Store record {} or witnessed record {}",
            watermark.0, head.seq
        )));
    }
    let mut file = open_private_log_file(&path)?;
    let length = file.metadata().map_err(journal_io)?.len();
    if length < head.end {
        return Err(control_gap(format!(
            "control.log is truncated before witnessed record {}",
            head.seq
        )));
    }
    file.rewind().map_err(journal_io)?;
    let mut reader = BufReader::new(&mut file);
    let mut raw = Vec::new();
    let mut hash = String::new();
    let mut last_event = 0;
    let mut replay_event = store.high_water()?;
    let mut replay_from = None;
    let mut pending = store.next_task_control(0)?;
    for seq in 1..=head.seq {
        let offset = reader.stream_position().map_err(journal_io)?;
        read_control_frame(&mut reader, &mut raw, head.end)?;
        let (record, previous, first_boundary, before, after) =
            Store::task_control_coordinates(control_text(&raw)?)?;
        if record != seq || previous != hash || first_boundary < last_event {
            return Err(control_gap(format!(
                "record {seq} breaks journal or Store event order"
            )));
        }
        last_event = after;
        hash = eliot_core::task_revision_digest(&raw);
        if seq == watermark.0 && hash != watermark.1 {
            return Err(control_gap(format!(
                "Store watermark differs at record {seq}"
            )));
        }
        if seq <= watermark.0 {
            continue;
        }
        if let Some((pending_seq, pending_hash, _)) = &pending {
            if *pending_seq != seq || pending_hash != &hash {
                return Err(control_gap(format!(
                    "witnessed record {seq} differs from the Store obligation"
                )));
            }
            pending = store.next_task_control(seq)?;
        } else {
            if replay_event != first_boundary && replay_event != before {
                return Err(control_gap(format!(
                    "record {seq} needs Store events through {before}; ordered evidence ends at {replay_event}"
                )));
            }
            replay_event = after;
            replay_from.get_or_insert(offset);
        }
    }
    if hash != head.hash || reader.stream_position().map_err(journal_io)? != head.end {
        return Err(control_gap(format!(
            "control.log does not match the independent endpoint at record {}",
            head.seq
        )));
    }
    if length > head.end {
        let Some((seq, _, raw)) = pending else {
            return Err(control_gap(format!(
                "bytes after witnessed record {} have no committed Store obligation",
                head.seq
            )));
        };
        if Some(seq) != head.seq.checked_add(1) {
            return Err(control_gap(format!(
                "missing pending record after witnessed record {}",
                head.seq
            )));
        }
        let mut expected = raw.into_bytes();
        expected.push(b'\n');
        check_control_suffix(reader.get_mut(), head.end, &expected)?;
    }
    reader.get_ref().sync_all().map_err(journal_io)?;
    sync_directory(root)?;

    // Settle frames already covered by the independent head without appending
    // them again. A crash during replay leaves an ordinary pending obligation.
    while let Some((seq, hash, _)) = store.next_task_control(0)? {
        if seq > head.seq {
            break;
        }
        store.acknowledge_task_control(seq, &hash)?;
    }
    if let Some(offset) = replay_from {
        reader.seek(SeekFrom::Start(offset)).map_err(journal_io)?;
        while reader.stream_position().map_err(journal_io)? < head.end {
            read_control_frame(&mut reader, &mut raw, head.end)?;
            let raw = control_text(&raw)?;
            let (seq, _, _, _, _) = Store::task_control_coordinates(raw)?;
            store.replay_task_control(raw, secrets).map_err(|error| {
                control_gap(format!(
                    "replay of record {seq} stopped ({})",
                    error.code.as_str()
                ))
            })?;
            store
                .acknowledge_task_control(seq, &eliot_core::task_revision_digest(raw.as_bytes()))?;
        }
    }
    drain_task_controls(root, store)
}

pub fn update_backup_path(root: &Path, id: &str) -> Result<PathBuf> {
    let ulid: ulid::Ulid = id
        .parse()
        .map_err(|_| Error::new(ErrorCode::Invalid, "update id must be a ULID"))?;
    if ulid.to_string() != id {
        return Err(Error::new(
            ErrorCode::Invalid,
            "update id must be a canonical ULID",
        ));
    }
    Ok(root.join(format!(".eliot.db.update-{id}.tmp")))
}

pub fn copy_store_for_update_check(root: &Path, id: &str) -> Result<PathBuf> {
    copy_store_to_private_root(root, root, id)
}

pub fn copy_rollback_store_for_update_check(
    root: &Path,
    backup_id: &str,
    check_id: &str,
) -> Result<PathBuf> {
    let data = DataDir::open_existing(root)?;
    let point = RuntimeRestorePoint::open(data.path(), backup_id.to_owned())?;
    copy_database(data.path(), check_id, &point.store)?;
    update_backup_path(data.path(), check_id)
}

pub(crate) fn copy_store_to_private_root(
    source: &Path,
    destination: &Path,
    id: &str,
) -> Result<PathBuf> {
    let data = DataDir::open_existing(source)?;
    let source = data.path().join("eliot.db");
    if !existing_store_file(&source)? {
        return Err(Error::new(
            ErrorCode::InvalidStore,
            "the source Store is missing",
        ));
    }
    let target = DataDir::open_existing(destination)?;
    let store = Store::open_read_only(&source)?;
    copy_database(target.path(), id, &store)?;
    update_backup_path(target.path(), id)
}

pub fn verify_update_backup(root: &Path, id: &str) -> Result<()> {
    let point = RuntimeRestorePoint::open(root, id.to_owned())?;
    adopt_legacy_config_backup(root, id, &point.manifest.backup_hash)?;
    ConfigBackup::read_for_store(
        &root.join(config_backup_name(id)),
        &point.manifest.backup_hash,
    )?;
    Ok(())
}

pub fn verify_update_unpublished(
    root: &Path,
    previous: &DaemonInfo,
    lock: &DaemonLock,
) -> Result<()> {
    DataDir::open_existing(root)?.check_lock(lock)?;
    require_unpublished_candidate(root, previous)
}

pub fn complete_legacy_update_backup(
    root: &Path,
    id: &str,
    previous: &DaemonInfo,
    lock: &DaemonLock,
) -> Result<()> {
    verify_update_unpublished(root, previous, lock)?;
    let point = RuntimeRestorePoint::open(root, id.to_owned())?;
    adopt_legacy_config_backup(root, id, &point.manifest.backup_hash)?;
    let config_path = root.join(config_backup_name(id));
    if !existing_store_file(&config_path)? {
        write_config_backup(root, id, &point.manifest.backup_hash)?;
    }
    ConfigBackup::read_for_store(&config_path, &point.manifest.backup_hash)?;
    Ok(())
}

pub fn check_update_store_copy(path: &Path) -> Result<()> {
    let id = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(update_backup_id)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "expected an update Store copy"))?;
    let root = path
        .parent()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "Store copy has no parent"))?;
    update_backup_path(root, id)?;
    validate_private_file(path)?;
    drop(Store::open(path)?);
    let migrated = Store::open_read_only(path)?;
    migrated.high_water()?;
    migrated.list_agents(None, 1)?;
    Ok(())
}

pub(crate) fn create(root: &Path, id: &str, store: &Store) -> Result<()> {
    copy_database(root, id, store)?;
    let result = (|| {
        let path = update_backup_path(root, id)?;
        let manifest = BackupControlManifest::read_snapshot(&path, BACKUP_MANIFEST_VERSION)?;
        let raw = serde_json::to_vec(&manifest)
            .map_err(|_| control_gap("could not encode backup manifest"))?;
        if raw.len() as u64 > MAX_BACKUP_MANIFEST_BYTES {
            return Err(Error::new(
                ErrorCode::BackupIntegrity,
                "Store backup manifest exceeds its size limit",
            ));
        }
        write_config_backup(root, id, &manifest.backup_hash)?;
        // Atomic publication of this fsynced manifest completes the backup.
        replace_file_atomically(root, &backup_manifest_name(id), &raw, true)
    })();
    if let Err(error) = result {
        return match discard_update_backup(root, id) {
            Ok(()) => Err(error),
            Err(cleanup) => Err(Error::new(
                error.code,
                format!("{}; Store backup cleanup failed: {cleanup}", error.message),
            )),
        };
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BackupControlManifest {
    version: u8,
    backup_hash: String,
    event_high_water: i64,
    control_seq: i64,
    control_hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    runtime_sources: Option<Vec<RuntimeSourceWatermark>>,
}

impl BackupControlManifest {
    fn read(path: &Path) -> Result<Self> {
        validate_private_file(path)?;
        let mut raw = Vec::new();
        File::open(path)
            .and_then(|file| {
                file.take(MAX_BACKUP_MANIFEST_BYTES + 1)
                    .read_to_end(&mut raw)
            })
            .map_err(|error| io_error("read Store backup manifest", error))?;
        if raw.len() as u64 > MAX_BACKUP_MANIFEST_BYTES {
            return Err(Error::new(
                ErrorCode::BackupIntegrity,
                "Store backup manifest exceeds its size limit",
            ));
        }
        serde_json::from_slice(&raw)
            .map_err(|_| Error::new(ErrorCode::BackupIntegrity, "invalid Store backup manifest"))
    }

    fn read_snapshot(path: &Path, version: u8) -> Result<Self> {
        if !matches!(version, 1 | BACKUP_MANIFEST_VERSION) {
            return Err(Error::new(
                ErrorCode::BackupIntegrity,
                "unsupported Store backup manifest version",
            ));
        }
        let boundary = Store::backup_boundary(path, version == BACKUP_MANIFEST_VERSION)?;
        Ok(Self {
            version,
            backup_hash: hash_file(path, "hash Store backup")?,
            event_high_water: boundary.event_high_water,
            control_seq: boundary.control_seq,
            control_hash: boundary.control_hash,
            runtime_sources: boundary.runtime_sources,
        })
    }
}

fn hash_file(path: &Path, operation: &str) -> Result<String> {
    let file = File::open(path).map_err(|error| io_error(operation, error))?;
    hash_reader(file, operation)
}

fn hash_reader(reader: impl Read, operation: &str) -> Result<String> {
    let mut reader = BufReader::new(reader);
    let mut sha = Sha256::new();
    loop {
        let chunk = reader
            .fill_buf()
            .map_err(|error| io_error(operation, error))?;
        if chunk.is_empty() {
            break;
        }
        sha.update(chunk);
        let length = chunk.len();
        reader.consume(length);
    }
    Ok(sha
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

fn backup_manifest_name(id: &str) -> String {
    format!("control-backup-{id}.json")
}

fn write_config_backup(root: &Path, id: &str, store_hash: &str) -> Result<()> {
    let config = ConfigBackup::capture(root, store_hash)?;
    let bytes = serde_json::to_vec(&config)
        .map_err(|_| restore_gap("could not encode the config.toml backup"))?;
    replace_file_atomically(root, &config_backup_name(id), &bytes, true)
}

fn config_backup_name(id: &str) -> String {
    format!("{CONFIG_BACKUP_PREFIX}{id}.json")
}

/// Dotted snapshot name sealed by releases before the rename. Adopted on
/// read (validated, then moved to the current name), never written.
fn legacy_config_backup_name(id: &str) -> String {
    format!("{LEGACY_CONFIG_BACKUP_PREFIX}{id}.json")
}

/// Adopt a dotted config snapshot sealed before the rename: validate its
/// bytes against the manifest hash, publish them under the current name,
/// then remove the legacy file. Returns whether an adoption happened. A
/// missing legacy file is not an error; an invalid one fails loud so a
/// corrupt snapshot can never back a restore.
fn adopt_legacy_config_backup(root: &Path, id: &str, store_hash: &str) -> Result<bool> {
    if existing_store_file(&root.join(config_backup_name(id)))? {
        return Ok(false);
    }
    let legacy = root.join(legacy_config_backup_name(id));
    if !existing_store_file(&legacy)? {
        return Ok(false);
    }
    let bytes = read_private_bytes(&legacy, MAX_CONFIG_BACKUP_BYTES)?;
    ConfigBackup::decode(&bytes, store_hash)?;
    replace_file_atomically(root, &config_backup_name(id), &bytes, true)?;
    fs::remove_file(&legacy).map_err(|error| io_error("remove legacy config snapshot", error))?;
    sync_directory(root)?;
    Ok(true)
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigBackup {
    store_hash: String,
    config_hash: Option<String>,
    config: Option<String>,
}

impl ConfigBackup {
    fn capture(root: &Path, store_hash: &str) -> Result<Self> {
        let path = root.join(CONFIG_FILE);
        let config = if existing_store_file(&path)? {
            let bytes = read_private_bytes(&path, MAX_CONFIG_BYTES).map_err(|error| {
                Error::new(
                    error.code,
                    format!("Cannot back up config.toml: {}", error.message),
                )
            })?;
            Some(
                String::from_utf8(bytes)
                    .map_err(|_| restore_gap("config.toml is not valid UTF-8"))?,
            )
        } else {
            None
        };
        let config_hash = config
            .as_deref()
            .map(|source| eliot_core::task_revision_digest(source.as_bytes()));
        Ok(Self {
            store_hash: store_hash.to_owned(),
            config_hash,
            config,
        })
    }

    fn read_for_store(path: &Path, store_hash: &str) -> Result<(Self, String)> {
        let bytes = read_private_bytes(path, MAX_CONFIG_BACKUP_BYTES)?;
        Self::decode(&bytes, store_hash)
    }

    fn decode(bytes: &[u8], store_hash: &str) -> Result<(Self, String)> {
        let backup: Self = serde_json::from_slice(bytes)
            .map_err(|_| restore_gap("invalid config.toml rollback backup"))?;
        if backup.store_hash != store_hash
            || backup
                .config
                .as_ref()
                .is_some_and(|source| source.len() > MAX_CONFIG_BYTES)
            || backup.config_hash
                != backup
                    .config
                    .as_ref()
                    .map(|source| eliot_core::task_revision_digest(source.as_bytes()))
        {
            return Err(restore_gap(
                "config.toml backup does not match the retained Store backup",
            ));
        }
        Ok((backup, eliot_core::task_revision_digest(bytes)))
    }

    fn restore(&self, root: &Path) -> Result<()> {
        let path = root.join(CONFIG_FILE);
        let present = existing_store_file(&path)?;
        if let Some(config) = &self.config {
            replace_file_atomically(root, CONFIG_FILE, config.as_bytes(), true)
        } else if present {
            fs::remove_file(path).map_err(|error| io_error("restore absent config.toml", error))?;
            sync_directory(root)
        } else {
            Ok(())
        }
    }
}

fn verified_backup_manifest(root: &Path, id: &str, backup: &Path) -> Result<BackupControlManifest> {
    let manifest = BackupControlManifest::read(&root.join(backup_manifest_name(id)))?;
    if manifest != BackupControlManifest::read_snapshot(backup, manifest.version)? {
        return Err(Error::new(
            ErrorCode::BackupIntegrity,
            "Store backup differs from its manifest",
        ));
    }
    Ok(manifest)
}

struct RuntimeRestorePoint {
    id: String,
    store: Store,
    manifest: BackupControlManifest,
}

impl RuntimeRestorePoint {
    fn open(root: &Path, id: String) -> Result<Self> {
        let read_point = || -> Result<_> {
            let path = update_backup_path(root, &id)?;
            validate_private_file(&path)?;
            for suffix in ["-wal", "-shm", "-journal"] {
                let mut sidecar = path.as_os_str().to_owned();
                sidecar.push(suffix);
                require_absent(Path::new(&sidecar))?;
            }
            if !existing_store_file(&root.join(backup_manifest_name(&id)))? {
                return Err(restore_gap("no Runtime coverage manifest"));
            }
            let manifest = verified_backup_manifest(root, &id, &path)?;
            if manifest.runtime_sources.is_none() {
                return Err(restore_gap("no Runtime source watermarks"));
            }
            Ok((Store::open_read_only(&path)?, manifest))
        };
        let (store, manifest) = read_point().map_err(|error| {
            restore_gap(format!(
                "restore point {id} blocks retention cleanup. {}",
                error.message
            ))
        })?;
        Ok(Self {
            id,
            store,
            manifest,
        })
    }
}

fn update_backup_id(name: &str) -> Option<&str> {
    name.strip_prefix(".eliot.db.update-")?.strip_suffix(".tmp")
}

fn update_backup_manifest_id(name: &str) -> Option<&str> {
    name.strip_prefix("control-backup-")?.strip_suffix(".json")
}

fn config_backup_id(name: &str) -> Option<&str> {
    name.strip_prefix(CONFIG_BACKUP_PREFIX)
        .or_else(|| name.strip_prefix(LEGACY_CONFIG_BACKUP_PREFIX))?
        .strip_suffix(".json")
}

/// Check restore evidence before ordinary restart recovery can replay a source
/// or publish the daemon endpoint. A source frame proves what was offered;
/// a Store receipt proves what actually committed and where it committed.
pub(crate) fn recover_runtime_restore(
    root: &Path,
    store: &mut Store,
    policy: &eliot_core::SecretPolicy,
) -> Result<()> {
    let marker = root.join(RUNTIME_RESTORE);
    if !existing_store_file(&marker)? {
        return Ok(());
    }
    let id = match recover_runtime_restore_inner(root, &marker, store) {
        Ok(id) => id,
        Err(error) => {
            let wait = eliot_core::api::OwnerWait {
                reason: policy.redact_bounded(&error.message, 1024),
                next_step: "Dispatch stays closed. Startup will recheck the retained restore evidence.".to_owned(),
                next_at_ms: None,
                owner_action: Some("Preserve the Runtime journals. Restore a matching Store backup or WAL with the original start and committed source receipts, then restart Swarm.".to_owned()),
            };
            store.sync_runtime_restore_wait(Some(&wait), crate::common::now_ms())?;
            return Err(Error::new(
                error.code,
                format!("{} {}", wait.reason, wait.next_step),
            ));
        }
    };
    store.sync_runtime_restore_wait(None, crate::common::now_ms())?;
    fs::remove_file(marker).map_err(|error| io_error("finish Runtime restore", error))?;
    sync_directory(root)?;
    discard_update_backup(root, &id)
}

fn recover_runtime_restore_inner(root: &Path, marker: &Path, store: &Store) -> Result<String> {
    let id = read_runtime_restore_id(marker)?;
    if existing_store_file(&update_backup_path(root, &id)?)? {
        return Err(restore_gap(
            "Store replacement for the Runtime restore did not complete",
        ));
    }
    let manifest = BackupControlManifest::read(&root.join(backup_manifest_name(&id)))?;
    let sources = store.runtime_source_watermarks()?;
    let (control_seq, control_hash) = store.task_control_watermark()?;
    if manifest.version != BACKUP_MANIFEST_VERSION
        || manifest.runtime_sources.as_ref() != Some(&sources)
        || store.high_water()? != manifest.event_high_water
        || control_seq != manifest.control_seq
        || control_hash != manifest.control_hash
    {
        return Err(restore_gap(
            "restored Store does not match the Runtime source backup boundary",
        ));
    }
    let plugins = root.join("plugins");
    if !plugins
        .try_exists()
        .map_err(|error| io_error("inspect Runtime journal folder", error))?
    {
        return Ok(id);
    }
    let plugins = crate::platform::data_dir::ensure_private_data_dir(&plugins)?;
    let mut journals = BTreeMap::new();
    for entry in fs::read_dir(&plugins).map_err(|error| io_error("list Runtime journals", error))? {
        let entry = entry.map_err(|error| io_error("enumerate Runtime journals", error))?;
        let file = entry.file_name();
        let Some(name) = file.to_str() else { continue };
        if legacy_task_source_name(name) {
            journals.entry(name.to_owned()).or_insert(Some(0));
        } else if let Some(base) = name.strip_suffix(retention::RETIREMENT_SUFFIX)
            && runtime_journal_name(base)
        {
            journals.entry(base.to_owned()).or_insert(Some(0));
        } else if let Some((base, part)) = runtime_journal_part(name) {
            let last = journals.entry(base.to_owned()).or_insert(Some(0));
            *last = last
                .zip(part)
                .map(|(previous, number)| previous.max(number));
        }
        if let Some(original) = name.strip_suffix(".quarantine")
            && (runtime_journal_name(original) || legacy_task_source_name(original))
            && !existing_store_file(&plugins.join(original))?
            && !existing_store_file(
                &plugins.join(format!("{original}{}", retention::RETIREMENT_SUFFIX)),
            )?
        {
            return Err(restore_gap(format!(
                "Quarantined Runtime journal {original} is missing"
            )));
        }
    }
    for (name, last_part) in journals {
        let recovered = if legacy_task_source_name(&name) {
            Err(restore_gap(
                "Legacy Task source has no ordered restore receipt",
            ))
        } else if let Some(last_part) = last_part {
            retention::verify_restored_retirement(&plugins, &name, last_part, &id, &manifest, store)
                .and_then(|retired| {
                    if retired {
                        return Ok(());
                    }
                    recover_runtime_journal(
                        &plugins.join(&name),
                        last_part,
                        manifest.event_high_water,
                        store,
                    )
                })
        } else {
            Err(restore_gap("Runtime journal segment number is invalid"))
        };
        if let Err(error) = recovered {
            // Quarantine in place. Retaining the original bytes and pathname
            // keeps the evidence available for an exact subsequent restore.
            replace_file_atomically(
                &plugins,
                &format!("{name}.quarantine"),
                error.code.as_str().as_bytes(),
                true,
            )?;
            return Err(restore_gap(format!(
                "Runtime journal {name} is quarantined. {}",
                error.message
            )));
        }
        let quarantine = plugins.join(format!("{name}.quarantine"));
        if existing_store_file(&quarantine)? {
            validate_private_file(&quarantine)?;
            fs::remove_file(quarantine)
                .map_err(|error| io_error("close Runtime journal quarantine", error))?;
            sync_directory(&plugins)?;
        }
    }
    Ok(id)
}

fn recover_runtime_journal(
    path: &Path,
    last_part: u64,
    high_water: i64,
    store: &Store,
) -> Result<()> {
    let retention_floor = store.retention_watermark()?;
    let mut start = None;
    let mut closed = false;
    let mut identity = String::new();
    Journal::reconcile_restore(
        path,
        last_part,
        validate_runtime_journal,
        |binding, record| match record {
            RestoreRecord::Start => {
                identity = format!("{:?}, start {}", binding.scope, binding.start_op_id);
                if binding.path(path.parent().expect("journal has a parent"))? != path {
                    return Err(restore_gap(format!(
                        "journal filename differs from its binding ({identity})"
                    )));
                }
                (start, closed) = restore_runtime_binding(store, binding, &identity)?;
                Ok(None)
            }
            RestoreRecord::Command(command) => {
                if !closed
                    && !prove_runtime_command(store, binding, start.as_ref(), command, false)?
                {
                    return Err(restore_gap(format!(
                        "backup cannot prove original dispatch of {} ({identity}, operation {})",
                        command.method, command.op_id,
                    )));
                }
                Ok(None)
            }
            RestoreRecord::Source { batch, range } => {
                let (source, batch_id) = runtime_batch_identity(batch);
                let missing_receipt = || {
                    restore_gap(format!(
                        "backup cannot prove source {source} batch {batch_id} at its original Store position ({identity})"
                    ))
                };
                if range.is_some_and(|(_, last)| last > high_water) {
                    return Err(missing_receipt());
                }
                if closed {
                    // The backup already revoked this publisher and settled
                    // process custody. Leave any unacknowledged frame intact.
                    return Ok(None);
                }
                if let Some(ack) = runtime_source_ack(store, start.as_ref(), batch)?.filter(|ack| {
                    ack.last_seq <= high_water
                        && range.is_none_or(|expected| expected == (ack.first_seq, ack.last_seq))
                }) {
                    return Ok(Some(ack));
                }
                if let Some((first, last)) = range
                    && first > 0
                    && last <= retention_floor
                    && store
                        .read_retained_events(first - 1, 1, Some(last))?
                        .is_empty()
                {
                    // The journal ACK identifies the original Store span.
                    // A zero-event ACK cannot prove the source cursor at backup.
                    return Ok(None);
                }
                Err(missing_receipt())
            }
        },
    )
}

fn restore_runtime_binding(
    store: &Store,
    binding: &Binding,
    identity: &str,
) -> Result<(Option<eliot_core::CommandScope>, bool)> {
    use eliot_core::{AttemptStatus, ExecutionScope, NativeWorkEvidence};
    if let ExecutionScope::AgentGeneration {
        agent_id,
        generation,
    } = &binding.scope
        && binding.start_rev.is_none()
    {
        let ended = store.get_agent(agent_id)?.is_some_and(|agent| {
            agent.generation > *generation
                || (agent.generation == *generation && agent.state.is_terminal())
        });
        let closed = ended && store.has_retired_runtime_custody(agent_id, *generation)?;
        let start = store.generation_start_command(agent_id, *generation)?;
        if start
            .as_ref()
            .is_some_and(|start| agent_start_matches(start, binding))
            || (closed && start.is_none())
        {
            return Ok((None, closed));
        }
        return Err(restore_gap(format!(
            "backup is missing the original start binding ({identity})"
        )));
    }
    let start = prove_runtime_start(store, binding, identity)?;
    let Some(intent) = start
        .as_ref()
        .map(|scope| store.task_runtime_intent(scope))
        .transpose()?
        .flatten()
    else {
        return Ok((start, false));
    };
    let closed = match intent.attempt.status {
        AttemptStatus::Lost => intent.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent,
        AttemptStatus::Parked | AttemptStatus::Stopped => {
            intent
                .workspace
                .is_some_and(|workspace| match workspace.stop_proof {
                    Some(eliot_store::TaskStopProof::ProcessExited { identity, .. }) => {
                        intent.process_identity.as_ref() == Some(&identity)
                    }
                    Some(eliot_store::TaskStopProof::ConfirmedAbsent { .. }) => {
                        intent.attempt.native_work == NativeWorkEvidence::ConfirmedAbsent
                    }
                    None => false,
                })
        }
        _ => false,
    };
    Ok((start, closed))
}

fn has_runtime_watermark(
    sources: &[RuntimeSourceWatermark],
    binding: &Binding,
    source: &str,
) -> bool {
    sources.iter().any(|entry| {
        entry.scope == binding.scope
            && entry.start_op_id == binding.start_op_id
            && entry.start_rev == binding.start_rev
            && entry.source == source
    })
}

fn runtime_batch_identity(batch: &Batch) -> (&str, &str) {
    match batch {
        Batch::Agent { batch, .. } | Batch::Child { batch, .. } => (&batch.source, &batch.batch_id),
        Batch::Task(batch) => ("runtime", &batch.batch_id),
    }
}

fn runtime_source_ack(
    store: &Store,
    start: Option<&eliot_core::CommandScope>,
    batch: &Batch,
) -> Result<Option<eliot_core::BatchAck>> {
    match batch {
        Batch::Agent { batch, refused } => store.restore_agent_source_ack(
            &eliot_store::PreparedSourceBatch::from_source_journal(batch.clone(), refused.clone())?,
            None,
        ),
        Batch::Child {
            producer:
                eliot_core::ExecutionScope::AgentGeneration {
                    agent_id,
                    generation,
                },
            batch,
        } => store.restore_agent_source_ack(
            &eliot_store::PreparedSourceBatch::from_source_journal(batch.clone(), Vec::new())?,
            Some((agent_id, *generation)),
        ),
        Batch::Child { .. } => Err(restore_gap("Child source lacks an Agent producer binding")),
        Batch::Task(batch) => store.restore_task_source_ack(
            start.ok_or_else(|| restore_gap("Task journal lacks a Task start"))?,
            batch.clone(),
        ),
    }
}

fn validate_runtime_journal(path: &Path) -> Result<()> {
    if !existing_store_file(path)? {
        return Err(restore_gap("Runtime journal is missing its base file"));
    }
    // Runtime journals are created inside the already verified private
    // plugins directory and have its inherited owner-only DACL on Windows.
    #[cfg(windows)]
    return crate::platform::windows::validate_store_file(path);
    #[cfg(not(windows))]
    return validate_private_file(path);
}

fn prove_runtime_start(
    store: &Store,
    binding: &Binding,
    identity: &str,
) -> Result<Option<eliot_core::CommandScope>> {
    use eliot_core::ExecutionScope;
    match (&binding.scope, binding.start_rev) {
        (
            ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            },
            None,
        ) => {
            if store
                .generation_start_command(agent_id, *generation)?
                .is_some_and(|start| agent_start_matches(&start, binding))
            {
                return Ok(None);
            }
        }
        (
            ExecutionScope::TaskAttempt {
                task_id,
                r#gen,
                attempt_id,
            },
            Some(rev),
        ) => {
            let scope = eliot_core::CommandScope {
                op_id: binding.start_op_id.clone(),
                task: task_id.clone(),
                rev,
                r#gen: *r#gen,
                attempt_id: attempt_id.clone(),
            };
            if store.task_runtime_intent(&scope)?.is_some_and(|intent| {
                intent.intent_kind == eliot_store::TaskIntentKind::Start
                    && intent.dispatch_state != eliot_store::TaskDispatchState::Planned
            }) {
                return Ok(Some(scope));
            }
        }
        _ => {}
    }
    Err(restore_gap(format!(
        "backup is missing the original start binding ({identity})"
    )))
}

fn agent_start_matches(start: &eliot_core::Command, binding: &Binding) -> bool {
    start.id == binding.start_op_id
        && !matches!(
            start.state,
            eliot_core::CommandState::Accepted | eliot_core::CommandState::Queued
        )
}

fn prove_runtime_command(
    store: &Store,
    binding: &Binding,
    start: Option<&eliot_core::CommandScope>,
    command: &journal::Sending,
    terminal: bool,
) -> Result<bool> {
    use eliot_core::{CommandState, ExecutionScope};
    use eliot_store::{TaskDispatchState, TaskIntentKind};
    if let ExecutionScope::AgentGeneration {
        agent_id,
        generation,
    } = &binding.scope
    {
        return Ok(store.get_command(&command.op_id)?.is_some_and(|record| {
            let method_matches = match command.method.as_str() {
                "agent.start"
                | "native.unarchive"
                | "agent.start.continue"
                | "runtime.deadline.daemon_loss" => {
                    record.id == binding.start_op_id
                        && matches!(record.verb.as_str(), "launch" | "resume")
                }
                "agent.stop" => record.verb == "stop",
                "agent.command" => !matches!(record.verb.as_str(), "launch" | "resume"),
                // These are local consequences of an admitted send. Proving
                // the dispatch keeps its journal intent without settling it.
                "runtime.deadline.interrupt" | "runtime.deadline.unbound_turn" => {
                    record.verb == "send"
                }
                _ => false,
            };
            method_matches
                && record.target.as_ref() == Some(agent_id)
                && record.generation == Some(*generation)
                && if terminal {
                    record.state == CommandState::Applied && record.outcome.is_some()
                } else {
                    !matches!(record.state, CommandState::Accepted | CommandState::Queued)
                }
        }));
    }
    let Some(start) = start else { return Ok(false) };
    let witnessed = |state| {
        if terminal {
            matches!(
                state,
                TaskDispatchState::Applied | TaskDispatchState::ConfirmedAbsent
            )
        } else {
            !matches!(
                state,
                TaskDispatchState::Planned | TaskDispatchState::Superseded
            )
        }
    };
    if command.method == "task.initial_send" {
        if let Some(rev) = command.rev
            && let Some(proven) = store.prove_task_correction_dispatch(
                start,
                &command.op_id,
                rev,
                command.digest(),
                terminal,
            )?
        {
            return Ok(proven);
        }
        return Ok(store.task_runtime_intent(start)?.is_some_and(|intent| {
            intent.initial_turn_op_id.as_ref() == Some(&command.op_id)
                && intent.initial_turn_state.is_some_and(witnessed)
        }));
    }
    // Prove the original intent and rebuild its exact native parameters.
    // The sending frame itself does not prove a terminal turn outcome.
    if command.method == "turn/interrupt" {
        let Some(rev) = command.rev else {
            return Ok(false);
        };
        let Some(thread_id) = store
            .task_runtime_intent(start)?
            .and_then(|intent| intent.native_ref)
        else {
            return Ok(false);
        };
        let turn_id =
            if let Some(admission) = store.task_turn_admission(&start.task, &command.op_id)? {
                let Some(turn) = admission.interrupt_turn(start, rev) else {
                    return Ok(false);
                };
                if terminal {
                    let receipt = store.task_turn_control_receipt(&admission, None)?;
                    if receipt.terminal_outcome.is_none()
                        && receipt.state == eliot_core::api::TaskTurnControlState::Unknown
                    {
                        return Ok(false);
                    }
                }
                turn.to_owned()
            } else {
                let Some((kind, fact_rev, data)) =
                    store.restore_task_source_fact(start, &command.op_id)?
                else {
                    return Ok(false);
                };
                if kind != "turn.notice" {
                    return Ok(false);
                }
                match data["code"].as_str() {
                    Some("task_budget_wall_exhausted" | "runtime_deadline") if rev == fact_rev => {}
                    Some("task_shutdown_interrupt") => {
                        let scope = eliot_core::CommandScope {
                            op_id: command.op_id.clone(),
                            rev,
                            ..start.clone()
                        };
                        if serde_json::from_value::<eliot_core::CommandScope>(data["stop"].clone())
                            .ok()
                            .as_ref()
                            != Some(&scope)
                            || !store.task_runtime_intent(&scope)?.is_some_and(|intent| {
                                intent.intent_kind == TaskIntentKind::Stop
                                    && witnessed(intent.dispatch_state)
                            })
                        {
                            return Ok(false);
                        }
                    }
                    _ => return Ok(false),
                }
                let Some(turn) = data["turn_id"].as_str().filter(|turn| !turn.is_empty()) else {
                    return Ok(false);
                };
                turn.to_owned()
            };
        let expected = journal::digest(&serde_json::json!({
            "threadId": thread_id,
            "turnId": turn_id,
        }))?;
        if expected == *command.digest() {
            return Ok(true);
        }
        // Pre-#1728 Muse journals spelled the same values
        // {native_ref, turn_id}. Accept the legacy digest so backups taken
        // before the rename still restore; the two spellings hash
        // differently, so each record matches exactly one shape while the
        // bound values stay exact either way.
        let legacy = journal::digest(&serde_json::json!({
            "native_ref": thread_id,
            "turn_id": turn_id,
        }))?;
        return Ok(legacy == *command.digest());
    }
    let Some(rev) = command.rev else {
        return Ok(false);
    };
    if command.method == "task.turn_control" {
        let Some(admission) = store.task_turn_admission(&start.task, &command.op_id)? else {
            return Ok(false);
        };
        return Ok(admission.proves_dispatch(start, rev, command.digest())
            && (!terminal
                || store.task_turn_control_receipt(&admission, None)?.state
                    != eliot_core::api::TaskTurnControlState::Unknown));
    }
    let scope = eliot_core::CommandScope {
        op_id: command.op_id.clone(),
        rev,
        ..start.clone()
    };
    let kind = match command.method.as_str() {
        "task.start" => TaskIntentKind::Start,
        "task.stop" => TaskIntentKind::Stop,
        "task.revision_changed" => TaskIntentKind::RevisionChanged,
        _ => return Ok(false),
    };
    Ok(store
        .task_runtime_intent(&scope)?
        .is_some_and(|intent| intent.intent_kind == kind && witnessed(intent.dispatch_state)))
}

fn runtime_journal_name(name: &str) -> bool {
    name.strip_prefix("runtime-")
        .and_then(|tail| tail.strip_suffix(".journal"))
        .and_then(|hashes| hashes.split_once('-'))
        .is_some_and(|(scope, start)| {
            [scope, start]
                .into_iter()
                .all(|part| part.len() == 64 && part.bytes().all(|byte| byte.is_ascii_hexdigit()))
        })
}

fn runtime_journal_part(name: &str) -> Option<(&str, Option<u64>)> {
    if runtime_journal_name(name) {
        return Some((name, Some(0)));
    }
    let (base, suffix) = name.rsplit_once('.')?;
    if !runtime_journal_name(base)
        || suffix.is_empty()
        || !suffix.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let part = suffix
        .parse::<u64>()
        .ok()
        .filter(|_| !suffix.starts_with('0'));
    Some((base, part))
}

fn legacy_task_source_name(name: &str) -> bool {
    name.strip_prefix("task-source-")
        .and_then(|name| name.strip_suffix(".pending"))
        .is_some_and(|hash| hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

fn restore_gap(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::SourceIntegrity, message)
}

fn copy_database(root: &Path, id: &str, store: &Store) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(120);
    let path = update_backup_path(root, id)?;
    let needed = store.online_backup_bytes()?;
    let available = crate::platform::available_disk_space(root)?;
    if available < needed {
        return Err(Error::new(
            ErrorCode::InsufficientSpace,
            format!("Store backup needs {needed} bytes; {available} bytes available"),
        ));
    }
    drop(create_new_private_file(&path).map_err(|error| io_error("create Store backup", error))?);
    if let Err(error) = store.online_backup(&path).and_then(|()| {
        sync_directory(root)?;
        if Instant::now() >= deadline {
            return Err(Error::new(
                ErrorCode::BackupTimeout,
                "Store backup and verification exceeded the restart budget",
            ));
        }
        Ok(())
    }) {
        if let Err(cleanup) = discard_update_backup(root, id) {
            return Err(Error::new(
                error.code,
                format!("{}; Store backup cleanup failed: {cleanup}", error.message),
            ));
        }
        return Err(error);
    }
    Ok(())
}

/// The replacement holds this lock only while publishing its admission
/// witness. A timed-out launcher uses the same lock before terminating an
/// unadmitted candidate, so publication and termination cannot cross.
pub fn lock_update_publication(root: &Path, id: &str) -> Result<File> {
    let path = update_backup_path(root, id)?;
    validate_private_file(&path)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|error| io_error("open Store backup", error))?;
    file.try_lock().map_err(|_| {
        Error::new(
            ErrorCode::OperatorBusy,
            "update admission publication is in progress",
        )
    })?;
    Ok(file)
}

/// Control methods a reader-version-0 release replays, frozen at 06efd273a.
/// Any other method fails old boot with "unsupported owner control".
const ROLLBACK_LEGACY_METHODS: &[&str] = &[
    "task.budget.approve",
    "task.cancel",
    "task.create",
    "task.create_from_launch",
    "task.edit",
    "task.gate.decide",
    "task.infra_fixed",
    "task.interrupt",
    "task.resume",
    "task.steer",
    "task.stop",
];

/// Control frame shape the previous release decodes, frozen at 06efd273a
/// (`deny_unknown_fields`, no `adoption_claim`). Every sanitized frame must
/// decode here: that is the proof the old binary reads the journal.
#[allow(
    dead_code,
    reason = "frozen old frame shape: only the decode path is exercised"
)]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyControlRecord {
    version: u8,
    seq: i64,
    previous: String,
    id: String,
    principal: String,
    method: String,
    digest: Vec<u8>,
    payload: serde_json::Value,
    at: i64,
    before: i64,
    after: i64,
    context: String,
    outcome: String,
    #[serde(default)]
    dependency_gate: bool,
    #[serde(default)]
    submission: Option<LegacyControlSubmission>,
}

/// Submission shape the previous release decodes, frozen at 06efd273a.
#[allow(
    dead_code,
    reason = "frozen old frame shape: only the decode path is exercised"
)]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyControlSubmission {
    at: i64,
    data: serde_json::Value,
}

/// Control methods a reader-version-1 release replays: the reader-0 set
/// without `task.budget.approve`, plus `task.adopt`.
const READER_ONE_METHODS: &[&str] = &[
    "task.adopt",
    "task.cancel",
    "task.create",
    "task.create_from_launch",
    "task.edit",
    "task.gate.decide",
    "task.infra_fixed",
    "task.interrupt",
    "task.resume",
    "task.steer",
    "task.stop",
];

/// Control frame shape a reader-version-1 release decodes: the reader-0
/// shape plus `adoption_claim`. Nested evidence stays opaque, as in reader 0.
#[allow(
    dead_code,
    reason = "frozen old frame shape: only the decode path is exercised"
)]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReaderOneControlRecord {
    version: u8,
    seq: i64,
    previous: String,
    id: String,
    principal: String,
    method: String,
    digest: Vec<u8>,
    payload: serde_json::Value,
    at: i64,
    before: i64,
    after: i64,
    context: String,
    outcome: String,
    #[serde(default)]
    dependency_gate: bool,
    #[serde(default)]
    submission: Option<LegacyControlSubmission>,
    #[serde(default)]
    adoption_claim: Option<serde_json::Value>,
}

/// True when a release speaking control reader `reader` decodes `raw` under
/// its frozen shape and replays its method.
fn control_reader_reads(reader: u8, raw: &str) -> bool {
    match reader {
        0 => serde_json::from_str::<LegacyControlRecord>(raw)
            .is_ok_and(|record| ROLLBACK_LEGACY_METHODS.contains(&record.method.as_str())),
        1 => serde_json::from_str::<ReaderOneControlRecord>(raw)
            .is_ok_and(|record| READER_ONE_METHODS.contains(&record.method.as_str())),
        _ => reader >= CONTROL_READER_VERSION,
    }
}

/// Read-only proof that a release speaking control reader `reader` reads
/// the live journal: every witnessed frame and every pending Store
/// obligation decodes under its frozen shape. Rollback of a published
/// candidate keeps the live Store and journal, so a frame the previous
/// release cannot read holds the rollback: dropping it would lose a
/// mutation the Store already reflects, keeping it would stop old boot.
pub fn check_control_reader(root: &Path, reader: u8) -> Result<()> {
    if reader >= CONTROL_READER_VERSION {
        return Ok(());
    }
    let (mut raws, _) = read_rollback_journal_frames(root)?;
    raws.extend(
        read_rollback_control_coords(&root.join("eliot.db"))?
            .into_iter()
            .filter_map(|coord| coord.record),
    );
    if let Some(raw) = raws.iter().find(|raw| !control_reader_reads(reader, raw)) {
        let frame = serde_json::from_str::<Value>(raw).unwrap_or_default();
        return Err(Error::new(
            ErrorCode::RollbackHeld,
            format!(
                "the previous release (control reader {reader}) cannot read control record {} ({}); rollback would stop its boot",
                frame["seq"],
                frame["method"].as_str().unwrap_or("undecodable"),
            ),
        ));
    }
    Ok(())
}

/// One control frame dropped from the rollback journal: the previous
/// release cannot decode or replay it, so its mutation does not survive
/// the rollback. Below-watermark drops keep their committed Store effects;
/// above-watermark drops lose the mutation and need Owner follow-up.
#[derive(Debug, Clone, serde::Serialize)]
pub struct RollbackDroppedControl {
    pub seq: i64,
    pub id: String,
    pub method: String,
    pub reason: String,
}

/// Outcome of rollback journal surgery: kept frames renumbered into a
/// chain the previous release reads, dropped frames listed for the Owner.
#[derive(Debug, Clone, serde::Serialize)]
pub struct RollbackJournalReport {
    pub kept: usize,
    pub dropped: Vec<RollbackDroppedControl>,
    pub head_seq: i64,
    pub head_hash: String,
}

struct PlannedFrame {
    id: String,
    raw: String,
    frame: RollbackControlFrame,
    drop_reason: Option<String>,
}

/// True when any string in the frame equals a dropped task id: the frame
/// references a mutation that will not exist after rollback and must go
/// too. Frame ids, digests and hashes cannot collide with task ids.
fn frame_references_dropped(value: &serde_json::Value, dropped: &BTreeSet<String>) -> bool {
    match value {
        serde_json::Value::String(text) => dropped.contains(text),
        serde_json::Value::Array(items) => items
            .iter()
            .any(|item| frame_references_dropped(item, dropped)),
        serde_json::Value::Object(map) => map
            .values()
            .any(|item| frame_references_dropped(item, dropped)),
        _ => false,
    }
}

/// Task ids a dropped frame owns: its `task_id`/`id` payload keys. Adoption
/// ids are task ids; operation ids never appear as task references.
fn dropped_task_ids(frame: &RollbackControlFrame) -> Vec<String> {
    ["task_id", "id"]
        .into_iter()
        .filter_map(|key| frame.payload.get(key).and_then(Value::as_str))
        .map(str::to_owned)
        .collect()
}

fn plan_rollback_journal(
    raws: Vec<String>,
) -> Result<(Vec<PlannedFrame>, Vec<RollbackDroppedControl>)> {
    let mut planned: Vec<PlannedFrame> = Vec::with_capacity(raws.len());
    let mut previous = String::new();
    for (index, raw) in raws.into_iter().enumerate() {
        let frame = decode_rollback_control_frame(&raw)?;
        let expected = i64::try_from(index + 1)
            .map_err(|_| control_gap("control journal sequence exhausted"))?;
        if frame.seq != expected || frame.previous != previous {
            return Err(control_gap(format!(
                "record {} breaks the control journal chain",
                frame.seq
            )));
        }
        previous = eliot_core::task_revision_digest(raw.as_bytes());
        let drop_reason = if !ROLLBACK_LEGACY_METHODS.contains(&frame.method.as_str()) {
            Some(format!(
                "method {} is newer than the previous release",
                frame.method
            ))
        } else if frame.has_adoption_claim {
            Some("frame carries evidence the previous release cannot decode".to_owned())
        } else {
            None
        };
        planned.push(PlannedFrame {
            id: frame.id.clone(),
            raw,
            frame,
            drop_reason,
        });
    }
    // Drop anything referencing a dropped task, to a fixpoint: a gate
    // decision or edit on an adopted task cannot replay once the adoption
    // frame is gone.
    let mut dropped_tasks: BTreeSet<String> = planned
        .iter()
        .filter(|planned| planned.drop_reason.is_some())
        .flat_map(|planned| dropped_task_ids(&planned.frame))
        .collect();
    loop {
        let mut added = false;
        for planned in planned.iter_mut().filter(|p| p.drop_reason.is_none()) {
            if frame_references_dropped(&planned.frame.value, &dropped_tasks) {
                for task in dropped_task_ids(&planned.frame) {
                    dropped_tasks.insert(task);
                }
                planned.drop_reason = Some("references a dropped Task control".to_owned());
                added = true;
            }
        }
        if !added {
            break;
        }
    }
    let mut dropped = Vec::new();
    for planned in &planned {
        if let Some(reason) = &planned.drop_reason {
            dropped.push(RollbackDroppedControl {
                seq: planned.frame.seq,
                id: planned.id.clone(),
                method: planned.frame.method.clone(),
                reason: reason.clone(),
            });
        }
    }
    Ok((planned, dropped))
}

/// Read the witnessed journal prefix as raw frames. Bytes past the head are
/// a torn drain and read as nothing: backup obligations supply any frame
/// the head does not witness. A head newer than the file means a torn head
/// write after a completed log rewrite: re-derive it from the chained log.
fn read_rollback_journal_frames(dir: &Path) -> Result<(Vec<String>, ControlHead)> {
    let path = dir.join(CONTROL_LOG);
    let file_exists = existing_store_file(&path)?;
    let head = match read_control_head(dir)? {
        Some(head) => head,
        None if !file_exists => ControlHead::empty(),
        None => {
            return Err(control_gap(
                "control.head is missing, so the tail endpoint is unknown",
            ));
        }
    };
    if !file_exists {
        if head.end > 0 {
            return Err(control_gap("control.head witnesses a missing control.log"));
        }
        return Ok((Vec::new(), head));
    }
    let bytes = fs::read(&path).map_err(journal_io)?;
    let end = usize::try_from(head.end)
        .unwrap_or(usize::MAX)
        .min(bytes.len());
    let mut raws = Vec::new();
    let mut start = 0;
    while start < end {
        let Some(relative) = bytes[start..end].iter().position(|byte| *byte == b'\n') else {
            break;
        };
        let line = std::str::from_utf8(&bytes[start..start + relative])
            .map_err(|_| control_gap("control.log contains a non-UTF-8 frame"))?;
        raws.push(line.to_owned());
        start += relative + 1;
    }
    if (bytes.len() as u64) < head.end {
        // The log is shorter than the witnessed endpoint: either a torn
        // log or a stale head after a completed rewrite. A self-consistent
        // chain proves the latter; anything else is corruption.
        let mut previous = String::new();
        for (index, raw) in raws.iter().enumerate() {
            let frame = decode_rollback_control_frame(raw)?;
            let expected = i64::try_from(index + 1)
                .map_err(|_| control_gap("control journal sequence exhausted"))?;
            if frame.seq != expected || frame.previous != previous {
                return Err(control_gap(format!(
                    "record {} breaks the control journal chain",
                    frame.seq
                )));
            }
            previous = eliot_core::task_revision_digest(raw.as_bytes());
        }
        let derived = ControlHead {
            version: 1,
            seq: raws.len() as i64,
            hash: previous,
            end: bytes.len() as u64,
        };
        return Ok((raws, derived));
    }
    if start != end {
        return Err(control_gap(
            "control.log ends before the witnessed frame boundary",
        ));
    }
    Ok((raws, head))
}

/// Verify a rollback journal triple the way the previous release boots:
/// every frame decodes under the frozen old shape with an old method, the
/// chain and head match, and every Store obligation names its journal
/// frame. Read-only; this is the rollback proof.
fn verify_rollback_triple(dir: &Path) -> Result<RollbackJournalReport> {
    let (raws, head) = read_rollback_journal_frames(dir)?;
    let mut previous = String::new();
    for (index, raw) in raws.iter().enumerate() {
        let record: LegacyControlRecord = serde_json::from_str(raw).map_err(|_| {
            control_gap("rollback journal frame is newer than the previous release")
        })?;
        let expected = i64::try_from(index + 1)
            .map_err(|_| control_gap("control journal sequence exhausted"))?;
        if record.version != 1
            || record.seq != expected
            || record.previous != previous
            || record.principal != "owner"
            || record.before < 0
            || record.after < record.before
            || record.payload.get("id").and_then(Value::as_str) != Some(&record.id)
            || !ROLLBACK_LEGACY_METHODS.contains(&record.method.as_str())
        {
            return Err(control_gap(format!(
                "record {} breaks the rollback journal chain",
                record.seq
            )));
        }
        previous = eliot_core::task_revision_digest(raw.as_bytes());
    }
    if head.seq != raws.len() as i64 || head.hash != previous {
        return Err(control_gap(
            "control.head does not match the rollback journal",
        ));
    }
    let coords = read_rollback_control_coords(&dir.join("eliot.db"))?;
    let mut watermark = 0;
    let mut pending = Vec::new();
    for coord in &coords {
        let (Some(seq), Some(hash)) = (coord.seq, coord.hash.as_deref()) else {
            continue;
        };
        let position = usize::try_from(seq - 1).map_err(|_| {
            control_gap("Store obligation names a record outside the rollback journal")
        })?;
        let raw = raws.get(position).ok_or_else(|| {
            control_gap("Store obligation names a record outside the rollback journal")
        })?;
        if eliot_core::task_revision_digest(raw.as_bytes()) != hash {
            return Err(control_gap(
                "Store obligation differs from its rollback journal frame",
            ));
        }
        if coord.has_record {
            if let Some(raw) = coord.record.as_deref()
                && raw != raws[position]
            {
                return Err(control_gap(
                    "Store obligation differs from its rollback journal frame",
                ));
            }
            pending.push(seq);
        } else if seq > watermark {
            watermark = seq;
        }
    }
    pending.sort_unstable();
    for seq in pending {
        if seq != watermark + 1 {
            return Err(control_gap(
                "Store obligations past the watermark are not contiguous",
            ));
        }
        watermark = seq;
    }
    Ok(RollbackJournalReport {
        kept: raws.len(),
        dropped: Vec::new(),
        head_seq: head.seq,
        head_hash: head.hash,
    })
}

/// Rewrite the control journal and the Store obligations of `dir` (holding
/// `eliot.db`, `control.log` and `control.head`) into a chain the previous
/// release boots: frames it cannot decode or replay are dropped with their
/// dependents, kept frames are renumbered, and obligations are retargeted.
/// Idempotent: a completed pass plans no changes, so a crash anywhere
/// resumes by re-running. Returns the dropped controls for the Owner.
pub fn sanitize_rollback_journal(dir: &Path) -> Result<RollbackJournalReport> {
    let store_path = dir.join("eliot.db");
    let (mut raws, head) = read_rollback_journal_frames(dir)?;
    let coords = read_rollback_control_coords(&store_path)?;
    // Pending obligations at or below the head must name their journal
    // frame; obligations past the head supply frames the log never saw.
    let mut beyond: Vec<(i64, String)> = Vec::new();
    for coord in &coords {
        let (Some(seq), Some(hash)) = (coord.seq, coord.hash.as_deref()) else {
            continue;
        };
        if !coord.has_record {
            continue;
        }
        if seq <= head.seq {
            let position = usize::try_from(seq - 1)
                .map_err(|_| control_gap("Store obligation names a record outside the journal"))?;
            let raw = raws.get(position).ok_or_else(|| {
                control_gap("Store obligation names a record outside the journal")
            })?;
            if eliot_core::task_revision_digest(raw.as_bytes()) != hash {
                return Err(control_gap(
                    "Store obligation differs from its journal frame",
                ));
            }
        } else if let Some(raw) = coord.record.clone() {
            beyond.push((seq, raw));
        } else {
            return Err(control_gap(
                "Store obligation past the head has no frame bytes",
            ));
        }
    }
    beyond.sort_by_key(|(seq, _)| *seq);
    for (index, (seq, raw)) in beyond.iter().enumerate() {
        let expected = head.seq + 1 + index as i64;
        if *seq != expected {
            return Err(control_gap(
                "Store obligations past the head are not contiguous",
            ));
        }
        raws.push(raw.clone());
    }
    let (planned, dropped) = plan_rollback_journal(raws)?;
    let kept: Vec<&PlannedFrame> = planned
        .iter()
        .filter(|planned| planned.drop_reason.is_none())
        .collect();
    // Renumber kept frames into a fresh chain.
    let mut previous = String::new();
    let mut raws = Vec::with_capacity(kept.len());
    let mut hashes = Vec::with_capacity(kept.len());
    for (index, planned) in kept.iter().enumerate() {
        let seq = i64::try_from(index + 1)
            .map_err(|_| control_gap("control journal sequence exhausted"))?;
        let raw = renumber_rollback_control_frame(&planned.raw, seq, &previous)?;
        previous = eliot_core::task_revision_digest(raw.as_bytes());
        hashes.push(previous.clone());
        raws.push(raw);
    }
    // Retarget obligations: kept rows follow their frame, dropped rows read
    // as committed but never journaled.
    let mut set = Vec::new();
    let mut clear = Vec::new();
    let kept_by_id: BTreeMap<&str, (i64, &str, &str)> = kept
        .iter()
        .enumerate()
        .map(|(index, planned)| {
            (
                planned.id.as_str(),
                (
                    index as i64 + 1,
                    hashes[index].as_str(),
                    raws[index].as_str(),
                ),
            )
        })
        .collect();
    let dropped_ids: BTreeSet<&str> = planned
        .iter()
        .filter(|planned| planned.drop_reason.is_some())
        .map(|planned| planned.id.as_str())
        .collect();
    for coord in &coords {
        if coord.seq.is_none() {
            continue;
        }
        if let Some((seq, hash, raw)) = kept_by_id.get(coord.id.as_str()) {
            let raw = if coord.has_record {
                Some((*raw).to_owned())
            } else {
                None
            };
            set.push((coord.id.clone(), *seq, (*hash).to_owned(), raw));
        } else if dropped_ids.contains(coord.id.as_str()) {
            clear.push(coord.id.clone());
        } else {
            return Err(control_gap(
                "Store obligation names a control outside the rollback journal",
            ));
        }
    }
    // Write the journal first, then the obligations: a crash between them
    // re-runs this same function, which plans no journal change and only
    // retargets. Skip phases whose postcondition already holds.
    let mut journal = Vec::new();
    for raw in &raws {
        journal.extend_from_slice(raw.as_bytes());
        journal.push(b'\n');
    }
    let current = fs::read(dir.join(CONTROL_LOG)).unwrap_or_default();
    if current != journal {
        let tmp = dir.join(format!("{CONTROL_LOG}.rollback-tmp"));
        fs::write(&tmp, &journal).map_err(journal_io)?;
        File::open(&tmp)
            .and_then(|file| file.sync_all())
            .map_err(journal_io)?;
        fs::rename(&tmp, dir.join(CONTROL_LOG)).map_err(journal_io)?;
        sync_directory(dir)?;
    }
    write_control_head(
        dir,
        &ControlHead {
            version: 1,
            seq: raws.len() as i64,
            hash: previous.clone(),
            end: journal.len() as u64,
        },
    )?;
    retarget_rollback_control_chain(&store_path, &set, &clear)?;
    let verified = verify_rollback_triple(dir)?;
    Ok(RollbackJournalReport {
        kept: verified.kept,
        dropped,
        head_seq: verified.head_seq,
        head_hash: verified.head_hash,
    })
}

/// Prove on copies that rollback leaves a triple the previous release
/// boots: sanitize a snapshot of the backup Store plus the live journal,
/// then verify it under the frozen old frame shape. Nothing here touches
/// live state; the snapshot directory stays behind on failure for forensics.
/// Remove a rollback preflight snapshot file by file: the layout is fixed,
/// so no recursive removal is needed.
fn remove_preflight_snapshot(snap: &Path) -> Result<()> {
    for name in [
        "eliot.db",
        "eliot.db-wal",
        "eliot.db-shm",
        "eliot.db-journal",
        CONTROL_LOG,
        CONTROL_HEAD,
        &format!("{CONTROL_LOG}.rollback-tmp"),
    ] {
        let _ = fs::remove_file(snap.join(name));
    }
    fs::remove_dir(snap).map_err(|error| io_error("clear rollback preflight copy", error))?;
    Ok(())
}

pub fn preflight_rollback_controls(root: &Path, backup_id: &str) -> Result<RollbackJournalReport> {
    let snap = root.join(format!(".rollback-preflight-{backup_id}"));
    if snap.exists() {
        remove_preflight_snapshot(&snap)?;
    }
    fs::create_dir(&snap).map_err(|error| io_error("stage rollback preflight copy", error))?;
    let cleanup = |result: Result<RollbackJournalReport>| {
        if result.is_ok() {
            let _ = remove_preflight_snapshot(&snap);
        }
        result
    };
    let copy = |name: &str| -> Result<()> {
        let source = root.join(name);
        if existing_store_file(&source)? {
            fs::copy(&source, snap.join(name)).map_err(journal_io)?;
        }
        Ok(())
    };
    let backup = update_backup_path(root, backup_id)?;
    if !existing_store_file(&backup)? {
        return cleanup(Err(restore_gap("rollback backup is missing for preflight")));
    }
    if let Err(error) = (|| -> Result<()> {
        fs::copy(&backup, snap.join("eliot.db")).map_err(journal_io)?;
        copy(CONTROL_LOG)?;
        copy(CONTROL_HEAD)?;
        Ok(())
    })() {
        return cleanup(Err(error));
    }
    cleanup(sanitize_rollback_journal(&snap))
}

pub fn restore_update_backup(
    root: &Path,
    id: &str,
    previous: &DaemonInfo,
    previous_release_sha256: &str,
    replay: StoreReplacementReplay,
    previous_control_reader: u8,
    lock: &DaemonLock,
) -> Result<RollbackJournalReport> {
    verify_update_unpublished(root, previous, lock)?;
    if !eliot_core::is_lowercase_hex(previous_release_sha256, 64) {
        return Err(restore_gap("previous release identity cannot be verified"));
    }
    let intent_path = root.join(STORE_REPLACEMENT);
    require_absent(&intent_path)?;
    require_absent(&root.join(RUNTIME_RESTORE))?;
    let point = RuntimeRestorePoint::open(root, id.to_owned())?;
    adopt_legacy_config_backup(root, id, &point.manifest.backup_hash)?;
    let (config, config_hash) = ConfigBackup::read_for_store(
        &root.join(config_backup_name(id)),
        &point.manifest.backup_hash,
    )?;
    let backup_hash = point.manifest.backup_hash.clone();
    drop(point);
    let config_backup_hash = match replay {
        StoreReplacementReplay::WithConfig => Some(config_hash),
        StoreReplacementReplay::Legacy => {
            // The older executable can replay the Store swap after config is durable.
            config.restore(root)?;
            None
        }
    };
    let intent = StoreReplacement {
        id: id.to_owned(),
        previous: previous.clone(),
        previous_release_sha256: previous_release_sha256.to_owned(),
        config_backup_hash,
        backup_hash,
        previous_control_reader: (previous_control_reader > 0).then_some(previous_control_reader),
    };
    let bytes = serde_json::to_vec(&intent)
        .map_err(|_| restore_gap("could not encode Store replacement intent"))?;
    replace_file_atomically(root, STORE_REPLACEMENT, &bytes, true)?;
    finish_store_replacement(root, &intent, previous_control_reader)
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoreReplacement {
    id: String,
    previous: DaemonInfo,
    previous_release_sha256: String,
    backup_hash: String,
    // Backups created by legacy releases retain the legacy intent shape.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    config_backup_hash: Option<String>,
    // Omitted for reader-version-0 targets so legacy intent bytes stay
    // identical; those readers cannot decode this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous_control_reader: Option<u8>,
}

fn read_runtime_restore_id(path: &Path) -> Result<String> {
    let raw = crate::platform::data_dir::read_private_bytes(path, 26)?;
    String::from_utf8(raw)
        .map_err(|_| restore_gap("Runtime restore marker has an invalid update id"))
}

fn read_store_replacement(root: &Path) -> Result<Option<StoreReplacement>> {
    let path = root.join(STORE_REPLACEMENT);
    if !existing_store_file(&path)? {
        return Ok(None);
    }
    let bytes = crate::platform::data_dir::read_private_bytes(&path, 4096)?;
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|_| restore_gap("Store replacement intent is invalid"))
}

/// Resume filesystem work before SQLite can create or attach any sidecars.
pub(crate) fn resume_store_replacement(
    data: &DataDir,
    lock: &DaemonLock,
    release_sha256: Option<&str>,
) -> Result<()> {
    data.check_lock(lock)?;
    let root = data.path();
    if let Some(intent) = read_store_replacement(root)? {
        if !eliot_core::is_lowercase_hex(&intent.previous_release_sha256, 64)
            || release_sha256 != Some(intent.previous_release_sha256.as_str())
        {
            return Err(restore_gap(
                "start the previously verified release to finish the pending Store replacement",
            ));
        }
        finish_store_replacement(root, &intent, intent.previous_control_reader.unwrap_or(0))?;
        return Ok(());
    }
    let marker = root.join(RUNTIME_RESTORE);
    if existing_store_file(&marker)? {
        let id = read_runtime_restore_id(&marker)?;
        if existing_store_file(&update_backup_path(root, &id)?)? {
            return Err(restore_gap(
                "Store replacement is incomplete and has no recoverable intent. Preserve the Store backup and parked sidecars for recovery",
            ));
        }
    }
    Ok(())
}

fn require_unpublished_candidate(root: &Path, previous: &DaemonInfo) -> Result<()> {
    // Publication precedes dispatch. Holding the daemon lock keeps this
    // witness stable through the replacement and any replay of it.
    if eliot_client::DataDir::open_existing(root)?
        .read_daemon_info()?
        .as_ref()
        != Some(previous)
    {
        return Err(Error::new(
            ErrorCode::AdmissionUnknown,
            "replacement admission cannot be ruled out; Store backup retained",
        ));
    }
    Ok(())
}

fn finish_store_replacement(
    root: &Path,
    intent: &StoreReplacement,
    previous_control_reader: u8,
) -> Result<RollbackJournalReport> {
    require_unpublished_candidate(root, &intent.previous)?;
    let backup = update_backup_path(root, &intent.id)?;
    let manifest = BackupControlManifest::read(&root.join(backup_manifest_name(&intent.id)))?;
    if manifest.version != BACKUP_MANIFEST_VERSION
        || manifest.runtime_sources.is_none()
        || manifest.backup_hash != intent.backup_hash
    {
        return Err(restore_gap(
            "Store replacement backup no longer matches its recorded evidence",
        ));
    }
    let config = if let Some(expected_hash) = &intent.config_backup_hash {
        let path = root.join(config_backup_name(&intent.id));
        let (config, hash) = ConfigBackup::read_for_store(&path, &intent.backup_hash)?;
        if &hash != expected_hash {
            return Err(restore_gap(
                "config.toml backup differs from the replacement intent",
            ));
        }
        Some(config)
    } else {
        None
    };
    let live = root.join("eliot.db");
    existing_store_file(&live)?;
    let marker = root.join(RUNTIME_RESTORE);
    let needs_replace = existing_store_file(&backup)?;
    if existing_store_file(&marker)? {
        if read_runtime_restore_id(&marker)? != intent.id {
            return Err(restore_gap(
                "Runtime restore marker belongs to a different Store replacement",
            ));
        }
    } else if needs_replace {
        // Publish the existing Runtime guard before the first sidecar move.
        replace_file_atomically(root, RUNTIME_RESTORE, intent.id.as_bytes(), true)?;
    } else {
        return Err(restore_gap(
            "Store replacement lost its Runtime restore marker",
        ));
    }

    let sidecars = ["wal", "shm", "journal"].map(|kind| {
        (
            root.join(format!("eliot.db-{kind}")),
            backup.with_extension(format!("tmp.aside-{kind}")),
        )
    });
    if needs_replace {
        require_detached_backup(&backup)?;
        if manifest != verified_backup_manifest(root, &intent.id, &backup)? {
            return Err(restore_gap("Store backup differs from its manifest"));
        }
        if let Some(config) = config {
            config.restore(root)?;
        }
        for (path, aside) in &sidecars {
            if existing_store_file(path)? {
                require_absent(aside)?;
                replace_file(path, aside)?;
            } else {
                existing_store_file(aside)?;
            }
        }
        sync_directory(root)?;
        replace_file(&backup, &live)?;
    } else {
        if hash_file(&live, "verify replaced Store")? != intent.backup_hash {
            return Err(restore_gap(
                "Store replacement outcome cannot be proven from the live file",
            ));
        }
        if let Some(config) = config {
            config.restore(root)?;
        }
    }
    // The source backup is gone only after the atomic replacement. A
    // current sidecar at this phase is ambiguous and must not be removed.
    for (path, _) in &sidecars {
        require_absent(path)?;
    }
    sync_directory(root)?;
    for (_, aside) in sidecars {
        if existing_store_file(&aside)? {
            fs::remove_file(aside)
                .map_err(|error| io_error("remove parked Store sidecar", error))?;
        }
    }
    sync_directory(root)?;
    // A previous release that reads adoption frames replays the journal
    // as-is, exactly like crash recovery; surgery would drop work it
    // understands. Reader 0 needs the frozen-shape chain.
    let report = if previous_control_reader > 0 {
        let (raws, head) = read_rollback_journal_frames(root)?;
        RollbackJournalReport {
            kept: raws.len(),
            dropped: Vec::new(),
            head_seq: head.seq,
            head_hash: head.hash,
        }
    } else {
        sanitize_rollback_journal(root)?
    };
    fs::remove_file(root.join(STORE_REPLACEMENT))
        .map_err(|error| io_error("finish Store replacement", error))?;
    sync_directory(root)?;
    Ok(report)
}

fn require_detached_backup(backup: &Path) -> Result<()> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut path = backup.as_os_str().to_owned();
        path.push(suffix);
        require_absent(Path::new(&path))?;
    }
    Ok(())
}

fn require_absent(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(Error::new(
            ErrorCode::SidecarExists,
            format!("Store sidecar path already exists: {}", path.display()),
        )),
        Err(error) => Err(io_error("inspect Store sidecar path", error)),
    }
}

fn existing_store_file(path: &Path) -> Result<bool> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(io_error("inspect replacement Store file", error)),
    };
    // SQLite-created files can inherit the already validated private root ACL.
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if metadata.file_attributes() & 0x400 != 0 {
            return Err(Error::new(
                ErrorCode::UnsafeDataDir,
                "Store file is a reparse point",
            ));
        }
    }
    if !metadata.is_file() || metadata.file_type().is_symlink() {
        return Err(Error::new(
            ErrorCode::UnsafeDataDir,
            "Store path is not a regular file",
        ));
    }
    Ok(true)
}

pub fn discard_update_backup(root: &Path, id: &str) -> Result<()> {
    let path = update_backup_path(root, id)?;
    let runtime_marker = root.join(RUNTIME_RESTORE);
    if read_store_replacement(root)?.is_some_and(|intent| intent.id == id)
        || (existing_store_file(&runtime_marker)?
            && read_runtime_restore_id(&runtime_marker)? == id)
    {
        return Err(restore_gap(
            "backup cleanup cannot overtake a pending Store restore",
        ));
    }
    let mut removed = false;
    for suffix in ["-wal", "-shm", "-journal", ""] {
        let mut file = path.as_os_str().to_os_string();
        file.push(suffix);
        let file = PathBuf::from(file);
        if existing_store_file(&file)? {
            if suffix.is_empty() {
                validate_private_file(&file)?;
            }
            fs::remove_file(file).map_err(|error| io_error("remove Store backup file", error))?;
            removed = true;
        }
    }
    for name in [
        backup_manifest_name(id),
        config_backup_name(id),
        legacy_config_backup_name(id),
    ] {
        let file = root.join(name);
        if existing_store_file(&file)? {
            validate_private_file(&file)?;
            fs::remove_file(&file)
                .map_err(|error| io_error("remove Store backup evidence", error))?;
            removed = true;
        }
    }
    if removed {
        sync_directory(root)?;
    }
    Ok(())
}

/// A sealed update Store backup (plus sidecars and manifest) removed as stale.
pub(crate) struct StaleBackupDiscard {
    pub id: String,
    pub bytes: u64,
}

/// Outcome of one stale-restore-point sweep. Per-id failures are reported,
/// never fatal: one unreadable file must not protect every other orphan.
pub(crate) struct StaleBackupSweep {
    pub discarded: Vec<StaleBackupDiscard>,
    pub failed: Vec<(String, String)>,
}

/// Remove sealed update Store backups no pending restore can consume.
///
/// Only candidates older than a day are removed. Ids named by the pending
/// store-replacement intent, the runtime-restore marker, or any retained
/// update-health decision (a held or retained rollback replays from those
/// records) are always kept (`discard_update_backup` refuses pending ones as
/// well). Orphaned manifests and config snapshots without a surviving `.tmp`
/// are reclaimed the same way. Call after `resume_store_replacement` so a
/// pending restore consumes its backup first.
pub(crate) fn discard_stale_update_backups(root: &Path) -> Result<StaleBackupSweep> {
    const STALE_UPDATE_BACKUP_AGE: Duration = Duration::from_secs(24 * 60 * 60);
    let replacement = read_store_replacement(root)?.map(|intent| intent.id);
    let runtime_marker = root.join(RUNTIME_RESTORE);
    let restoring = if existing_store_file(&runtime_marker)? {
        Some(read_runtime_restore_id(&runtime_marker)?)
    } else {
        None
    };
    let health_retained = health_retained_backup_ids(root)?;
    let mut candidates = BTreeSet::new();
    let entries = fs::read_dir(root)
        .map_err(|error| io_error("list data root for stale update backups", error))?;
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(_) => continue,
        };
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(id) = update_backup_id(name)
            .or_else(|| update_backup_manifest_id(name))
            .or_else(|| config_backup_id(name))
        else {
            continue;
        };
        // Unknown names are never touched; only canonical update ids qualify.
        if update_backup_path(root, id).is_err() {
            continue;
        }
        if Some(id) == replacement.as_deref()
            || Some(id) == restoring.as_deref()
            || health_retained.contains(id)
        {
            continue;
        }
        let stale = fs::symlink_metadata(entry.path())
            .and_then(|metadata| metadata.modified())
            .ok()
            .and_then(|modified| SystemTime::now().duration_since(modified).ok())
            .is_some_and(|age| age >= STALE_UPDATE_BACKUP_AGE);
        if stale {
            candidates.insert(id.to_owned());
        }
    }
    let mut sweep = StaleBackupSweep {
        discarded: Vec::new(),
        failed: Vec::new(),
    };
    for id in candidates {
        let bytes = update_backup_bytes(root, &id);
        match discard_update_backup(root, &id) {
            Ok(()) => sweep.discarded.push(StaleBackupDiscard { id, bytes }),
            Err(error) => sweep.failed.push((id, error.to_string())),
        }
    }
    Ok(sweep)
}

fn update_backup_bytes(root: &Path, id: &str) -> u64 {
    let mut bytes = 0;
    if let Ok(path) = update_backup_path(root, id) {
        for suffix in ["-wal", "-shm", "-journal", ""] {
            let mut file = path.as_os_str().to_os_string();
            file.push(suffix);
            bytes += fs::symlink_metadata(&file)
                .map(|metadata| metadata.len())
                .unwrap_or(0);
        }
    }
    for name in [
        backup_manifest_name(id),
        config_backup_name(id),
        legacy_config_backup_name(id),
    ] {
        bytes += fs::symlink_metadata(root.join(name))
            .map(|metadata| metadata.len())
            .unwrap_or(0);
    }
    bytes
}

/// Backup ids still referenced by retained update-health decisions. A held or
/// retained rollback replays from these records, so the sweep must keep every
/// backup they name. Any unreadable decision aborts the sweep: a missing
/// reference is unsafe to assume away.
fn health_retained_backup_ids(root: &Path) -> Result<BTreeSet<String>> {
    const UPDATE_HEALTH_PREFIX: &str = "update-health-";
    const UPDATE_HEALTH_SUFFIX: &str = ".json";
    let mut retained = BTreeSet::new();
    let entries = fs::read_dir(root)
        .map_err(|error| io_error("list data root for update health decisions", error))?;
    for entry in entries {
        let entry = entry.map_err(|error| io_error("read update health decision entry", error))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(restart) = name
            .strip_prefix(UPDATE_HEALTH_PREFIX)
            .and_then(|name| name.strip_suffix(UPDATE_HEALTH_SUFFIX))
        else {
            continue;
        };
        if restart.parse::<ulid::Ulid>().is_err() {
            continue;
        }
        let bytes = crate::platform::data_dir::read_private_bytes(
            &entry.path(),
            eliot_client::MAX_RPC_FRAME_BYTES,
        )
        .map_err(|error| {
            Error::new(
                error.code,
                format!(
                    "cannot read retained update health decision: {}",
                    error.message
                ),
            )
        })?;
        let decision: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|_| restore_gap("invalid retained update health decision"))?;
        let backup = decision
            .get("backup")
            .and_then(serde_json::Value::as_str)
            .and_then(|path| Path::new(path).file_name())
            .and_then(|name| name.to_str())
            .and_then(update_backup_id);
        if let Some(id) = backup.filter(|id| update_backup_path(root, id).is_ok()) {
            retained.insert(id.to_owned());
        }
    }
    Ok(retained)
}

fn io_error(context: &str, error: std::io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("{context}: {error}"))
}
