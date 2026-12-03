//! Own the private temporary Store copy and the rollback/admission boundary.
use crate::platform::data_dir::{
    DaemonLock, DataDir, create_new_private_file, open_private_log_file, replace_file,
    replace_file_atomically, sync_directory, validate_private_file,
};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use eliot_store::Store;
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use eliot_client::DaemonInfo;

const CONTROL_LOG: &str = "control.log";
const CONTROL_HEAD: &str = "control.head";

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

pub fn check_update_store_copy(path: &Path) -> Result<()> {
    let id = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix(".eliot.db.update-"))
        .and_then(|name| name.strip_suffix(".tmp"))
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
        let manifest = BackupControlManifest::read_snapshot(&path)?;
        let raw = serde_json::to_vec(&manifest)
            .map_err(|_| control_gap("could not encode backup manifest"))?;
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
}

impl BackupControlManifest {
    fn read_snapshot(path: &Path) -> Result<Self> {
        let (event_high_water, control_seq, control_hash) = Store::backup_control_boundary(path)?;
        let file =
            File::open(path).map_err(|error| io_error("open Store backup for hashing", error))?;
        let mut reader = BufReader::new(file);
        let mut sha = Sha256::new();
        loop {
            let chunk = reader
                .fill_buf()
                .map_err(|error| io_error("hash Store backup", error))?;
            if chunk.is_empty() {
                break;
            }
            sha.update(chunk);
            let length = chunk.len();
            reader.consume(length);
        }
        Ok(Self {
            version: 1,
            backup_hash: sha
                .finalize()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
            event_high_water,
            control_seq,
            control_hash,
        })
    }
}

fn backup_manifest_name(id: &str) -> String {
    format!("control-backup-{id}.json")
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

pub fn restore_update_backup(
    root: &Path,
    id: &str,
    previous: &DaemonInfo,
    lock: &DaemonLock,
) -> Result<()> {
    let data = DataDir::open_existing(root)?;
    data.check_lock(lock)?;
    // daemon.json is written before any boot recovery worker or RPC can admit
    // work. Under the exclusive daemon lock it cannot change during restore.
    if eliot_client::DataDir::open_existing(data.path())?
        .read_daemon_info()?
        .as_ref()
        != Some(previous)
    {
        return Err(Error::new(
            ErrorCode::AdmissionUnknown,
            "replacement admission cannot be ruled out; Store backup retained",
        ));
    }
    let backup = update_backup_path(root, id)?;
    validate_private_file(&backup)?;
    let manifest_path = root.join(backup_manifest_name(id));
    if existing_store_file(&manifest_path)? {
        validate_private_file(&manifest_path)?;
        let mut raw = Vec::new();
        File::open(&manifest_path)
            .and_then(|file| file.take(4096).read_to_end(&mut raw))
            .map_err(|error| io_error("read Store backup manifest", error))?;
        let manifest: BackupControlManifest = serde_json::from_slice(&raw)
            .map_err(|_| Error::new(ErrorCode::BackupIntegrity, "invalid Store backup manifest"))?;
        if manifest != BackupControlManifest::read_snapshot(&backup)? {
            return Err(Error::new(
                ErrorCode::BackupIntegrity,
                "Store backup differs from its manifest",
            ));
        }
    }
    let live = root.join("eliot.db");
    existing_store_file(&live)?;
    let mut parked = Vec::new();
    let replacement = (|| {
        for (name, kind) in [
            ("eliot.db-wal", "wal"),
            ("eliot.db-shm", "shm"),
            ("eliot.db-journal", "journal"),
        ] {
            let path = root.join(name);
            let aside = backup.with_extension(format!("tmp.aside-{kind}"));
            require_absent(&aside)?;
            if existing_store_file(&path)? {
                fs::rename(&path, &aside)
                    .map_err(|error| io_error("park replacement Store sidecar", error))?;
                parked.push((path, aside));
            }
        }
        sync_directory(root)?;
        replace_file(&backup, &live).map_err(|error| {
            Error::new(error.code, format!("replace live Store: {}", error.message))
        })
    })();
    if let Err(error) = replacement {
        return Err(restore_sidecars(root, parked, error));
    }
    // After replacement, these sidecars belong to the displaced database.
    // Keep them until the new directory entry is durable.
    sync_directory(root)?;
    for (_, aside) in parked {
        fs::remove_file(&aside).map_err(|error| {
            io_error(
                &format!("remove parked Store sidecar {}", aside.display()),
                error,
            )
        })?;
    }
    if existing_store_file(&manifest_path)? {
        fs::remove_file(&manifest_path)
            .map_err(|error| io_error("remove restored backup manifest", error))?;
    }
    sync_directory(root)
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

fn restore_sidecars(root: &Path, parked: Vec<(PathBuf, PathBuf)>, error: Error) -> Error {
    let mut failures = Vec::new();
    for (path, aside) in parked.into_iter().rev() {
        let restored = require_absent(&path).and_then(|()| {
            fs::rename(&aside, &path).map_err(|error| io_error("restore Store sidecar", error))
        });
        if let Err(failure) = restored {
            failures.push(format!("{} retained: {failure}", aside.display()));
        }
    }
    if let Err(failure) = sync_directory(root) {
        failures.push(failure.to_string());
    }
    if failures.is_empty() {
        error
    } else {
        Error::new(
            error.code,
            format!(
                "{}; could not fully restore sidecars: {}",
                error.message,
                failures.join("; ")
            ),
        )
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
    let manifest = root.join(backup_manifest_name(id));
    if existing_store_file(&manifest)? {
        validate_private_file(&manifest)?;
        fs::remove_file(&manifest)
            .map_err(|error| io_error("remove Store backup manifest", error))?;
        removed = true;
    }
    if removed {
        sync_directory(root)?;
    }
    Ok(())
}

fn io_error(context: &str, error: std::io::Error) -> Error {
    Error::new(ErrorCode::PlatformIo, format!("{context}: {error}"))
}
