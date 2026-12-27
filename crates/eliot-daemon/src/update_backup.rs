//! Own the private temporary Store copy and the rollback/admission boundary.
use crate::platform::data_dir::{
    DaemonLock, DataDir, MAX_CONFIG_BYTES, create_new_private_file, ensure_private_root,
    open_private_log_file, read_private_bytes, replace_file, replace_file_atomically,
    sync_directory, validate_private_file,
};
use eliot_core::ErrorCode;
use eliot_core::{Error, Result};
use eliot_plugin::file_identity;
use eliot_plugin::peer::journal::{self, Batch, Binding, Journal, RestoreRecord, SourceReceipt};
use eliot_store::{
    ProjectionReaders, RuntimeSourceWatermark, Store, TaskControlReader,
    oversized_worktree_acl_journal, read_task_control_store,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use eliot_client::DaemonInfo;
use eliot_client::data_dir::SUPERVISOR_IMAGE;

mod retention;
pub(crate) use retention::{
    RUNTIME_TEMP_VARIABLES, RuntimeRetention, apply_runtime_temp_environment, prepare_runtime_temp,
    sweep_runtime_retention,
};

const CONTROL_LOG: &str = "control.log";
const CONTROL_HEAD: &str = "control.head";
const STORE_REPLACEMENT: &str = "store-replacement";
const DIRECT_CONVERSION: &str = "store-conversion";
pub const STORE_REPLACEMENT_PROTOCOL: u8 = 1;
/// Control compatibility version. Version 1 adds adoption frames, version 2
/// adds bound launch frames, version 3 supports transferred Workspaces, and
/// version 4 retains the bound launch's check policy on replay. Version 5
/// finishes restart-clean Workspace release, version 6 verifies detached
/// Workspace custody, and version 7 supports both capabilities. The two
/// single-capability readers are deliberately not interchangeable. Reader 8
/// extends reader 6 with v2 Task field-edit evidence, not reader 7's features.
/// Reader 12 accepts class in stored and journaled Task definitions.
/// Reader 13 replays Owner moves and understands their replacement authority.
/// Reader 14 can read the outcome of an outstanding detached CheckRun.
pub const CONTROL_READER_VERSION: u8 = 14;
pub const LEGACY_WORKTREE_ACL_READER_BYTES: u32 = 64 * 1024;
pub const ACL_ROLLBACK_UNREADABLE: &str = "update.rollback.worktree_acl_unreadable";
/// Store schema version from which every release reads adoption frames,
/// for previous releases that predate the reader-version advertisement
/// (their release info reports 0). Schema 198 arrived with `task.adopt`
/// replay (e1adfd20d); the control frame shape is unchanged from there to
/// reader 1. Production 06efd273a is schema 195, reader 0.
pub const ADOPT_CONTROL_SCHEMA_VERSION: i64 = 198;

const RUNTIME_RESTORE: &str = "runtime-restore";
const UPDATE_CANDIDATE_ATTEMPT: &str = "update-candidate-attempt.json";
const UPDATE_ACCEPTED_CANDIDATE: &str = "update-accepted-candidate.json";

/// Written by install or the updater under the operator lock. An upgrade
/// additionally needs its sealed backup until the matching health decision.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisorImage {
    pub id: String,
    pub binary: PathBuf,
    pub sha256: String,
    pub attempt: Option<String>,
}

impl DataDir {
    pub fn supervisor_installed(&self) -> Result<bool> {
        existing_store_file(&self.path().join(SUPERVISOR_IMAGE))
    }

    pub fn select_supervisor_image(
        &self,
        binary: &Path,
        sha256: &str,
        upgrade: Option<(&str, &str)>,
    ) -> Result<()> {
        let image = SupervisorImage {
            id: upgrade.map_or_else(|| ulid::Ulid::generate().to_string(), |(id, _)| id.into()),
            binary: binary.into(),
            sha256: sha256.into(),
            attempt: upgrade.map(|(_, attempt)| attempt.into()),
        };
        let bytes = serde_json::to_vec(&image)
            .map_err(|_| restore_gap("cannot encode the approved supervisor image"))?;
        replace_file_atomically(self.path(), SUPERVISOR_IMAGE, &bytes, true)
    }

    pub fn remove_supervisor_image(&self) -> Result<()> {
        if self.supervisor_installed()? {
            fs::remove_file(self.path().join(SUPERVISOR_IMAGE))
                .map_err(|error| io_error("remove supervisor image selection", error))?;
            sync_directory(self.path())?;
        }
        Ok(())
    }

    pub fn supervisor_image(&self) -> Result<SupervisorImage> {
        let root = self.path();
        let bytes = read_private_bytes(&root.join(SUPERVISOR_IMAGE), 128 * 1024)?;
        let mut image: SupervisorImage = serde_json::from_slice(&bytes)
            .map_err(|_| restore_gap("invalid supervisor image selection"))?;
        eliot_core::parse_mutation_id(&image.id)?;
        if !image.binary.is_absolute()
            || image.binary.parent().is_none()
            || !eliot_core::is_lowercase_hex(&image.sha256, 64)
        {
            return Err(restore_gap("invalid supervised release identity"));
        }
        if let Some(attempt) = &image.attempt {
            let backup = update_backup_path(root, attempt)?;
            let name = format!("update-health-{}.json", image.id);
            if existing_store_file(&root.join(&name))? {
                let bytes =
                    read_private_bytes(&root.join(name), eliot_client::MAX_RPC_FRAME_BYTES)?;
                let decision: serde_json::Value = serde_json::from_slice(&bytes)
                    .map_err(|_| restore_gap("invalid supervisor health decision"))?;
                if matches!(
                    decision["state"].as_str(),
                    None | Some("rollback_requested" | "recovery_required")
                ) || decision["restart_id"] != image.id
                    || decision["sha256"] != image.sha256
                    || decision["binary"] != image.binary.to_str().unwrap_or_default()
                    || decision["backup"]
                        .as_str()
                        .and_then(|p| Path::new(p).file_name())
                        != backup.file_name()
                {
                    return Err(restore_gap(
                        "supervised update has no matching health decision",
                    ));
                }
                image.attempt = None;
            } else if !existing_store_file(&backup)? {
                return Err(restore_gap("missing supervisor approval and sealed backup"));
            }
        }
        Ok(image)
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateCandidateAttempt {
    schema: u8,
    attempt_id: String,
    executable_sha256: Option<String>,
}

/// Record the exact candidate before startup can launch workers. This evidence
/// lives outside the replaceable Store and survives a daemon restart.
pub(crate) fn record_update_candidate_attempt(
    root: &Path,
    attempt_id: &str,
    executable_sha256: Option<&str>,
) -> Result<()> {
    update_backup_path(root, attempt_id)?;
    // A failed successor restarts its predecessor without an upgrade attempt.
    // Save that predecessor's accepted proof before replacing the singleton
    // candidate marker, so its cleanup can resume after rollback.
    if let Some(previous) = read_update_candidate_attempt(root)?
        && previous.executable_sha256.is_some()
        && candidate_update_accepted(root, &previous)?
    {
        let bytes = serde_json::to_vec(&previous)
            .map_err(|_| Error::new(ErrorCode::Internal, "encode accepted update marker"))?;
        replace_file_atomically(root, UPDATE_ACCEPTED_CANDIDATE, &bytes, true)?;
    }
    let marker = UpdateCandidateAttempt {
        schema: 1,
        attempt_id: attempt_id.to_owned(),
        executable_sha256: executable_sha256.map(str::to_owned),
    };
    let bytes = serde_json::to_vec(&marker)
        .map_err(|_| Error::new(ErrorCode::Internal, "encode update candidate marker"))?;
    replace_file_atomically(root, UPDATE_CANDIDATE_ATTEMPT, &bytes, true)
}

/// True only after this image has a durable ready decision and its own rollback
/// point is gone. A failed successor may have replaced the candidate marker;
/// the predecessor's accepted marker survives that rollback.
pub(crate) fn task_workspace_update_accepted(root: &Path) -> Result<bool> {
    let current_sha = crate::build_identity::current()
        .executable_sha256
        .as_deref();
    let candidate = read_update_candidate_attempt(root)?;
    if let Some(marker) = candidate.as_ref() {
        if marker.executable_sha256.as_deref() == current_sha
            && candidate_update_accepted(root, marker)?
        {
            return Ok(true);
        }
        if marker.executable_sha256.is_none() {
            return Ok(false);
        }
        // A failed later attempt can have the same executable bytes as its
        // accepted predecessor. Its own rollback authority must settle before
        // the predecessor's proof can release cleanup.
        if !candidate_rollback_point_gone(root, &marker.attempt_id)? {
            return Ok(false);
        }
    }
    if let Some(accepted) = read_update_marker(root, UPDATE_ACCEPTED_CANDIDATE)?
        && accepted.executable_sha256.as_deref() == current_sha
    {
        return candidate_update_accepted(root, &accepted);
    }
    // A direct start or return to a release without retained acceptance proof
    // stays held while any update backup may still be its rollback point.
    no_update_backup_pending(root)
}

fn candidate_update_accepted(root: &Path, marker: &UpdateCandidateAttempt) -> Result<bool> {
    if marker.executable_sha256.is_none() {
        return Ok(false);
    }
    if matching_candidate_ready_health_decision(root, marker)?.is_none() {
        return Ok(false);
    }
    candidate_rollback_point_gone(root, &marker.attempt_id)
}

fn candidate_rollback_point_gone(root: &Path, attempt_id: &str) -> Result<bool> {
    if read_store_replacement(root)?.is_some_and(|intent| intent.id == attempt_id) {
        return Ok(false);
    }
    let runtime_marker = root.join(RUNTIME_RESTORE);
    if existing_store_file(&runtime_marker)?
        && read_runtime_restore_id(&runtime_marker)? == attempt_id
    {
        return Ok(false);
    }
    let backup = update_backup_path(root, attempt_id)?;
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let mut path = backup.as_os_str().to_os_string();
        path.push(suffix);
        if existing_store_file(Path::new(&path))? {
            return Ok(false);
        }
    }
    for name in [
        backup_manifest_name(attempt_id),
        config_backup_name(attempt_id),
    ] {
        if existing_store_file(&root.join(name))? {
            return Ok(false);
        }
    }
    // This exact attempt can no longer restore its predecessor Store. Other
    // retained backups have no authority to roll back this accepted image.
    Ok(true)
}

fn read_update_candidate_attempt(root: &Path) -> Result<Option<UpdateCandidateAttempt>> {
    read_update_marker(root, UPDATE_CANDIDATE_ATTEMPT)
}

fn read_update_marker(root: &Path, name: &str) -> Result<Option<UpdateCandidateAttempt>> {
    let marker_path = root.join(name);
    if !existing_store_file(&marker_path)? {
        return Ok(None);
    }
    validate_private_file(&marker_path)?;
    let bytes = read_private_bytes(&marker_path, 4096)?;
    let marker: UpdateCandidateAttempt = serde_json::from_slice(&bytes)
        .map_err(|_| restore_gap("invalid update candidate attempt marker"))?;
    if marker.schema != 1 || update_backup_path(root, &marker.attempt_id).is_err() {
        return Err(restore_gap("invalid update candidate attempt marker"));
    }
    Ok(Some(marker))
}

/// Keep every exact ready proof still named by either candidate marker.
/// Pruning runs in the updater too, so this does not compare the current image.
pub(crate) fn pinned_candidate_ready_health_decisions(root: &Path) -> Result<BTreeSet<String>> {
    let mut pinned = BTreeSet::new();
    for name in [UPDATE_CANDIDATE_ATTEMPT, UPDATE_ACCEPTED_CANDIDATE] {
        if let Some(marker) = read_update_marker(root, name)?
            && marker.executable_sha256.is_some()
            && let Some(ready) = matching_candidate_ready_health_decision(root, &marker)?
        {
            pinned.insert(ready);
        }
    }
    Ok(pinned)
}

fn matching_candidate_ready_health_decision(
    root: &Path,
    marker: &UpdateCandidateAttempt,
) -> Result<Option<String>> {
    let entries = fs::read_dir(root)
        .map_err(|error| io_error("list data root for update health decisions", error))?;
    let mut ready = None;
    for entry in entries {
        let entry = entry.map_err(|error| io_error("read update health decision entry", error))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(restart) = name
            .strip_prefix("update-health-")
            .and_then(|s| s.strip_suffix(".json"))
        else {
            continue;
        };
        let Ok(id) = restart.parse::<ulid::Ulid>() else {
            continue;
        };
        if id.to_string() != restart {
            continue;
        }
        let bytes = read_private_bytes(&entry.path(), eliot_client::MAX_RPC_FRAME_BYTES)?;
        let decision: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|_| restore_gap("invalid update health decision"))?;
        let backup = decision
            .get("backup")
            .and_then(serde_json::Value::as_str)
            .and_then(|value| Path::new(value).file_name())
            .and_then(|value| value.to_str())
            .and_then(update_backup_id);
        if backup == Some(marker.attempt_id.as_str())
            && decision.get("state").and_then(serde_json::Value::as_str) == Some("ready")
            && decision
                .get("sha256")
                .and_then(serde_json::Value::as_str)
                .is_none_or(|sha| marker.executable_sha256.as_deref() == Some(sha))
        {
            ready = Some(name.to_owned());
        }
    }
    Ok(ready)
}

fn no_update_backup_pending(root: &Path) -> Result<bool> {
    let entries = fs::read_dir(root)
        .map_err(|error| io_error("list data root for update evidence", error))?;
    for entry in entries {
        let entry = entry.map_err(|error| io_error("read update evidence entry", error))?;
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if name == STORE_REPLACEMENT
            || name == DIRECT_CONVERSION
            || name == RUNTIME_RESTORE
            || update_backup_id(&name).is_some()
            || update_backup_manifest_id(&name).is_some()
            || config_backup_id(&name).is_some()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Every Task Runtime opens the journal for its original start before spawn.
/// Restore and journal retirement preserve that evidence until a backup can
/// account for the start, so an orphaned segment or marker also fences it.
/// Whether any Runtime journal of this exact start exists. The Runtime writes
/// it before the first native send, so its absence means no native work began.
pub(crate) fn task_start_has_journal(
    root: &Path,
    start: &eliot_core::CommandScope,
) -> Result<bool> {
    let plugins = root.join("plugins");
    let journal = Binding::from(start).path(&plugins)?;
    let name = journal
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| restore_gap("Task start has no Runtime journal filename"))?;
    for path in [
        journal.clone(),
        plugins.join(format!("{name}.1")),
        plugins.join(format!("{name}{}", retention::RETIREMENT_SUFFIX)),
        plugins.join(format!("{name}.quarantine")),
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

#[derive(Default)]
struct ControlCursor {
    seq: i64,
    hash: String,
    end: u64,
    last_event: i64,
}

impl ControlCursor {
    fn read(
        &mut self,
        reader: &mut BufReader<&mut File>,
        raw: &mut Vec<u8>,
        end: u64,
        control_reader: Option<u8>,
    ) -> Result<(i64, i64)> {
        read_control_frame(reader, raw, end)?;
        let text = control_text(raw)?;
        let (seq, previous, first_boundary, before, after) =
            control_coordinates(text, control_reader)?;
        let expected = self.seq + 1;
        if seq != expected || previous != self.hash || first_boundary < self.last_event {
            return Err(control_gap(format!(
                "record {expected} breaks journal or Store event order"
            )));
        }
        self.seq = seq;
        self.hash = eliot_core::task_revision_digest(raw);
        self.end = reader.stream_position().map_err(journal_io)?;
        self.last_event = after;
        Ok((first_boundary, before))
    }

    fn check_head(&self, head: &ControlHead) -> Result<()> {
        if self.seq != head.seq || self.hash != head.hash || self.end != head.end {
            return Err(control_gap(format!(
                "control.log does not match the independent endpoint at record {}",
                head.seq
            )));
        }
        Ok(())
    }

    fn check_watermark(&self, watermark: &(i64, String)) -> Result<()> {
        if self.seq == watermark.0 && self.hash != watermark.1 {
            return Err(control_gap(format!(
                "Store watermark differs at record {}",
                self.seq
            )));
        }
        Ok(())
    }
}

fn control_coordinates(raw: &str, reader: Option<u8>) -> Result<(i64, String, i64, i64, i64)> {
    if let Some(reader) = reader
        && !control_reader_reads(reader, raw)
    {
        return Err(unreadable_control(reader, raw));
    }
    Store::task_control_coordinates(raw)
}

/// Boot and both rollback checks read from genesis. The rollback checkpoint
/// binds the previously observed endpoint to the bytes just read.
fn validate_control_journal(
    file: Option<&mut File>,
    head: &ControlHead,
    checkpoint: &ControlCursor,
    store: TaskControlReader<'_>,
    control_reader: Option<u8>,
) -> Result<Option<u64>> {
    let watermark = store.watermark()?;
    if head.seq < watermark.0 || watermark.0 < checkpoint.seq || head.end < checkpoint.end {
        return Err(control_gap(format!(
            "witnessed record {}, Store watermark {}, and checked prefix {} disagree",
            head.seq, watermark.0, checkpoint.seq
        )));
    }
    let mut cursor = ControlCursor::default();
    cursor.check_watermark(&watermark)?;
    let mut pending = store.next_pending(0)?;
    let mut replay_event = store.high_water()?;
    let mut replay_from = None;
    if let Some(file) = file {
        let length = file.metadata().map_err(journal_io)?.len();
        if length < head.end {
            return Err(control_gap(format!(
                "control.log is truncated before witnessed record {}",
                head.seq
            )));
        }
        file.rewind().map_err(journal_io)?;
        let mut reader = BufReader::new(file);
        let mut raw = Vec::new();
        while cursor.seq < head.seq {
            let offset = cursor.end;
            let (first_boundary, before) =
                cursor.read(&mut reader, &mut raw, head.end, control_reader)?;
            if cursor.seq == checkpoint.seq
                && (cursor.hash != checkpoint.hash || cursor.end != checkpoint.end)
            {
                return Err(control_gap(format!(
                    "previously checked prefix changed at record {}",
                    cursor.seq
                )));
            }
            cursor.check_watermark(&watermark)?;
            let seq = cursor.seq;
            if seq <= watermark.0 {
                continue;
            }
            if let Some((pending_seq, pending_hash, _)) = &pending {
                if *pending_seq != seq || pending_hash != &cursor.hash {
                    return Err(control_gap(format!(
                        "witnessed record {seq} differs from the Store obligation"
                    )));
                }
                pending = store.next_pending(seq)?;
            } else {
                if replay_event != first_boundary && replay_event != before {
                    return Err(control_gap(format!(
                        "record {seq} needs Store events through {before}; ordered evidence ends at {replay_event}"
                    )));
                }
                replay_event = cursor.last_event;
                replay_from.get_or_insert(offset);
            }
        }
        cursor.check_head(head)?;
        if length > head.end {
            let Some((seq, _, raw)) = &pending else {
                return Err(control_gap(format!(
                    "bytes after witnessed record {} have no committed Store obligation",
                    head.seq
                )));
            };
            if Some(*seq) != head.seq.checked_add(1) {
                return Err(control_gap(format!(
                    "missing pending record after witnessed record {}",
                    head.seq
                )));
            }
            let mut expected = raw.as_bytes().to_vec();
            expected.push(b'\n');
            check_control_suffix(reader.get_mut(), head.end, &expected)?;
        }
    } else {
        cursor.check_head(head)?;
    }
    if let Some(reader) = control_reader {
        while let Some((seq, hash, raw)) = pending {
            let (frame_seq, previous, first_boundary, _, after) =
                control_coordinates(&raw, Some(reader))?;
            if Some(seq) != cursor.seq.checked_add(1)
                || frame_seq != seq
                || previous != cursor.hash
                || first_boundary < cursor.last_event
                || eliot_core::task_revision_digest(raw.as_bytes()) != hash
            {
                return Err(control_gap(format!(
                    "pending record {seq} is out of Store order"
                )));
            }
            cursor.seq = seq;
            cursor.hash = hash;
            cursor.last_event = after;
            pending = store.next_pending(seq)?;
        }
    }
    Ok(replay_from)
}

pub(crate) type PendingTaskControl = (i64, String, String);

/// The append lane writes one frame and its head before advancing to the next
/// frame. After a cancelled drain, the Store may still owe both FULL ACKs.
pub(crate) fn witness_task_control(
    root: &Path,
    watermark: &(i64, String),
    pending: &PendingTaskControl,
    successor: Option<&PendingTaskControl>,
) -> Result<()> {
    let (seq, hash, _) = pending;
    let frame = checked_control_frame((watermark.0, &watermark.1), pending)?;
    let head = read_control_head(root)?
        .ok_or_else(|| control_gap(format!("control.head is missing before record {seq}")))?;
    let mut file = open_private_log_file(&root.join(CONTROL_LOG))?;
    if head.identifies(watermark) {
        let written = check_control_suffix(&mut file, head.end, &frame)?;
        file.write_all(&frame[written..]).map_err(journal_io)?;
        file.sync_all().map_err(journal_io)?;
        return write_control_head(
            root,
            &ControlHead {
                version: 1,
                seq: *seq,
                hash: hash.clone(),
                end: file.stream_position().map_err(journal_io)?,
            },
        );
    }
    let successor_frame = successor
        .map(|record| checked_control_frame((*seq, hash), record))
        .transpose()?
        .unwrap_or_default();
    let (witnessed, suffix) = if head.seq == *seq && head.hash == *hash {
        ([frame.as_slice(), &[][..]], successor_frame.as_slice())
    } else if successor.is_some_and(|(seq, hash, _)| head.seq == *seq && head.hash == *hash) {
        ([frame.as_slice(), successor_frame.as_slice()], &[][..])
    } else {
        return Err(control_gap("control.head differs from the pending prefix"));
    };
    let start = head
        .end
        .checked_sub(witnessed.iter().map(|frame| frame.len() as u64).sum())
        .ok_or_else(|| control_gap("invalid witnessed pending prefix boundary"))?;
    file.seek(SeekFrom::Start(start)).map_err(journal_io)?;
    let mut actual = Vec::new();
    for frame in witnessed {
        actual.resize(frame.len(), 0);
        file.read_exact(&mut actual).map_err(journal_io)?;
        if actual != frame {
            return Err(control_gap("witnessed pending prefix differs from Store"));
        }
    }
    check_control_suffix(&mut file, head.end, suffix)?;
    // A failed head replacement may have reached the final path before
    // reporting a directory sync failure. Re-sync before accepting it.
    file.sync_all().map_err(journal_io)?;
    sync_directory(root)
}

fn checked_control_frame(
    (previous_seq, previous_hash): (i64, &str),
    (seq, hash, raw): &PendingTaskControl,
) -> Result<Vec<u8>> {
    let (frame_seq, previous, _, _, _) = Store::task_control_coordinates(raw)?;
    if Some(*seq) != previous_seq.checked_add(1)
        || frame_seq != *seq
        || previous != previous_hash
        || eliot_core::task_revision_digest(raw.as_bytes()) != *hash
    {
        return Err(control_gap(format!(
            "pending record {seq} is out of Store order"
        )));
    }
    let mut frame = raw.as_bytes().to_vec();
    frame.push(b'\n');
    Ok(frame)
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
    let replay_from = validate_control_journal(
        Some(&mut file),
        &head,
        &ControlCursor::default(),
        store.task_control_reader()?,
        None,
    )?;
    file.sync_all().map_err(journal_io)?;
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
        let mut reader = BufReader::new(&mut file);
        let mut raw = Vec::new();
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
    while let Some((seq, hash, raw)) = store.next_task_control(0)? {
        let pending = (seq, hash, raw);
        witness_task_control(root, &store.task_control_watermark()?, &pending, None)?;
        store.acknowledge_task_control(seq, &pending.1)?;
    }
    Ok(())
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
    point.verify_config_backup(data.path())?;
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
    ProjectionReaders::new(source).read(|store| copy_database(target.path(), id, store))?;
    update_backup_path(target.path(), id)
}

/// A replacement can roll back before publication even at the same schema.
/// A direct start only needs a new snapshot for an existing Store conversion.
pub enum UpdatePlan {
    Start,
    Convert,
    Replace { schema_conversion: bool },
}

impl UpdatePlan {
    pub(crate) fn new(source: i64, target: i64, rollback: bool) -> Result<Self> {
        if source > target {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!(
                    "Store downgrade refused: replacement schema {target} is older than current schema {source}"
                ),
            ));
        }
        let schema_conversion = source != 0 && source < target;
        Ok(if rollback {
            if source == 0 {
                return Err(restore_gap(
                    "update candidate cannot initialize an empty Store",
                ));
            }
            Self::Replace { schema_conversion }
        } else if schema_conversion {
            Self::Convert
        } else {
            Self::Start
        })
    }

    pub fn schema_conversion(&self) -> bool {
        matches!(
            self,
            Self::Convert
                | Self::Replace {
                    schema_conversion: true
                }
        )
    }

    pub fn needs_backup(&self) -> bool {
        !matches!(self, Self::Start)
    }

    // The updater owns its sealed pair through health settlement. A direct
    // conversion owns a temporary pair through endpoint publication.
    pub(crate) fn before_migration(
        &self,
        root: &Path,
        store: &Store,
    ) -> Result<Option<DirectConversion>> {
        let pending = DirectConversion::read(root)?;
        if pending.is_none() && !matches!(self, Self::Convert) {
            return Ok(None);
        }
        if matches!(self, Self::Replace { .. }) {
            return Err(restore_gap(
                "finish the pending direct Store conversion before updating",
            ));
        }
        if existing_store_file(&root.join(RUNTIME_RESTORE))? {
            return Err(restore_gap(
                "finish Runtime restore with the original release before migrating the Store",
            ));
        }
        let live = live_store_identity(root)?;
        if let Some(binding) = pending {
            // The last migration may have committed even though startup failed.
            // Never snapshot that intermediate (or already current) Store again.
            if binding.live != live || binding.target > Store::SCHEMA_VERSION {
                return Err(restore_gap(
                    "pending conversion belongs to a different Store or newer release",
                ));
            }
            let point = RuntimeRestorePoint::open(root, binding.id.clone())?;
            if point.manifest.backup_hash != binding.backup_hash
                || binding.config_backup_hash
                    != config_snapshot_hash(root, &binding.id, &binding.backup_hash)?
            {
                return Err(restore_gap(
                    "pending conversion backup differs from its original snapshot",
                ));
            }
            // A prior rename may have succeeded but failed its directory sync.
            sync_directory(root)?;
            return Ok(Some(binding));
        }
        let id = ulid::Ulid::generate().to_string();
        create(root, &id, store)?;
        let backup_hash =
            BackupControlManifest::read(&root.join(backup_manifest_name(&id)))?.backup_hash;
        let binding = DirectConversion {
            live,
            target: Store::SCHEMA_VERSION,
            config_backup_hash: config_snapshot_hash(root, &id, &backup_hash)?,
            backup_hash,
            id,
        };
        let bytes = serde_json::to_vec(&binding)
            .map_err(|_| restore_gap("could not encode direct Store conversion"))?;
        replace_file_atomically(root, DIRECT_CONVERSION, &bytes, true)?;
        Ok(Some(binding))
    }
}

// The daemon lock serializes sealing, migration and publication. This marker
// pins evidence across processes, but never authorizes restoring over writes.
#[derive(serde::Serialize, serde::Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct DirectConversion {
    pub(crate) id: String,
    live: eliot_plugin::FileIdentity,
    target: i64,
    backup_hash: String,
    config_backup_hash: String,
}

impl DirectConversion {
    fn read(root: &Path) -> Result<Option<Self>> {
        let path = root.join(DIRECT_CONVERSION);
        if !existing_store_file(&path)? {
            return Ok(None);
        }
        let binding: Self = serde_json::from_slice(&read_private_bytes(&path, 4096)?)
            .map_err(|_| restore_gap("invalid direct Store conversion marker"))?;
        update_backup_path(root, &binding.id)?;
        Ok(Some(binding))
    }

    pub(crate) fn published(&self, root: &Path) -> Result<()> {
        if Self::read(root)?.as_ref() != Some(self) || live_store_identity(root)? != self.live {
            return Err(restore_gap(
                "published Store does not match the pending conversion",
            ));
        }
        // A crash after unpinning can leave an ordinary orphan for the sweep,
        // never a pending conversion pointing at a partially discarded pair.
        fs::remove_file(root.join(DIRECT_CONVERSION))
            .map_err(|error| io_error("finish direct Store conversion", error))?;
        sync_directory(root)?;
        discard_update_backup(root, &self.id)
    }
}

fn live_store_identity(root: &Path) -> Result<eliot_plugin::FileIdentity> {
    let path = root.join("eliot.db");
    #[cfg(unix)]
    {
        // Closing another descriptor for SQLite's file can release its POSIX locks.
        use std::os::unix::fs::MetadataExt;
        let metadata =
            fs::metadata(path).map_err(|error| io_error("identify live Store", error))?;
        Ok(eliot_plugin::FileIdentity::Unix {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
    #[cfg(not(unix))]
    File::open(path)
        .and_then(|file| file_identity(&file))
        .map_err(|error| io_error("identify live Store", error))
}

fn config_snapshot_hash(root: &Path, id: &str, backup_hash: &str) -> Result<String> {
    ConfigBackup::read_for_store(&root.join(config_backup_name(id)), backup_hash)
        .map(|(_, hash)| hash)
}

pub fn verify_update_backup(root: &Path, id: &str) -> Result<()> {
    let point = RuntimeRestorePoint::open(root, id.to_owned())?;
    point.verify_config_backup(root)?;
    // The updater and the staged daemon both preflight the sealed image.
    // Opening it writable, even without migrations, would change its hash.
    // A newer projection can require columns added by the live migration.
    if point.store.recorded_schema_version()? == Store::SCHEMA_VERSION {
        check_store_readback(&point.store)?;
    }
    Ok(())
}

pub(crate) fn check_store_readback(store: &Store) -> Result<()> {
    store.high_water()?;
    store.list_agents(None, 1)?;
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
    check_store_readback(&Store::open_read_only(path)?)
}

pub(crate) fn require_legacy_journal_backups_drained(root: &Path) -> Result<()> {
    for entry in fs::read_dir(root).map_err(journal_io)? {
        let entry = entry.map_err(journal_io)?;
        let name = entry.file_name();
        let Some(id) = name.to_str().and_then(update_backup_id) else {
            continue;
        };
        let backup = update_backup_path(root, id)?;
        validate_private_file(&backup)?;
        eliot_store::Store::open_read_only(&backup)?
            .require_legacy_journal_drained()
            .map_err(|error| {
                Error::new(
                    error.code,
                    format!("retained Store backup {id}: {}", error.message),
                )
            })?;
    }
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
        Self::open_with_manifest(root, id, verified_backup_manifest)
    }

    fn verify_config_backup(&self, root: &Path) -> Result<()> {
        ConfigBackup::read_for_store(
            &root.join(config_backup_name(&self.id)),
            &self.manifest.backup_hash,
        )?;
        Ok(())
    }

    // Retirement uses this only to reject candidates cheaply. It reopens the
    // exact restore points through open before repairing or retiring a journal.
    fn open_unverified(root: &Path, id: String) -> Result<Self> {
        Self::open_with_manifest(root, id, |root, id, _| {
            BackupControlManifest::read(&root.join(backup_manifest_name(id)))
        })
    }

    fn open_with_manifest(
        root: &Path,
        id: String,
        read_manifest: impl FnOnce(&Path, &str, &Path) -> Result<BackupControlManifest>,
    ) -> Result<Self> {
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
            let manifest = read_manifest(root, &id, &path)?;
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
    name.strip_prefix(CONFIG_BACKUP_PREFIX)?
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
    // Fence retries already inside the restored image before clearing
    // the startup guard. Journal replay only sees admissions after its cut.
    store.quarantine_restored_local_scans()?;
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
        if let Some(base) = name.strip_suffix(retention::RETIREMENT_SUFFIX)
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
            && runtime_journal_name(original)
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
        let recovered = if let Some(last_part) = last_part {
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
            RestoreRecord::Source {
                frame,
                batch,
                receipt,
            } => {
                if matches!(receipt, SourceReceipt::Rejected) {
                    return Ok(None);
                }
                let range = receipt.acknowledged_range();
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
                if let Some(ack) =
                    runtime_source_ack(store, start.as_ref(), batch, frame)?.filter(|ack| {
                        ack.last_seq <= high_water
                            && range
                                .is_none_or(|expected| expected == (ack.first_seq, ack.last_seq))
                    })
                {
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
    frame: u64,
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
            frame,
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
            && store.prove_task_initial_turn_retry(
                start,
                &command.op_id,
                rev,
                command.digest(),
                terminal,
            )?
        {
            return Ok(true);
        }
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
        let Some(start_intent) = store.task_runtime_intent(start)? else {
            return Ok(false);
        };
        let Some(thread_id) = start_intent.native_ref.as_deref() else {
            return Ok(false);
        };
        let turn_id = if let Some(admission) =
            store.task_turn_admission(&start.task, &command.op_id)?
        {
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
        } else if let Some((kind, fact_rev, data)) =
            store.restore_task_source_fact(start, &command.op_id)?
        {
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
        } else {
            // Early Task shutdowns journaled the native interrupt without
            // a retained stop notice. Retire one only after the exact
            // stopped Runtime and its bound turn have terminal evidence.
            let scope = eliot_core::CommandScope {
                op_id: command.op_id.clone(),
                rev,
                ..start.clone()
            };
            let Some(stop) = store.task_runtime_intent(&scope)? else {
                return Ok(false);
            };
            let Some(turn) = stop.turn_id.as_deref() else {
                return Ok(false);
            };
            if !terminal
                    || stop.intent_kind != TaskIntentKind::Stop
                    || stop.dispatch_state != TaskDispatchState::ConfirmedAbsent
                    || stop.attempt.status != eliot_core::AttemptStatus::Stopped
                    || stop.native_ref.as_deref() != Some(thread_id)
                    || stop.process_identity != start_intent.process_identity
                    || !stop.workspace.as_ref().is_some_and(|workspace| {
                        matches!(&workspace.stop_proof, Some(eliot_store::TaskStopProof::ProcessExited { identity, .. })
                            if stop.process_identity.as_ref() == Some(identity))
                    })
                    || !store.task_runtime_interrupted_turn(start, turn)?
                {
                    return Ok(false);
                }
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

#[cfg(windows)]
const LEGACY_SCRATCH_SUFFIX: &str = ".temp.json";

/// The scan and a start racing ahead of it use the same pinned receipt.
/// Only maintenance retires the marker, after the Store writer is released.
#[cfg(windows)]
async fn import_legacy_receipt(
    parent: &crate::platform::script_file::Directory,
    journal: &str,
    bytes: &[u8],
    store: &crate::rpc_latency::StoreHandle,
    expected: Option<&Binding>,
) -> Result<crate::platform::script_file::Directory> {
    use crate::platform::script_file::Directory;

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct LegacyReceipt {
        binding: Binding,
        directory: String,
        identity: String,
    }

    let old: LegacyReceipt = serde_json::from_slice(bytes)
        .map_err(|_| restore_gap("invalid legacy Runtime scratch receipt"))?;
    old.binding.scope.validate()?;
    eliot_core::validate_command_id(&old.binding.start_op_id)?;
    if old.binding.path(&parent.path)? != parent.path.join(journal)
        || expected.is_some_and(|binding| *binding != old.binding)
        || !retention::runtime_directory_name(&old.directory)
        || !old.identity.rsplit_once(':').is_some_and(|(id, created)| {
            matches!(
                serde_json::from_str(id),
                Ok(eliot_plugin::FileIdentity::Windows { .. })
            ) && created.parse::<u128>().is_ok()
        })
    {
        return Err(restore_gap("legacy Runtime scratch binding changed"));
    }
    // Absence can mean the directory moved. It does not prove migration.
    let path = parent.path.join(&old.directory);
    let directory = Directory::open(&path)?;
    let owner = retention::runtime_owner(&old.binding);
    store.read(|snapshot| {
        // A committed import can outlive the original start evidence. The
        // writer rechecks this exact receipt before accepting a replay.
        if snapshot.active_scratch(&owner)?.is_some_and(|row| {
            // Stored rows keep the spelling of the daemon that wrote them.
            path.to_str().is_some_and(|current| {
                eliot_core::workspace_path_key(&row.artifact.path)
                    == eliot_core::workspace_path_key(current)
            }) && row.artifact.identity == old.identity
        }) {
            return Ok(());
        }
        // Workspace setup may have created scratch before native dispatch.
        if let eliot_core::ExecutionScope::AgentGeneration {
            agent_id,
            generation,
        } = &old.binding.scope
        {
            // The pre-ledger receipt can outlive its Agent. The ledger keeps
            // the exact scope and reclamation still checks workspace custody.
            if old.binding.start_rev.is_none()
                && (snapshot.get_agent(agent_id)?.is_none()
                    || snapshot.get_workspace(agent_id)?.is_some_and(|workspace| {
                        workspace.target_generation == *generation
                            && workspace.start_command_id == old.binding.start_op_id
                    }))
            {
                return Ok(());
            }
        }
        prove_runtime_start(snapshot, &old.binding, journal).map(drop)
    })?;
    if directory.creation_identity()? == old.identity {
        store
            .import_runtime_scratch(owner, &path, &old.identity)
            .await?;
    } else if expected.is_none() {
        // Only maintenance can settle a verified receipt for a foreign
        // directory. The event grants no rights over its replacement.
        store.record_foreign_runtime_scratch(journal).await?;
    } else {
        return Err(restore_gap("legacy Runtime scratch was replaced"));
    }
    Ok(directory)
}

/// One post-publication pass. A crash after commit replays the same identity.
#[cfg(windows)]
pub(crate) async fn import_legacy_runtime_scratch(
    root: &Path,
    store: &crate::rpc_latency::StoreHandle,
    policy: &eliot_core::SecretPolicy,
    shutdown: &tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    use crate::platform::script_file::Directory;
    use crate::rpc_latency::RetentionWait;

    let plugins = root.join("plugins");
    let scan_error = |error| io_error("enumerate legacy Runtime scratch receipts", error);
    if !plugins.try_exists().map_err(scan_error)? {
        return Ok(());
    }
    let plugins = crate::platform::data_dir::ensure_private_data_dir(plugins)?;
    let parent = Directory::open(&plugins)?;
    for entry in parent.entries().map_err(scan_error)? {
        if *shutdown.borrow() {
            break;
        }
        let name = entry.map_err(scan_error)?.file_name();
        let Some(marker) = name.to_str() else {
            continue;
        };
        let Some(journal) = marker
            .strip_suffix(LEGACY_SCRATCH_SUFFIX)
            .filter(|s| runtime_journal_name(s))
        else {
            continue;
        };
        let mut wait = eliot_core::api::OwnerWait {
            reason: String::new(),
            next_step: "Keep the directory untouched until the receipt is corrected.".to_owned(),
            next_at_ms: None,
            owner_action: Some(
                "Check the original Runtime receipt and directory identity.".to_owned(),
            ),
        };
        let import = async {
            let mut file = parent.pinned_file(marker)?;
            let bytes = crate::platform::script_file::read(&mut file)?;
            // An unchanged corrupt receipt already has its Owner decision.
            // A corrected receipt must be eligible for import at the same path.
            wait.reason = format!(
                "Invalid legacy Runtime scratch receipt or binding {marker} (SHA-256 {}).",
                eliot_core::task_revision_digest(&bytes)
            );
            if store.read(|s| s.runtime_retention_wait_matches(marker, Some(&wait)))? {
                return Ok(());
            }
            // Keep the verified directory pinned through marker retirement.
            let _directory = import_legacy_receipt(&parent, journal, &bytes, store, None).await?;
            store.apply(RetentionWait(marker, None)).await?;
            drop(file);
            parent.remove_file(marker, &bytes)
        }
        .await;
        if let Err(error) = import {
            crate::logging::record(
                policy,
                "daemon.runtime_scratch_import_failed",
                &[("runtime_journal", journal)],
                Some(&error),
            );
            if wait.reason.is_empty()
                || !matches!(
                    error.code,
                    ErrorCode::SourceIntegrity | ErrorCode::IdentityChanged | ErrorCode::Invalid
                )
            {
                wait.reason = format!("Legacy Runtime scratch receipt {marker} is pending.");
                wait.next_step =
                    "Maintenance will retry the import on the next daemon start.".to_owned();
                wait.owner_action = None;
            }
            store.apply(RetentionWait(marker, Some(&wait))).await?;
        }
    }
    Ok(())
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

/// Control methods a reader-version-0 release replays, frozen at 06efd273a.
/// Any other method fails its boot with "unsupported owner control".
const READER_ZERO_METHODS: &[&str] = &[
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

/// Control frame shape a reader-version-0 release decodes, frozen at
/// 06efd273a (`deny_unknown_fields`, no `adoption_claim`).
#[allow(
    dead_code,
    reason = "frozen old frame shape: only the decode path is exercised"
)]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReaderZeroControlRecord {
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
    submission: Option<FrozenControlSubmission>,
}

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
    submission: Option<FrozenControlSubmission>,
    #[serde(default)]
    adoption_claim: Option<serde_json::Value>,
}

/// Submission shape readers 0 and 1 decode.
#[allow(
    dead_code,
    reason = "frozen old frame shape: only the decode path is exercised"
)]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FrozenControlSubmission {
    at: i64,
    data: serde_json::Value,
}

/// True when a release speaking control reader `reader` decodes `raw` under
/// its frozen shape and replays its method. A reader without a frozen shape
/// cannot be verified against any frame.
fn control_reader_reads(reader: u8, raw: &str) -> bool {
    // Older readers decode the frame but reject the nested TaskDefinition
    // on replay, including deferred edits that have no exported revision yet.
    if reader < 12
        && raw.contains("\"class\"")
        && serde_json::from_str::<serde_json::Value>(raw)
            .is_ok_and(|frame| frame.pointer("/payload/definition/class").is_some())
    {
        return false;
    }
    // Scanner receipts change the Store reader, not the journal frame grammar.
    let moves = (13..=14).contains(&reader);
    let reader = if matches!(reader, 10..=14) { 9 } else { reader };
    let reads_v1 = match reader {
        0 => serde_json::from_str::<ReaderZeroControlRecord>(raw).is_ok_and(|record| {
            record.version == 1
                && record
                    .payload
                    .get("check_binding")
                    .is_none_or(serde_json::Value::is_null)
                && READER_ZERO_METHODS.contains(&record.method.as_str())
        }),
        1..=9 => serde_json::from_str::<ReaderOneControlRecord>(raw).is_ok_and(|record| {
            record.version == 1
                && (reader >= 4
                    || record
                        .payload
                        .get("check_binding")
                        .is_none_or(serde_json::Value::is_null))
                && (record.method == "task.adopt"
                    || (moves && record.method == "task.move")
                    || (reader >= 2
                        && record.method == eliot_store::BOUND_LAUNCH_TASK_CREATE_METHOD)
                    || READER_ZERO_METHODS.contains(&record.method.as_str()))
        }),
        _ => false,
    };
    reads_v1
        || (matches!(reader, 8 | 9) && field_edit_control_v2(raw))
        || (reader == 9
            && serde_json::from_str::<ReaderOneControlRecord>(raw).is_ok_and(|record| {
                record.version == 3
                    && matches!(record.method.as_str(), "task.resume" | "task.infra_fixed")
            }))
}

fn field_edit_control_v2(raw: &str) -> bool {
    // Freeze the v2 delta: the same top-level shape plus exactly one
    // fingerprint on task.edit. Store checks its validity after this gate.
    let Ok(serde_json::Value::Object(mut frame)) = serde_json::from_str(raw) else {
        return false;
    };
    if frame.get("version").and_then(serde_json::Value::as_u64) != Some(2)
        || frame.get("method").and_then(serde_json::Value::as_str) != Some("task.edit")
        || !frame
            .remove("field_intent_v1")
            .is_some_and(|value| value.is_string())
    {
        return false;
    }
    serde_json::from_value::<ReaderOneControlRecord>(serde_json::Value::Object(frame)).is_ok()
}

fn unreadable_control(reader: u8, raw: &str) -> Error {
    let frame = serde_json::from_str::<serde_json::Value>(raw).unwrap_or_default();
    Error::new(
        ErrorCode::RollbackHeld,
        format!(
            "the previous release (control reader {reader}) cannot read control record {} ({}); rollback would stop its boot",
            frame["seq"],
            frame["method"].as_str().unwrap_or("undecodable"),
        ),
    )
}

fn open_rollback_control_journal(root: &Path) -> Result<(ControlHead, Option<File>)> {
    let path = root.join(CONTROL_LOG);
    let head = read_control_head(root)?;
    let file = if existing_store_file(&path)? {
        validate_private_file(&path)?;
        Some(File::open(&path).map_err(journal_io)?)
    } else {
        None
    };
    let length = file
        .as_ref()
        .map_or(Ok(0), |file| file.metadata().map(|m| m.len()))
        .map_err(journal_io)?;
    match head {
        Some(head) if head.end <= length => Ok((head, file)),
        Some(head) => Err(control_gap(format!(
            "control.log is truncated before witnessed record {}",
            head.seq
        ))),
        None if length == 0 => Ok((ControlHead::empty(), file)),
        None => Err(control_gap(
            "control.head is missing, so the tail endpoint is unknown",
        )),
    }
}

#[derive(Clone, Copy)]
pub struct RollbackReaders {
    pub control: u8,
    pub worktree_acl_bytes: u32,
}

impl RollbackReaders {
    pub fn check_worktree_acl(self, store: &Path) -> Result<()> {
        if let Some((agent, bytes)) =
            oversized_worktree_acl_journal(store, self.worktree_acl_bytes)?
        {
            return Err(Error::new(
                ErrorCode::RollbackHeld,
                format!(
                    "the previous release can read worktree ACL journals up to {} bytes, but Agent {agent} has a retained {bytes}-byte journal; use the current release to settle the removal before rolling back",
                    self.worktree_acl_bytes,
                ),
            )
            .with_where(ACL_ROLLBACK_UNREADABLE));
        }
        Ok(())
    }
}

/// A prefix verified before taking the restart lease, bound to its open file.
/// The settled checks re-read it to detect in-place changes since the pre-scan.
pub struct RollbackReaderCheck {
    readers: RollbackReaders,
    cursor: ControlCursor,
    file: Option<File>,
}

impl RollbackReaderCheck {
    pub fn scan(root: &Path, store: &Path, readers: RollbackReaders) -> Result<Self> {
        readers.check_worktree_acl(store)?;
        let (head, mut file) = open_rollback_control_journal(root)?;
        // While the daemon is live, acknowledgment can advance past the head
        // we opened. Only the settled checks compare a simultaneous boundary.
        let watermark = read_task_control_store(store, |store| {
            verify_rollback_store_reader(&store, readers.control)?;
            store.watermark()
        })?;
        let mut cursor = ControlCursor::default();
        if let Some(file) = &mut file {
            let mut journal = BufReader::new(file);
            let mut raw = Vec::new();
            while cursor.seq < head.seq.min(watermark.0) {
                cursor.read(&mut journal, &mut raw, head.end, Some(readers.control))?;
            }
        }
        cursor.check_watermark(&watermark)?;
        if cursor.seq == head.seq {
            cursor.check_head(&head)?;
        }
        Ok(Self {
            readers,
            cursor,
            file,
        })
    }

    pub fn recheck(&self, root: &Path, store: &Path) -> Result<()> {
        self.readers.check_worktree_acl(store)?;
        let (head, mut file) = open_rollback_control_journal(root)?;
        if let Some(original) = &self.file {
            let identity = file
                .as_ref()
                .map(file_identity)
                .transpose()
                .map_err(journal_io)?;
            if identity != Some(file_identity(original).map_err(journal_io)?) {
                return Err(control_gap(
                    "control.log was replaced after the rollback scan",
                ));
            }
        }
        read_task_control_store(store, |store| {
            verify_rollback_store_reader(&store, self.readers.control)?;
            validate_control_journal(
                file.as_mut(),
                &head,
                &self.cursor,
                store,
                Some(self.readers.control),
            )
            .map(|_| ())
        })
    }
}

fn verify_rollback_store_reader(store: &TaskControlReader<'_>, reader: u8) -> Result<()> {
    if reader < 14
        && let Some(task) = store.pending_detached_check_task()?
    {
        return Err(Error::new(
            ErrorCode::RollbackHeld,
            format!(
                "Task {task} has a detached CheckRun that rollback target control reader {reader} cannot recover"
            ),
        ));
    }
    if reader < 13 && store.has_executor_move()? {
        return Err(Error::new(
            ErrorCode::RollbackHeld,
            "Stored executor moves require control reader 13",
        ));
    }
    if reader < 12 && store.has_task_class()? {
        return Err(Error::new(
            ErrorCode::RollbackHeld,
            "Stored Task definitions with a class require control reader 12",
        ));
    }
    if reader < 11
        && let Some(task) = store.pending_local_scanner_task(reader)?
    {
        return Err(Error::new(
            ErrorCode::RollbackHeld,
            format!(
                "Task {task} has a retained scanner process receipt that rollback target control reader {reader} cannot finish"
            ),
        ));
    }
    let reader = if reader == 8 { 6 } else { reader };
    if reader != 6
        && reader < 7
        && let Some(agent) = store.detached_workspace_agent()?
    {
        return Err(Error::new(
            ErrorCode::RollbackHeld,
            format!(
                "Agent a{agent} retains a verified detached Workspace; rollback requires detached Workspace reader 6 or combined reader 7"
            ),
        ));
    }
    if reader == 2
        && let Some(task) = store.transferred_workspace_task()?
    {
        return Err(Error::new(
            ErrorCode::RollbackHeld,
            format!(
                "Task {task} still owns a transferred Workspace; rollback requires control journal compatibility version 3"
            ),
        ));
    }
    if reader < 5
        && let Some(task) = store.pending_nonterminal_restart_clean_cleanup_task()?
    {
        return Err(Error::new(
            ErrorCode::RollbackHeld,
            format!(
                "Task {task} has a pending restart-clean Workspace release; rollback target control reader {reader} cannot finish it (requires compatibility version 5)"
            ),
        ));
    }
    Ok(())
}

/// Validate a settled journal against the Store the previous release will open.
pub fn check_rollback_readers(root: &Path, store: &Path, readers: RollbackReaders) -> Result<()> {
    RollbackReaderCheck {
        readers,
        cursor: ControlCursor::default(),
        file: None,
    }
    .recheck(root, store)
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

/// Preserve the sealed bytes under a private namespace that has no restore
/// authority. Each verified leaf is published atomically; replay may reuse a
/// complete prefix from an interrupted copy but never replaces mismatched evidence.
fn archive_update_evidence(
    root: &Path,
    id: &str,
    manifest: &BackupControlManifest,
    config_hash: &str,
) -> Result<PathBuf> {
    let backup_hash = manifest.backup_hash.as_str();
    let source = update_backup_path(root, id)?;
    let manifest_name = backup_manifest_name(id);
    let config_name = config_backup_name(id);
    let manifest_bound = MAX_BACKUP_MANIFEST_BYTES as usize;
    let manifest_raw = read_private_bytes(&root.join(&manifest_name), manifest_bound)?;
    let observed: BackupControlManifest = serde_json::from_slice(&manifest_raw)
        .map_err(|_| restore_gap("invalid rollback evidence manifest"))?;
    let config_raw = read_private_bytes(&root.join(&config_name), MAX_CONFIG_BACKUP_BYTES)?;
    let (_, observed_config_hash) = ConfigBackup::decode(&config_raw, backup_hash)?;
    if &observed != manifest || observed_config_hash != config_hash {
        return Err(restore_gap(
            "sealed rollback manifests changed before archival",
        ));
    }
    let directory = root.join("rollback-evidence");
    ensure_private_root(&directory)?;
    eliot_client::data_dir::validate_private_root(&directory)?;
    let backup = update_backup_path(&directory, id)?;
    if !existing_store_file(&backup)? {
        let temporary = directory.join(format!(".copy-{}", ulid::Ulid::generate()));
        let mut output = create_new_private_file(&temporary)
            .map_err(|error| io_error("create private rollback evidence", error))?;
        let copied = (|| {
            validate_private_file(&source)?;
            let mut input = File::open(&source)
                .map_err(|error| io_error("open sealed rollback evidence", error))?;
            std::io::copy(&mut input, &mut output)
                .map_err(|error| io_error("copy sealed rollback evidence", error))?;
            output
                .sync_all()
                .map_err(|error| io_error("sync sealed rollback evidence", error))?;
            drop(output);
            if hash_file(&temporary, "verify copied rollback evidence")? != backup_hash {
                return Err(restore_gap("sealed rollback evidence changed during copy"));
            }
            require_absent(&backup)?;
            replace_file(&temporary, &backup)
        })();
        if copied.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        copied?;
    }
    validate_private_file(&backup)?;
    if hash_file(&backup, "verify sealed rollback evidence")? != backup_hash {
        return Err(restore_gap(
            "archived rollback Store differs from the sealed Store",
        ));
    }
    for (name, raw, bound) in [
        (&manifest_name, manifest_raw, manifest_bound),
        (&config_name, config_raw, MAX_CONFIG_BACKUP_BYTES),
    ] {
        let destination = directory.join(name);
        if existing_store_file(&destination)? {
            if read_private_bytes(&destination, bound)? != raw {
                return Err(restore_gap(
                    "archived rollback manifest differs from sealed evidence",
                ));
            }
        } else {
            replace_file_atomically(&directory, name, &raw, true)?;
        }
    }
    let archived = BackupControlManifest::read(&directory.join(manifest_name))?;
    let (_, archived_config_hash) =
        ConfigBackup::read_for_store(&directory.join(config_name), backup_hash)?;
    if &archived != manifest || archived_config_hash != config_hash {
        return Err(restore_gap(
            "archived rollback manifests differ from the verified evidence",
        ));
    }
    sync_directory(&directory)?;
    sync_directory(root)?;
    Ok(backup)
}

/// Retain the exact sealed evidence without taking any Store-replacement
/// authority. The updater still owns the transition and the active backup.
pub fn archive_verified_update_backup(root: &Path, id: &str) -> Result<Option<PathBuf>> {
    let backup = update_backup_path(root, id)?;
    if !existing_store_file(&backup)? {
        if existing_store_file(&root.join(backup_manifest_name(id)))?
            || existing_store_file(&root.join(config_backup_name(id)))?
        {
            return Err(restore_gap(
                "sealed rollback Store is missing; retain remaining evidence",
            ));
        }
        return Ok(None);
    }
    let point = RuntimeRestorePoint::open(root, id.to_owned())?;
    let (_, config_hash) = ConfigBackup::read_for_store(
        &root.join(config_backup_name(id)),
        &point.manifest.backup_hash,
    )?;
    let manifest = point.manifest;
    drop(point.store);
    archive_update_evidence(root, id, &manifest, &config_hash).map(Some)
}

pub fn restore_update_backup(
    root: &Path,
    id: &str,
    previous: &DaemonInfo,
    previous_release_sha256: &str,
    lock: &DaemonLock,
) -> Result<PathBuf> {
    verify_update_unpublished(root, previous, lock)?;
    if !eliot_core::is_lowercase_hex(previous_release_sha256, 64) {
        return Err(restore_gap("previous release identity cannot be verified"));
    }
    let intent_path = root.join(STORE_REPLACEMENT);
    require_absent(&intent_path)?;
    require_absent(&root.join(RUNTIME_RESTORE))?;
    let point = RuntimeRestorePoint::open(root, id.to_owned())?;
    let (_, config_backup_hash) = ConfigBackup::read_for_store(
        &root.join(config_backup_name(id)),
        &point.manifest.backup_hash,
    )?;
    let manifest = point.manifest;
    drop(point.store);
    let evidence = archive_update_evidence(root, id, &manifest, &config_backup_hash)?;
    let backup_hash = manifest.backup_hash;
    let intent = StoreReplacement {
        id: id.to_owned(),
        previous: previous.clone(),
        previous_release_sha256: previous_release_sha256.to_owned(),
        config_backup_hash,
        backup_hash,
    };
    let bytes = serde_json::to_vec(&intent)
        .map_err(|_| restore_gap("could not encode Store replacement intent"))?;
    replace_file_atomically(root, STORE_REPLACEMENT, &bytes, true)?;
    finish_store_replacement(root, &intent)?;
    Ok(evidence)
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoreReplacement {
    id: String,
    previous: DaemonInfo,
    previous_release_sha256: String,
    backup_hash: String,
    config_backup_hash: String,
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
    attempt: Option<&str>,
) -> Result<()> {
    data.check_lock(lock)?;
    let root = data.path();
    if let Some(intent) = read_store_replacement(root)? {
        if attempt.is_some()
            || !eliot_core::is_lowercase_hex(&intent.previous_release_sha256, 64)
            || release_sha256 != Some(intent.previous_release_sha256.as_str())
        {
            return Err(restore_gap(
                "start the previously verified release to finish the pending Store replacement",
            ));
        }
        return finish_store_replacement(root, &intent);
    }
    let marker = root.join(RUNTIME_RESTORE);
    if existing_store_file(&marker)? {
        if attempt.is_some() {
            return Err(restore_gap(
                "finish the pending Runtime restore before starting another update",
            ));
        }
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

fn finish_store_replacement(root: &Path, intent: &StoreReplacement) -> Result<()> {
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
    let (config, hash) = ConfigBackup::read_for_store(
        &root.join(config_backup_name(&intent.id)),
        &intent.backup_hash,
    )?;
    if hash != intent.config_backup_hash {
        return Err(restore_gap(
            "config.toml backup differs from the replacement intent",
        ));
    }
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
        config.restore(root)?;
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
        config.restore(root)?;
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
    fs::remove_file(root.join(STORE_REPLACEMENT))
        .map_err(|error| io_error("finish Store replacement", error))?;
    sync_directory(root)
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
    if DirectConversion::read(root)?.is_some_and(|binding| binding.id == id)
        || read_store_replacement(root)?.is_some_and(|intent| intent.id == id)
        || (existing_store_file(&runtime_marker)?
            && read_runtime_restore_id(&runtime_marker)? == id)
    {
        return Err(restore_gap(
            "backup cleanup cannot overtake a pending Store conversion or restore",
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
    for name in [backup_manifest_name(id), config_backup_name(id)] {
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

/// An orphaned update Store WAL/SHM pair or leaf removed as stale.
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

/// Remove only old, unreferenced update Store WAL/SHM files.
/// Age is not permission to discard sealed Store or rollback evidence.
/// Call after `resume_store_replacement` so pending restore runs first.
pub(crate) fn discard_stale_update_backups<G>(
    root: &Path,
    mut try_sidecar_guard: impl FnMut(&str) -> Result<G>,
) -> Result<StaleBackupSweep> {
    let replacement = read_store_replacement(root)?.map(|intent| intent.id);
    let conversion = DirectConversion::read(root)?.map(|binding| binding.id);
    let runtime_marker = root.join(RUNTIME_RESTORE);
    let restoring = if existing_store_file(&runtime_marker)? {
        Some(read_runtime_restore_id(&runtime_marker)?)
    } else {
        None
    };
    let candidate_attempt = read_update_candidate_attempt(root)?.map(|marker| marker.attempt_id);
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
        let Some(id) = name
            .strip_suffix("-wal")
            .or_else(|| name.strip_suffix("-shm"))
            .and_then(update_backup_id)
        else {
            continue;
        };
        // Unknown names are never touched; only canonical update ids qualify.
        if update_backup_path(root, id).is_err() {
            continue;
        }
        if Some(id) == replacement.as_deref()
            || Some(id) == conversion.as_deref()
            || Some(id) == restoring.as_deref()
            || Some(id) == candidate_attempt.as_deref()
            || health_retained.contains(id)
        {
            continue;
        }
        let stale = fs::symlink_metadata(entry.path())
            .and_then(|metadata| metadata.modified())
            .ok()
            .is_some_and(stale_update_backup_file);
        if stale {
            candidates.insert(id.to_owned());
        }
    }
    let mut sweep = StaleBackupSweep {
        discarded: Vec::new(),
        failed: Vec::new(),
    };
    for id in candidates {
        // The daemon lock keeps conversion/replacement/restore/candidate
        // markers stable. The existing operator transition lock serializes
        // this final check and unlink with update health publication.
        let _transition = match crate::platform::data_dir::lock_transition(root) {
            Ok(lock) => lock,
            Err(error) => {
                sweep.failed.push((id, error.to_string()));
                continue;
            }
        };
        // Direct Owner restart RPCs need not hold the operator lock.
        // For one orphan ID, take their read-side fence without waiting, in
        // operator-lock order. Recheck all references under both guards.
        let _sidecar_guard = match try_sidecar_guard(&id) {
            Ok(guard) => guard,
            Err(error) => {
                sweep.failed.push((id, error.to_string()));
                continue;
            }
        };
        match stale_backup_is_referenced(root, &id) {
            Ok(true) => {
                sweep
                    .failed
                    .push((id, "backup became referenced before deletion".to_owned()));
                continue;
            }
            Ok(false) => {}
            Err(error) => {
                sweep.failed.push((id, error.to_string()));
                continue;
            }
        }
        match discard_orphan_update_sidecars(root, &id) {
            Ok(Some(bytes)) => sweep.discarded.push(StaleBackupDiscard { id, bytes }),
            Ok(None) => {}
            Err(error) => sweep.failed.push((id, error.to_string())),
        }
    }
    Ok(sweep)
}

fn stale_update_backup_file(modified: SystemTime) -> bool {
    const AGE: Duration = Duration::from_secs(24 * 60 * 60);
    SystemTime::now()
        .duration_since(modified)
        .is_ok_and(|age| age >= AGE)
}

/// Sidecar-only discovery never authorizes whole-bundle deletion. The caller
/// holds the same transition lock and rechecks the same retained references.
fn discard_orphan_update_sidecars(root: &Path, id: &str) -> Result<Option<u64>> {
    let directory = crate::platform::script_file::Directory::open(root)?;
    let backup = update_backup_path(root, id)?;
    let mut journal = backup.as_os_str().to_owned();
    journal.push("-journal");
    let evidence = [
        backup,
        root.join(backup_manifest_name(id)),
        root.join(config_backup_name(id)),
        PathBuf::from(journal),
    ];
    let mut bytes = None;
    for kind in ["wal", "shm"] {
        let name = format!(".eliot.db.update-{id}.tmp-{kind}");
        if !existing_store_file(&root.join(&name))? {
            continue;
        }
        let identity = file_identity(&directory.file(&name)?)
            .map_err(|error| io_error("pin orphan update sidecar", error))?;
        let mut size = 0;
        if directory.remove_update_file_if(&name, |file| {
            if file_identity(file).map_err(|error| io_error("identify update sidecar", error))?
                != identity
            {
                return Err(Error::new(
                    ErrorCode::IdentityChanged,
                    "update sidecar changed before cleanup",
                ));
            }
            // Do the last evidence check with this exact leaf pinned.
            for path in &evidence {
                if existing_store_file(path)? {
                    return Ok(false);
                }
            }
            let metadata = file
                .metadata()
                .map_err(|error| io_error("inspect pinned update sidecar", error))?;
            let modified = metadata
                .modified()
                .map_err(|error| io_error("read pinned update sidecar age", error))?;
            size = metadata.len();
            Ok(stale_update_backup_file(modified))
        })? {
            *bytes.get_or_insert(0) += size;
            sync_directory(root)?;
        }
    }
    Ok(bytes)
}

fn stale_backup_is_referenced(root: &Path, id: &str) -> Result<bool> {
    if DirectConversion::read(root)?.is_some_and(|binding| binding.id == id)
        || read_store_replacement(root)?.is_some_and(|intent| intent.id == id)
    {
        return Ok(true);
    }
    let runtime_marker = root.join(RUNTIME_RESTORE);
    if existing_store_file(&runtime_marker)? && read_runtime_restore_id(&runtime_marker)? == id {
        return Ok(true);
    }
    if read_update_candidate_attempt(root)?.is_some_and(|marker| marker.attempt_id == id) {
        return Ok(true);
    }
    Ok(health_retained_backup_ids(root)?.contains(id))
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

#[cfg(test)]
mod backup_config_tests {
    use super::*;

    #[test]
    fn stale_update_sweep_removes_only_unreferenced_orphan_sidecars() {
        struct Scratch(PathBuf);
        impl Drop for Scratch {
            fn drop(&mut self) {
                for entry in fs::read_dir(&self.0).into_iter().flatten().flatten() {
                    let _ = fs::remove_file(entry.path());
                }
                let _ = fs::remove_dir(&self.0);
            }
        }
        let root = Scratch(
            std::env::temp_dir().join(format!("swarm-orphan-sidecars-{}", ulid::Ulid::generate())),
        );
        let data = DataDir::open(&root.0).unwrap();
        let old = SystemTime::now() - Duration::from_secs(2 * 24 * 60 * 60);
        let write_sidecar = |id: &str, kind: &str, modified| {
            let path = data
                .path()
                .join(format!(".eliot.db.update-{id}.tmp-{kind}"));
            let mut file = create_new_private_file(&path).unwrap();
            file.write_all(b"sidecar").unwrap();
            file.set_modified(modified).unwrap();
            path
        };
        let orphan = "0000000000000000000000000A";
        let failed = "0000000000000000000000000B";
        let young = "0000000000000000000000000C";
        let with_main = "0000000000000000000000000D";
        let linked = "0000000000000000000000000E";
        let late_ref = "0000000000000000000000000H";
        let sealed = "0000000000000000000000000K";
        let manifest_only = "0000000000000000000000000M";
        let wal = write_sidecar(orphan, "wal", old);
        let shm = write_sidecar(orphan, "shm", old);
        let retained = write_sidecar(failed, "wal", old);
        let recent = write_sidecar(young, "shm", SystemTime::now());
        let late_retained = write_sidecar(late_ref, "wal", old);
        let unknown = write_sidecar("0000000000000000000000000f", "wal", old);
        let sidecar = write_sidecar(with_main, "wal", old);
        let main = update_backup_path(data.path(), with_main).unwrap();
        let link = write_sidecar(linked, "wal", old);
        let mut evidence = Vec::new();
        for path in [
            update_backup_path(data.path(), sealed).unwrap(),
            data.path().join(backup_manifest_name(sealed)),
            data.path().join(config_backup_name(sealed)),
            data.path().join(backup_manifest_name(manifest_only)),
        ] {
            let mut file = create_new_private_file(&path).unwrap();
            file.write_all(b"retained evidence").unwrap();
            file.set_modified(old).unwrap();
            evidence.push(path);
        }
        let sealed_sidecar = write_sidecar(sealed, "wal", old);
        let other = data.path().join("unrelated-file");
        fs::hard_link(&link, &other).unwrap();
        let retain_failed = |restart: &str, id: &str| {
            let decision = serde_json::json!({
                "state": "rollback_failed",
                "backup": update_backup_path(data.path(), id).unwrap(),
            });
            replace_file_atomically(
                data.path(),
                &format!("update-health-{restart}.json"),
                &serde_json::to_vec(&decision).unwrap(),
                true,
            )
            .unwrap();
        };
        retain_failed("0000000000000000000000000G", failed);

        // The selected sidecars exist before discovery. Restore a main file
        // only after discovery, at the guard boundary before deletion.
        let sweep = discard_stale_update_backups(data.path(), |id| {
            if id == with_main {
                create_new_private_file(&main)
                    .unwrap()
                    .write_all(b"restored main")
                    .unwrap();
            } else if id == late_ref {
                retain_failed("0000000000000000000000000J", late_ref);
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(sweep.discarded.len(), 1);
        assert_eq!(sweep.discarded[0].id, orphan);
        assert_eq!(sweep.discarded[0].bytes, 14);
        assert_eq!(sweep.failed.len(), 2);
        assert_eq!(sweep.failed[0].0, linked);
        assert_eq!(sweep.failed[1].0, late_ref);
        assert!(!wal.exists() && !shm.exists());
        for path in [
            retained,
            late_retained,
            sealed_sidecar,
            recent,
            unknown,
            sidecar,
            link,
            other,
        ] {
            assert_eq!(fs::read(path).unwrap(), b"sidecar");
        }
        assert_eq!(fs::read(main).unwrap(), b"restored main");
        for path in evidence {
            assert_eq!(fs::read(path).unwrap(), b"retained evidence");
        }
        let repeat = discard_stale_update_backups(data.path(), |_| Ok(())).unwrap();
        assert!(repeat.discarded.is_empty());
    }

    #[test]
    fn archive_update_evidence_replays_partial_and_rejects_conflicting_manifests() {
        let id = ulid::Ulid::generate().to_string();
        let dir = tempfile::tempdir().unwrap();
        let data = DataDir::open(dir.path().join("data")).unwrap();
        let root = data.path();
        let sealed = b"exact sealed test bytes";
        let source = update_backup_path(root, &id).unwrap();
        create_new_private_file(&source)
            .unwrap()
            .write_all(sealed)
            .unwrap();
        let backup_hash = hash_file(&source, "fingerprint test file").unwrap();
        let mut manifest = BackupControlManifest {
            version: BACKUP_MANIFEST_VERSION,
            backup_hash,
            event_high_water: 5,
            control_seq: 4,
            control_hash: "control-boundary".into(),
            runtime_sources: Some(Vec::new()),
        };
        let manifest_name = backup_manifest_name(&id);
        let raw = serde_json::to_vec(&manifest).unwrap();
        replace_file_atomically(root, &manifest_name, &raw, true).unwrap();
        write_config_backup(root, &id, &manifest.backup_hash).unwrap();
        let (_, config_hash) = ConfigBackup::read_for_store(
            &root.join(config_backup_name(&id)),
            &manifest.backup_hash,
        )
        .unwrap();

        // A matching DB leaf alone is a recoverable prefix, not a published
        // return value. Conflict in a later leaf must never replace evidence.
        let directory = root.join("rollback-evidence");
        ensure_private_root(&directory).unwrap();
        let archived = update_backup_path(&directory, &id).unwrap();
        create_new_private_file(&archived)
            .unwrap()
            .write_all(sealed)
            .unwrap();
        assert_eq!(
            archive_update_evidence(root, &id, &manifest, &config_hash).unwrap(),
            archived
        );
        assert_eq!(
            archive_update_evidence(root, &id, &manifest, &config_hash).unwrap(),
            archived
        );
        assert_eq!(fs::read(directory.join(&manifest_name)).unwrap(), raw);

        manifest.control_seq += 1;
        let changed = serde_json::to_vec(&manifest).unwrap();
        replace_file_atomically(root, &manifest_name, &changed, true).unwrap();
        assert!(archive_update_evidence(root, &id, &manifest, &config_hash).is_err());
        assert_eq!(fs::read(directory.join(&manifest_name)).unwrap(), raw);
        assert_eq!(fs::read(&source).unwrap(), sealed);
        assert!(!root.join(STORE_REPLACEMENT).exists());
        dir.close().unwrap();
    }

    #[test]
    fn config_backup_must_match_the_sealed_store_and_original_config() {
        struct Scratch(PathBuf, String);
        impl Drop for Scratch {
            fn drop(&mut self) {
                let _ = fs::remove_file(self.0.join(CONFIG_FILE));
                let _ = fs::remove_file(self.0.join(config_backup_name(&self.1)));
                let _ = fs::remove_dir(&self.0);
            }
        }

        let id = ulid::Ulid::generate().to_string();
        let root = Scratch(
            std::env::temp_dir().join(format!("swarm-backup-config-{id}")),
            id.clone(),
        );
        crate::platform::data_dir::create_stand_root(&root.0).unwrap();
        let first_store = eliot_core::task_revision_digest(b"first fixture store");
        let next_store = eliot_core::task_revision_digest(b"second fixture store");
        let config = "[daemon]\n";
        replace_file_atomically(&root.0, CONFIG_FILE, config.as_bytes(), true).unwrap();
        write_config_backup(&root.0, &id, &first_store).unwrap();

        let backup_name = config_backup_name(&id);
        let path = root.0.join(&backup_name);
        let (mut captured, _) = ConfigBackup::read_for_store(&path, &first_store).unwrap();
        assert_eq!(captured.config.as_deref(), Some(config));
        assert!(
            ConfigBackup::read_for_store(&path, &next_store)
                .is_err_and(|error| error.code == ErrorCode::SourceIntegrity)
        );

        captured.config = Some("[mail]\n".to_owned());
        let tampered = serde_json::to_vec(&captured).unwrap();
        replace_file_atomically(&root.0, &backup_name, &tampered, true).unwrap();
        assert!(
            ConfigBackup::read_for_store(&path, &first_store)
                .is_err_and(|error| error.code == ErrorCode::SourceIntegrity)
        );
    }
}
