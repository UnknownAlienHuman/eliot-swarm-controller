//! Durable in-flight facts for the current Runtime transport.
use eliot_core::{
    BatchAck, CommandScope, Error, ErrorCode, ExecutionScope, Result, SourceBatch, TaskSourceBatch,
    canonical_json_sha256,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

const MAGIC: &[u8; 8] = b"SWARMRT\x01";
const HEADER_BYTES: usize = 24;
const MAX_BYTES: u64 = 64 * 1024 * 1024;
const MAX_FRAME: usize = eliot_core::limits::MAX_FRAME_BYTES;
const PENDING_LIMIT: u64 = MAX_BYTES - 2 * MAX_FRAME as u64;
const ROLLOVER: &[u8] = br#"{"kind":"rollover"}"#;
pub const CAPACITY_LOCATION: &str = "runtime.journal.outstanding";
pub const CAPACITY_REPORT: &str = "runtime.journal_full";
pub const DAMAGED_FRAME: &str = "runtime.journal.frame";

type TailDiagnostic = fn(&str, u64, u64);
static TAIL_DIAGNOSTIC: OnceLock<TailDiagnostic> = OnceLock::new();

pub fn observe_incomplete_tail(observer: TailDiagnostic) {
    let _ = TAIL_DIAGNOSTIC.set(observer);
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Binding {
    pub scope: ExecutionScope,
    pub start_op_id: String,
    pub start_rev: Option<i64>,
}

impl Binding {
    pub fn read(root: &mut File) -> Result<Self> {
        let length = root.metadata().map_err(|_| journal_io())?.len();
        let Some((Record::Binding { binding }, _)) = read_frame(root, length, 0, 1)? else {
            return Err(integrity("Runtime journal starts without a scope binding"));
        };
        binding.scope.validate()?;
        eliot_core::validate_command_id(&binding.start_op_id)?;
        Ok(binding)
    }

    pub fn path(&self, root: &Path) -> Result<PathBuf> {
        let key = serde_json::to_vec(&self.scope)
            .map_err(|_| integrity("Runtime journal scope could not be encoded"))?;
        let key = eliot_core::task_revision_digest(&key);
        let start = eliot_core::task_revision_digest(self.start_op_id.as_bytes());
        Ok(root.join(format!("runtime-{key}-{start}.journal")))
    }
}

impl From<&crate::AgentStartParams> for Binding {
    fn from(params: &crate::AgentStartParams) -> Self {
        Self {
            scope: ExecutionScope::AgentGeneration {
                agent_id: params.agent_id.clone(),
                generation: params.generation,
            },
            start_op_id: params.command_id.clone(),
            start_rev: None,
        }
    }
}

impl From<&CommandScope> for Binding {
    fn from(scope: &CommandScope) -> Self {
        Self {
            scope: scope.execution_scope(),
            start_op_id: scope.op_id.clone(),
            start_rev: Some(scope.rev),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Sending {
    pub op_id: String,
    pub rev: Option<i64>,
    pub method: String,
    digest: [u8; 32],
}

impl Sending {
    /// Read-only access to the payload digest for restore proofs.
    pub fn digest(&self) -> &[u8; 32] {
        &self.digest
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Batch {
    Agent {
        batch: SourceBatch,
        refused: Vec<usize>,
    },
    Child {
        producer: ExecutionScope,
        batch: SourceBatch,
    },
    Task(TaskSourceBatch),
}

impl Batch {
    fn diagnostics_only(&self) -> bool {
        let events = match self {
            Self::Agent { batch, .. } | Self::Child { batch, .. } => &batch.events,
            Self::Task(batch) => &batch.events,
        };
        events
            .iter()
            .all(|e| e.kind == eliot_core::UNCLASSIFIED_NATIVE_EVENT)
    }

    fn belongs_to(&self, binding: &Binding, producer_owned: bool) -> bool {
        match self {
            Self::Agent { batch, .. } => identifies_agent(&binding.scope, batch),
            Self::Child { producer, batch } => {
                producer_owned
                    && producer == &binding.scope
                    && matches!(producer, ExecutionScope::AgentGeneration { agent_id, .. } if agent_id != &batch.agent_id)
                    && batch.generation > 0
            }
            Self::Task(batch) => batch.scope.execution_scope() == binding.scope,
        }
    }

    fn cursor(&self) -> Option<&str> {
        match self {
            Self::Agent { batch, .. } | Self::Child { batch, .. } => batch.cursor.as_deref(),
            Self::Task(batch) => batch.cursor.as_deref(),
        }
    }
}

fn identifies_agent(scope: &ExecutionScope, batch: &SourceBatch) -> bool {
    matches!(scope, ExecutionScope::AgentGeneration { agent_id, generation }
        if agent_id == &batch.agent_id && *generation == batch.generation)
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Record {
    Binding {
        binding: Binding,
    },
    Sending {
        command: Sending,
    },
    Source {
        batch: Batch,
        digest: [u8; 32],
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        producer_owned: bool,
    },
    Ack {
        source_frame: u64,
        digest: [u8; 32],
        cursor: Option<String>,
        first_seq: i64,
        last_seq: i64,
    },
    Rejected {
        source_frame: u64,
        digest: [u8; 32],
    },
    Rollover,
}

#[derive(Clone)]
pub struct Journal(Arc<Mutex<State>>);

pub enum RestoreRecord<'a> {
    Start,
    Command(&'a Sending),
    Source {
        frame: u64,
        batch: &'a Batch,
        receipt: SourceReceipt,
    },
}

#[derive(Clone, Copy)]
pub enum SourceReceipt {
    Pending,
    Acknowledged { first_seq: i64, last_seq: i64 },
    Rejected,
}

impl SourceReceipt {
    pub fn acknowledged_range(self) -> Option<(i64, i64)> {
        match self {
            Self::Acknowledged {
                first_seq,
                last_seq,
            } => Some((first_seq, last_seq)),
            Self::Pending | Self::Rejected => None,
        }
    }
}

type RestoreProof<'a> = dyn FnMut(&Binding, RestoreRecord<'_>) -> Result<Option<BatchAck>> + 'a;

struct RestoreScan<'a> {
    last_part: u64,
    validate_file: &'a dyn Fn(&Path) -> Result<()>,
    prove: &'a mut RestoreProof<'a>,
}

struct State {
    root: File,
    path: PathBuf,
    part: Option<File>,
    part_number: u64,
    binding: Binding,
    end: u64,
    seq: u64,
    rolled: bool,
    commands: HashMap<(String, String), Sending>,
    pending: BTreeMap<u64, PendingSource>,
    pending_bytes: u64,
    faulted: bool,
}

struct PendingSource {
    digest: [u8; 32],
    batch: Batch,
    bytes: u64,
    producer_owned: bool,
}

impl Journal {
    /// Verify the whole chain without truncation before repairing lost ACKs.
    /// The base lock excludes writers from the same chain throughout recovery.
    /// For a pending source, the verifier may return no ACK only when it has
    /// independently proved the publisher is closed. That frame stays intact.
    /// ACKs and rejections both visit the verifier before settling their frame.
    pub fn reconcile_restore(
        path: &Path,
        last_part: u64,
        validate_file: impl Fn(&Path) -> Result<()>,
        prove: impl FnMut(&Binding, RestoreRecord<'_>) -> Result<Option<BatchAck>>,
    ) -> Result<()> {
        Self::reconcile_restore_guarded(path, last_part, validate_file, prove, || Ok(()))
    }

    /// Online retirement must yield to an updater between durable ACKs. A
    /// refused guard leaves the remaining frames pending for the next scan.
    pub fn reconcile_restore_guarded<G>(
        path: &Path,
        last_part: u64,
        validate_file: impl Fn(&Path) -> Result<()>,
        mut prove: impl FnMut(&Binding, RestoreRecord<'_>) -> Result<Option<BatchAck>>,
        mut before_append: impl FnMut() -> Result<G>,
    ) -> Result<()> {
        validate_file(path)?;
        let mut root = private_file().open(path).map_err(|_| journal_io())?;
        root.try_lock().map_err(|_| journal_io())?;
        let binding = Binding::read(&mut root)?;
        let mut state = State::new(root, path, binding);
        prove(&state.binding, RestoreRecord::Start)?;
        state.refresh(Some(&mut RestoreScan {
            last_part,
            validate_file: &validate_file,
            prove: &mut prove,
        }))?;
        for command in state.commands.values() {
            prove(&state.binding, RestoreRecord::Command(command))?;
        }
        let mut acknowledgements = Vec::new();
        for (&seq, pending) in &state.pending {
            if let Some(ack) = prove(
                &state.binding,
                RestoreRecord::Source {
                    frame: seq,
                    batch: &pending.batch,
                    receipt: SourceReceipt::Pending,
                },
            )? {
                acknowledgements.push((seq, pending.digest, ack));
            }
        }
        for (seq, digest, ack) in acknowledgements {
            let _guard = before_append()?;
            state.append(ack_record(seq, digest, &ack))?;
        }
        Ok(())
    }

    pub async fn open(path: PathBuf, binding: Binding, create: bool) -> Result<Option<Self>> {
        blocking(move || {
            State::open(&path, binding, create)
                .map(|state| state.map(|state| Self(Arc::new(Mutex::new(state)))))
        })
        .await
    }

    /// Run before submitting native input. An exact repeated command needs
    /// authoritative readback. The sending record cannot prove its outcome.
    pub async fn begin(
        &self,
        op_id: String,
        rev: Option<i64>,
        method: &str,
        params: &serde_json::Value,
    ) -> Result<()> {
        let command = Sending {
            op_id,
            rev,
            method: method.to_owned(),
            digest: digest(params)?,
        };
        self.access(move |state| {
            match state
                .commands
                .get(&(command.op_id.clone(), command.method.clone()))
            {
                Some(existing) if *existing == command => Err(Error::new(
                    ErrorCode::Unknown,
                    "Native operation is already journaled. Read back the original operation ID.",
                )),
                Some(_) => Err(Error::new(
                    ErrorCode::IdConflict,
                    "Runtime operation ID was reused with different input or scope",
                )),
                None => state.append(Record::Sending { command }).map(|_| ()),
            }
        })
        .await
    }

    /// Reserve the native interrupt for one exact thread and turn. Every Task
    /// interrupt caller uses this boundary, including a racing shutdown.
    pub async fn begin_task_interrupt(
        &self,
        op_id: String,
        rev: i64,
        params: &serde_json::Value,
    ) -> Result<bool> {
        let command = Sending {
            op_id,
            rev: Some(rev),
            method: "turn/interrupt".to_owned(),
            digest: digest(params)?,
        };
        self.access(move |state| {
            if !matches!(state.binding.scope, ExecutionScope::TaskAttempt { .. }) {
                return Err(integrity("Task interrupt requires a Task Runtime journal"));
            }
            if let Some(existing) = state
                .commands
                .get(&(command.op_id.clone(), command.method.clone()))
                && *existing != command
            {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Task interrupt operation ID was reused with different input or scope",
                ));
            }
            if state.commands.values().any(|existing| {
                existing.method == command.method && existing.digest == command.digest
            }) {
                return Ok(false);
            }
            state.append(Record::Sending { command }).map(|_| true)
        })
        .await
    }

    /// Retain batch bytes before crossing the Store commit boundary. The
    /// digest binds the exact transport request even when Store redacts data.
    pub async fn source(&self, batch: Batch, digest: [u8; 32]) -> Result<u64> {
        self.access(move |state| {
            state.append(Record::Source {
                batch,
                digest,
                producer_owned: false,
            })
        })
        .await
    }

    pub async fn retain_agent_source(&self, batch: SourceBatch, digest: [u8; 32]) -> Result<u64> {
        self.access(move |state| {
            let batch = if identifies_agent(&state.binding.scope, &batch) {
                Batch::Agent {
                    batch,
                    refused: Vec::new(),
                }
            } else {
                Batch::Child {
                    producer: state.binding.scope.clone(),
                    batch,
                }
            };
            state.append(Record::Source {
                batch,
                digest,
                producer_owned: true,
            })
        })
        .await
    }

    pub async fn proves_agent_source(
        &self,
        frame: u64,
        digest: [u8; 32],
        producer: ExecutionScope,
        subject: ExecutionScope,
    ) -> Result<bool> {
        self.access(move |state| {
            Ok(state.pending.get(&frame).is_some_and(|pending| {
                pending.producer_owned
                    && pending.digest == digest
                    && state.binding.scope == producer
                    && match &pending.batch {
                        Batch::Agent { batch, .. } => {
                            producer == subject && identifies_agent(&subject, batch)
                        }
                        Batch::Child {
                            producer: owner,
                            batch,
                        } => owner == &producer && identifies_agent(&subject, batch),
                        Batch::Task(_) => false,
                    }
            }))
        })
        .await
    }

    pub async fn task_source_frame(
        &self,
        binding: Binding,
        digest: [u8; 32],
    ) -> Result<Option<u64>> {
        self.access(move |state| {
            Ok(state.pending.iter().find_map(|(&frame, pending)| {
                (state.binding == binding
                    && pending.digest == digest
                    && matches!(&pending.batch, Batch::Task(_)))
                .then_some(frame)
            }))
        })
        .await
    }

    /// Check ownership of a frame from an earlier pending snapshot. A frame
    /// settled since that snapshot is not a host-owned pending frame.
    pub async fn pending_source_owner(&self, frame: u64, digest: [u8; 32]) -> Result<Option<bool>> {
        self.access(move |state| {
            let Some(pending) = state.pending.get(&frame) else {
                return Ok(None);
            };
            if pending.digest != digest {
                return Err(integrity("Runtime journal pending frame digest changed"));
            }
            Ok(Some(pending.producer_owned))
        })
        .await
    }

    /// Record which batch the Store committed before advancing local progress.
    pub async fn ack(&self, source_frame: u64, digest: [u8; 32], ack: &BatchAck) -> Result<()> {
        let record = ack_record(source_frame, digest, ack);
        self.access(move |state| state.append(record).map(|_| ()))
            .await
    }

    pub async fn reject(&self, source_frame: u64, digest: [u8; 32]) -> Result<()> {
        self.access(move |state| {
            state
                .append(Record::Rejected {
                    source_frame,
                    digest,
                })
                .map(|_| ())
        })
        .await
    }

    pub(super) async fn is_settled(&self) -> Result<bool> {
        self.access(|state| Ok(state.pending.is_empty())).await
    }

    pub async fn pending(&self) -> Result<Vec<(u64, [u8; 32], Batch)>> {
        self.access(|state| {
            Ok(state
                .pending
                .iter()
                .map(|(seq, pending)| (*seq, pending.digest, pending.batch.clone()))
                .collect())
        })
        .await
    }

    pub(super) async fn pending_agent_prefix(
        &self,
        through: u64,
    ) -> Result<Vec<(u64, [u8; 32], Batch)>> {
        self.access(move |state| {
            Ok(state
                .pending
                .range(..=through)
                .filter(|(_, pending)| pending.producer_owned)
                .map(|(seq, pending)| (*seq, pending.digest, pending.batch.clone()))
                .collect())
        })
        .await
    }

    /// The Task input RPC carries the start scope. Its separate dispatch ID
    /// lives on the synced Sending frame, even for an input without corrections.
    pub async fn task_input_operation(
        &self,
        scope: &CommandScope,
        params: &serde_json::Value,
    ) -> Result<String> {
        let owner = scope.execution_scope();
        let rev = scope.rev;
        let digest = digest(params)?;
        self.access(move |state| {
            let mut matches = state.commands.values().filter(|command| {
                command.method == "task.initial_send"
                    && command.rev == Some(rev)
                    && command.digest == digest
            });
            match (matches.next(), matches.next()) {
                (Some(command), None) if state.binding.scope == owner => Ok(command.op_id.clone()),
                _ => Err(integrity(
                    "Task input has no unique journaled Runtime operation",
                )),
            }
        })
        .await
    }

    /// An intact journal proves absence only for its own Runtime. The daemon
    /// commits the Sending frame before making the input call.
    pub async fn proves_unsent_task_input(&self, runtime: String, op_id: String) -> Result<bool> {
        self.access(move |state| {
            Ok(state.binding.start_rev.is_some()
                && state.binding.start_op_id == runtime
                && !state
                    .commands
                    .contains_key(&(op_id, "task.initial_send".to_owned())))
        })
        .await
    }

    /// Whether the journal holds nothing but its scope binding. The daemon
    /// creates that binding before it spawns the Runtime, and journals every
    /// native input and source batch before it happens, so a binding-only
    /// journal proves that this Runtime did no native work.
    pub async fn holds_only_binding(&self) -> Result<bool> {
        self.access(|state| Ok(state.seq == 1)).await
    }

    /// Only used to corroborate a capacity report from the authenticated producer.
    pub async fn near_capacity(&self) -> Result<bool> {
        self.access(|state| {
            Ok(state.pending_bytes + (MAX_FRAME + HEADER_BYTES) as u64 > PENDING_LIMIT)
        })
        .await
    }

    async fn access<T: Send + 'static>(
        &self,
        action: impl FnOnce(&mut State) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let inner = self.0.clone();
        blocking(move || {
            inner
                .lock()
                .map_err(|_| integrity("Runtime journal writer failed"))?
                .locked(action)
        })
        .await
    }
}

impl State {
    fn open(path: &Path, binding: Binding, create: bool) -> Result<Option<Self>> {
        binding.scope.validate()?;
        eliot_core::validate_command_id(&binding.start_op_id)?;
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.file_type().is_file() => {}
            Ok(_) => return Err(integrity("Runtime journal is not a regular file")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && !create => {
                return Ok(None);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(journal_io()),
        }
        let root = private_file()
            .create(create)
            .open(path)
            .map_err(|_| journal_io())?;
        let mut state = Self::new(root, path, binding);
        state.locked(|state| {
            if state.seq == 0 {
                if !create {
                    return Err(integrity("Runtime journal is missing its scope binding"));
                }
                state.append(Record::Binding {
                    binding: state.binding.clone(),
                })?;
                sync_parent(path)?;
            }
            Ok(())
        })?;
        Ok(Some(state))
    }

    fn new(root: File, path: &Path, binding: Binding) -> Self {
        Self {
            root,
            path: path.to_path_buf(),
            part: None,
            part_number: 0,
            binding,
            end: 0,
            seq: 0,
            rolled: false,
            commands: HashMap::new(),
            pending: BTreeMap::new(),
            pending_bytes: 0,
            faulted: false,
        }
    }

    fn locked<T>(&mut self, action: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.faulted {
            return Err(integrity("Runtime journal needs recovery before dispatch"));
        }
        // Keep the original lock carrier even when the writer changes parts.
        self.root.lock().map_err(|_| journal_io())?;
        let result = self.refresh(None).and_then(|()| action(self));
        if self.root.unlock().is_err() {
            self.faulted = true;
            return Err(journal_io());
        }
        result
    }

    fn refresh(&mut self, mut restore: Option<&mut RestoreScan<'_>>) -> Result<()> {
        loop {
            self.read_part(restore.as_deref_mut())?;
            if !self.rolled {
                if let Some(scan) = restore
                    && self.part_number < scan.last_part
                {
                    // Rollover durably creates an empty next file before linking it.
                    let path = self.next_part_path();
                    if scan.last_part != self.part_number + 1 || part_length(&path)? != Some(0) {
                        return Err(integrity("Runtime journal has an unlinked segment"));
                    }
                    (scan.validate_file)(&path)?;
                }
                return Ok(());
            }
            let path = self.next_part_path();
            let length = part_length(&path)?
                .ok_or_else(|| integrity("Runtime journal is missing a linked segment"))?;
            if let Some(scan) = restore.as_deref() {
                if self.part_number >= scan.last_part {
                    return Err(integrity("Runtime journal segment appeared during restore"));
                }
                (scan.validate_file)(&path)?;
            }
            self.attach_part(&path, length)?;
        }
    }

    fn active(&mut self) -> &mut File {
        self.part.as_mut().unwrap_or(&mut self.root)
    }

    fn next_part_path(&self) -> PathBuf {
        let mut name = self.path.as_os_str().to_owned();
        name.push(format!(".{}", self.part_number + 1));
        name.into()
    }

    fn attach_part(&mut self, path: &Path, length: u64) -> Result<()> {
        let part = private_file().open(path).map_err(|_| journal_io())?;
        if part.metadata().map_err(|_| journal_io())?.len() != length {
            return Err(integrity("Runtime journal segment changed while opening"));
        }
        self.part = Some(part);
        self.part_number += 1;
        self.end = 0;
        self.rolled = false;
        Ok(())
    }

    fn rollover(&mut self) -> Result<()> {
        let path = self.next_part_path();
        match part_length(&path)? {
            Some(0) => {} // Interrupted before linking the empty segment.
            None => {
                private_file()
                    .create_new(true)
                    .open(&path)
                    .and_then(|part| part.sync_all())
                    .map_err(|_| journal_io())?;
            }
            Some(_) => return Err(integrity("Runtime journal has an unlinked segment")),
        }
        sync_parent(&path)?;
        // No new records can enter the segment until the link is durable.
        self.write_record(Record::Rollover, ROLLOVER)?;
        self.attach_part(&path, 0)?;
        self.write_binding()
    }

    fn read_part(&mut self, mut restore: Option<&mut RestoreScan<'_>>) -> Result<()> {
        let length = self.active().metadata().map_err(|_| journal_io())?.len();
        // A legacy segment can already occupy MAX_BYTES when linked.
        let physical_limit = MAX_BYTES + (HEADER_BYTES + ROLLOVER.len()) as u64;
        if !(self.end..=physical_limit).contains(&length) {
            return Err(integrity(
                "Runtime journal length is outside its witnessed bounds",
            ));
        }
        let offset = self.end;
        self.active()
            .seek(SeekFrom::Start(offset))
            .map_err(|_| journal_io())?;
        while self.end < length {
            let seq = self.seq + 1;
            let start = self.end;
            let frame = read_frame(self.active(), length, start, seq).map_err(|error| {
                if restore.is_none() && error.code == ErrorCode::SourceIntegrity {
                    error.with_where(DAMAGED_FRAME)
                } else {
                    error
                }
            })?;
            let Some((record, frame_end)) = frame else {
                if restore.is_some() {
                    return Err(integrity("Runtime restore journal has an incomplete frame"));
                }
                return self.cut_incomplete_tail(length);
            };
            let rollover = matches!(record, Record::Rollover);
            if (rollover && frame_end != length) || (!rollover && frame_end > MAX_BYTES) {
                return Err(integrity("Runtime journal segment boundary is invalid"));
            }
            self.observe(seq, record, frame_end - start, restore.as_deref_mut())?;
            self.seq = seq;
            self.end = frame_end;
        }
        Ok(())
    }

    fn cut_incomplete_tail(&mut self, length: u64) -> Result<()> {
        let offset = self.end;
        let file = self.active();
        file.set_len(offset)
            .and_then(|()| file.sync_all())
            .map_err(|_| journal_io())?;
        // Still under the chain lock: later readers see the shorter file.
        let frame = self.seq + 1;
        let bytes = length - offset;
        if let Some(report) = TAIL_DIAGNOSTIC.get() {
            report(&self.binding.start_op_id, frame, bytes);
        } else {
            let _ = writeln!(
                std::io::stderr(),
                "runtime.journal_tail_cut frame={frame} bytes={bytes}"
            );
        }
        Ok(())
    }

    fn append(&mut self, record: Record) -> Result<u64> {
        let payload = encode_record(&record)?;
        let bytes = (HEADER_BYTES + payload.len()) as u64;
        if payload.len() > MAX_FRAME {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Runtime journal frame exceeds the frame limit",
            ));
        }
        if matches!(record, Record::Source { .. }) && self.pending_bytes + bytes > PENDING_LIMIT {
            return Err(Error::new(
                ErrorCode::Busy,
                "Runtime journal is full of unacknowledged source batches",
            )
            .with_where(CAPACITY_LOCATION));
        }
        if self.end + bytes > MAX_BYTES {
            self.rollover()?;
        } else if self.end == 0 && self.part_number != 0 {
            // A crash may leave the linked segment empty before its binding.
            self.write_binding()?;
        }
        self.write_record(record, &payload)
    }

    fn write_binding(&mut self) -> Result<()> {
        let record = Record::Binding {
            binding: self.binding.clone(),
        };
        let payload = encode_record(&record)?;
        self.write_record(record, &payload).map(|_| ())
    }

    fn write_record(&mut self, record: Record, payload: &[u8]) -> Result<u64> {
        let size = payload.len();
        let bytes = (HEADER_BYTES + size) as u64;
        let seq = self.seq + 1;
        self.observe(seq, record, bytes, None)?;
        let mut header = [0; HEADER_BYTES];
        header[..8].copy_from_slice(MAGIC);
        header[8..16].copy_from_slice(&seq.to_le_bytes());
        header[16..20].copy_from_slice(&(size as u32).to_le_bytes());
        let crc = checksum(&header[..20], payload);
        header[20..].copy_from_slice(&crc.to_le_bytes());
        let offset = self.end;
        let file = self.active();
        if file
            .seek(SeekFrom::Start(offset))
            .and_then(|_| file.write_all(&header))
            .and_then(|()| file.write_all(payload))
            .and_then(|()| file.sync_all())
            .is_err()
        {
            self.faulted = true;
            return Err(journal_io());
        }
        self.seq = seq;
        self.end += bytes;
        Ok(seq)
    }

    fn observe(
        &mut self,
        seq: u64,
        record: Record,
        bytes: u64,
        restore: Option<&mut RestoreScan<'_>>,
    ) -> Result<()> {
        match record {
            Record::Binding { binding } if self.end == 0 && binding == self.binding => Ok(()),
            Record::Binding { .. } => Err(integrity(
                "Runtime journal scope does not match start custody",
            )),
            _ if self.end == 0 => Err(integrity("Runtime journal starts without a scope binding")),
            Record::Rollover => {
                self.rolled = true;
                Ok(())
            }
            Record::Sending { command } => {
                let key = (command.op_id.clone(), command.method.clone());
                if command.rev.is_some() != self.binding.start_rev.is_some()
                    || self.commands.contains_key(&key)
                {
                    return Err(integrity("Runtime journal command scope or ID is invalid"));
                }
                eliot_core::validate_command_id(&command.op_id)?;
                self.commands.insert(key, command);
                Ok(())
            }
            Record::Source {
                batch,
                digest,
                producer_owned,
            } if batch.belongs_to(&self.binding, producer_owned) => {
                if let Batch::Child { batch, .. } = &batch {
                    let params = serde_json::to_value(batch).map_err(|_| {
                        integrity("Runtime child source batch could not be encoded")
                    })?;
                    if self::digest(&params)? != digest {
                        return Err(integrity(
                            "Runtime child source digest differs from its batch",
                        ));
                    }
                }
                if self.pending_bytes + bytes > PENDING_LIMIT {
                    return Err(integrity(
                        "Runtime journal has more unsettled source data than its budget",
                    ));
                }
                self.pending.insert(
                    seq,
                    PendingSource {
                        digest,
                        batch,
                        bytes,
                        producer_owned,
                    },
                );
                self.pending_bytes += bytes;
                Ok(())
            }
            Record::Source { .. } => Err(integrity("Runtime journal source has a different scope")),
            Record::Ack {
                source_frame,
                digest,
                cursor,
                first_seq,
                last_seq,
            } => {
                if !self.pending.get(&source_frame).is_some_and(|pending| {
                    pending.digest == digest && pending.batch.cursor() == cursor.as_deref()
                }) || first_seq < 0
                    || last_seq < first_seq
                    || (first_seq == 0 && last_seq != 0)
                {
                    return Err(integrity(
                        "Runtime journal ACK does not identify its exact batch",
                    ));
                }
                // A settled counter increment has no Event range to prove.
                // Pending frames and legacy positive ranges still require Store proof.
                if let Some(scan) = restore
                    && !(first_seq == 0 && self.pending[&source_frame].batch.diagnostics_only())
                {
                    (scan.prove)(
                        &self.binding,
                        RestoreRecord::Source {
                            frame: source_frame,
                            batch: &self.pending[&source_frame].batch,
                            receipt: SourceReceipt::Acknowledged {
                                first_seq,
                                last_seq,
                            },
                        },
                    )?;
                }
                self.settle_source(source_frame);
                Ok(())
            }
            Record::Rejected {
                source_frame,
                digest,
            } => {
                if !self
                    .pending
                    .get(&source_frame)
                    .is_some_and(|pending| pending.digest == digest)
                {
                    return Err(integrity(
                        "Runtime journal rejection does not identify its exact batch",
                    ));
                }
                if let Some(scan) = restore {
                    (scan.prove)(
                        &self.binding,
                        RestoreRecord::Source {
                            frame: source_frame,
                            batch: &self.pending[&source_frame].batch,
                            receipt: SourceReceipt::Rejected,
                        },
                    )?;
                }
                self.settle_source(source_frame);
                Ok(())
            }
        }
    }

    fn settle_source(&mut self, frame: u64) {
        let pending = self.pending.remove(&frame).expect("matched source frame");
        self.pending_bytes -= pending.bytes;
    }
}

fn ack_record(source_frame: u64, digest: [u8; 32], ack: &BatchAck) -> Record {
    Record::Ack {
        source_frame,
        digest,
        cursor: ack.cursor.clone(),
        first_seq: ack.first_seq,
        last_seq: ack.last_seq,
    }
}

fn read_frame(
    file: &mut File,
    length: u64,
    start: u64,
    expected_seq: u64,
) -> Result<Option<(Record, u64)>> {
    if length - start < HEADER_BYTES as u64 {
        return Ok(None);
    }
    let mut header = [0; HEADER_BYTES];
    file.read_exact(&mut header).map_err(|_| journal_io())?;
    let seq = u64::from_le_bytes(header[8..16].try_into().expect("fixed frame sequence"));
    let size = u32::from_le_bytes(header[16..20].try_into().expect("fixed frame length")) as usize;
    if &header[..8] != MAGIC || seq != expected_seq || !(1..=MAX_FRAME).contains(&size) {
        return Err(integrity(
            "Runtime journal frame format or sequence is invalid",
        ));
    }
    let end = start + (HEADER_BYTES + size) as u64;
    if end > length {
        return Ok(None);
    }
    let mut payload = vec![0; size];
    file.read_exact(&mut payload).map_err(|_| journal_io())?;
    if header[20..] != checksum(&header[..20], &payload).to_le_bytes() {
        return Err(integrity("Runtime journal frame checksum does not match"));
    }
    let record = serde_json::from_slice(&payload)
        .map_err(|_| integrity("Runtime journal frame could not be decoded"))?;
    Ok(Some((record, end)))
}

fn encode_record(record: &Record) -> Result<Vec<u8>> {
    serde_json::to_vec(record).map_err(|_| integrity("Runtime journal frame could not be encoded"))
}

fn private_file() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
}

fn part_length(path: &Path) -> Result<Option<u64>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_file() => Ok(Some(metadata.len())),
        Ok(_) => Err(integrity("Runtime journal segment is not a regular file")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(journal_io()),
    }
}

fn sync_parent(_path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(_path.parent().expect("journal path has a parent"))
        .and_then(|dir| dir.sync_all())
        .map_err(|_| journal_io())?;
    Ok(())
}

/// Compare the original wire input before consulting any retained start receipt.
/// Each host records the first digest only at its native admission boundary.
pub fn start_digest(
    raw: &serde_json::Value,
    original: Option<[u8; 32]>,
    operation: &str,
) -> Result<[u8; 32]> {
    let supplied = digest(raw)?;
    if original.is_some_and(|prior| prior != supplied) {
        return Err(Error::new(
            ErrorCode::IdConflict,
            format!("{operation} ID was reused with different input"),
        ));
    }
    Ok(supplied)
}

pub fn digest(value: &serde_json::Value) -> Result<[u8; 32]> {
    canonical_json_sha256(value)
        .map_err(|_| integrity("Runtime payload digest could not be computed"))
}

async fn blocking<T: Send + 'static>(
    action: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(action)
        .await
        .map_err(|_| journal_io())?
}

fn journal_io() -> Error {
    Error::new(
        ErrorCode::PlatformIo,
        "Runtime journal storage is unavailable. Check the private data directory and free space before retrying.",
    )
}

fn integrity(message: &'static str) -> Error {
    Error::new(ErrorCode::SourceIntegrity, message)
}

fn checksum(header: &[u8], payload: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < 256 {
            let mut value = i as u32;
            let mut bit = 0;
            while bit < 8 {
                value = (value >> 1) ^ (0x82f63b78 & 0u32.wrapping_sub(value & 1));
                bit += 1;
            }
            table[i] = value;
            i += 1;
        }
        table
    };
    !header.iter().chain(payload).fold(!0u32, |crc, byte| {
        (crc >> 8) ^ TABLE[usize::from(crc as u8 ^ byte)]
    })
}

#[cfg(test)]
mod source_qualification_tests {
    use super::*;
    use crate::peer::task_source::require_settled;
    use std::time::Duration;
    use tokio::sync::watch;

    struct ScratchJournal(PathBuf);

    impl ScratchJournal {
        fn new() -> Self {
            Self(
                std::env::temp_dir()
                    .join(format!("swarm-source-{}.journal", ulid::Ulid::generate())),
            )
        }
    }

    impl Drop for ScratchJournal {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }

    fn exact_ack() -> BatchAck {
        BatchAck {
            first_seq: 1,
            last_seq: 1,
            cursor: Some("cursor-1".to_owned()),
            dropped_unclassified: 0,
            refused_native_fields: Vec::new(),
            permission_refusal: None,
            native_wake_cancel: None,
        }
    }

    fn event() -> eliot_core::NativeEvent {
        eliot_core::NativeEvent {
            native_id: "test-turn".to_owned(),
            kind: "turn.completed".to_owned(),
            data: serde_json::json!({"turn_id":"test-turn"}),
            ts: None,
        }
    }

    #[tokio::test]
    async fn pending_source_owner_distinguishes_ownership_and_settlement() {
        let file = ScratchJournal::new();
        let binding = Binding {
            scope: ExecutionScope::AgentGeneration {
                agent_id: "a1".to_owned(),
                generation: 1,
            },
            start_op_id: "test-agent-start".to_owned(),
            start_rev: None,
        };
        let producer = Journal::open(file.0.clone(), binding.clone(), true)
            .await
            .unwrap()
            .unwrap();
        let reader = Journal::open(file.0.clone(), binding, false)
            .await
            .unwrap()
            .unwrap();
        let batch = SourceBatch {
            batch_id: "producer-batch".to_owned(),
            agent_id: "a1".to_owned(),
            generation: 1,
            source: "stream".to_owned(),
            events: vec![event()],
            cursor: exact_ack().cursor,
        };
        let producer_digest = digest(&serde_json::to_value(&batch).unwrap()).unwrap();
        let frame = producer
            .retain_agent_source(batch.clone(), producer_digest)
            .await
            .unwrap();
        let fallback = SourceBatch {
            batch_id: "legacy-batch".to_owned(),
            ..batch
        };
        let fallback_digest = digest(&serde_json::to_value(&fallback).unwrap()).unwrap();
        let fallback_frame = producer
            .source(
                Batch::Agent {
                    batch: fallback,
                    refused: Vec::new(),
                },
                fallback_digest,
            )
            .await
            .unwrap();
        assert_eq!(reader.pending().await.unwrap().len(), 2);
        assert_eq!(
            reader
                .pending_source_owner(frame, producer_digest)
                .await
                .unwrap(),
            Some(true)
        );
        assert_eq!(
            reader
                .pending_source_owner(fallback_frame, fallback_digest)
                .await
                .unwrap(),
            Some(false)
        );
        assert_eq!(
            reader
                .pending_source_owner(frame, fallback_digest)
                .await
                .unwrap_err()
                .code,
            ErrorCode::SourceIntegrity
        );
        assert!(
            producer
                .ack(frame, fallback_digest, &exact_ack())
                .await
                .is_err()
        );
        assert_eq!(
            reader
                .pending_source_owner(frame, producer_digest)
                .await
                .unwrap(),
            Some(true)
        );
        producer
            .ack(frame, producer_digest, &exact_ack())
            .await
            .unwrap();
        producer
            .reject(fallback_frame, fallback_digest)
            .await
            .unwrap();
        assert_eq!(
            reader
                .pending_source_owner(frame, producer_digest)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            reader
                .pending_source_owner(fallback_frame, fallback_digest)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn require_settled_needs_the_durable_task_receipt_not_signal_closure() {
        let file = ScratchJournal::new();
        let scope = CommandScope {
            op_id: "test-task-start".to_owned(),
            task: "test-task".to_owned(),
            rev: 1,
            r#gen: 1,
            attempt_id: "test-attempt".to_owned(),
        };
        let binding = Binding::from(&scope);
        let writer = Journal::open(file.0.clone(), binding.clone(), true)
            .await
            .unwrap()
            .unwrap();
        let reader = Journal::open(file.0.clone(), binding, false)
            .await
            .unwrap()
            .unwrap();
        let batch = TaskSourceBatch {
            scope,
            batch_id: "test-task-batch".to_owned(),
            events: vec![event()],
            cursor: exact_ack().cursor,
        };
        let digest = digest(&serde_json::to_value(&batch).unwrap()).unwrap();
        let frame = writer.source(Batch::Task(batch), digest).await.unwrap();
        let (published, signal) = watch::channel(());
        drop(published);
        let budget = Duration::from_secs(5);
        let reason = "test source settlement still pending";
        let error = require_settled(&reader, signal.clone(), budget, reason)
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Unknown);
        assert_eq!(reader.pending().await.unwrap().len(), 1);
        writer.ack(frame, digest, &exact_ack()).await.unwrap();
        require_settled(&reader, signal, budget, reason)
            .await
            .unwrap();
    }
}
