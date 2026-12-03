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
use std::sync::{Arc, Mutex};

const MAGIC: &[u8; 8] = b"SWARMRT\x01";
const HEADER_BYTES: usize = 24;
const MAX_BYTES: u64 = 64 * 1024 * 1024;
const MAX_FRAME: usize = eliot_core::limits::MAX_FRAME_BYTES;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Binding {
    pub scope: ExecutionScope,
    pub start_op_id: String,
    pub start_rev: Option<i64>,
}

impl Binding {
    pub fn path(&self, root: &Path) -> Result<PathBuf> {
        let key = serde_json::to_vec(&self.scope)
            .map_err(|_| integrity("Runtime journal scope could not be encoded"))?;
        let key = eliot_core::task_revision_digest(&key);
        let start = eliot_core::task_revision_digest(self.start_op_id.as_bytes());
        Ok(root.join(format!("runtime-{key}-{start}.journal")))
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Batch {
    Agent {
        batch: SourceBatch,
        refused: Vec<usize>,
    },
    Task(TaskSourceBatch),
}

impl Batch {
    fn scope(&self) -> ExecutionScope {
        match self {
            Self::Agent { batch, .. } => ExecutionScope::AgentGeneration {
                agent_id: batch.agent_id.clone(),
                generation: batch.generation,
            },
            Self::Task(batch) => batch.scope.execution_scope(),
        }
    }

    fn cursor(&self) -> Option<&str> {
        match self {
            Self::Agent { batch, .. } => batch.cursor.as_deref(),
            Self::Task(batch) => batch.cursor.as_deref(),
        }
    }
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
}

#[derive(Clone)]
pub struct Journal(Arc<Mutex<State>>);

pub struct SourceEvidence {
    pub frame: u64,
    pub digest: [u8; 32],
    pub batch: Batch,
    pub range: Option<(i64, i64)>,
}

pub struct RestoreEvidence {
    pub binding: Binding,
    pub commands: Vec<Sending>,
    pub sources: Vec<SourceEvidence>,
}

struct State {
    file: File,
    binding: Binding,
    end: u64,
    seq: u64,
    commands: HashMap<(String, String), Sending>,
    pending: BTreeMap<u64, ([u8; 32], Batch)>,
    faulted: bool,
    repair_tail: bool,
}

impl Journal {
    /// Inspect the unchanged file, including ACKed batches. A torn append
    /// cannot be cut during restore because it might be the only evidence.
    pub fn inspect_restore(path: &Path) -> Result<RestoreEvidence> {
        State::inspect_restore(path)
    }

    pub async fn open(path: PathBuf, binding: Binding, create: bool) -> Result<Option<Self>> {
        blocking(move || {
            State::open(&path, binding, create, true)
                .map(|state| state.map(|state| Self(Arc::new(Mutex::new(state)))))
        })
        .await
    }

    pub fn restore_acks(
        path: &Path,
        binding: Binding,
        acknowledgements: Vec<(u64, [u8; 32], BatchAck)>,
    ) -> Result<()> {
        let mut state = State::open(path, binding, false, false)?
            .ok_or_else(|| integrity("Runtime restore journal disappeared"))?;
        state.locked(move |state| {
            for (frame, digest, ack) in acknowledgements {
                state.append(ack_record(frame, digest, &ack))?;
            }
            Ok(())
        })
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

    /// Retain batch bytes before crossing the Store commit boundary. The
    /// digest binds the exact transport request even when Store redacts data.
    pub async fn source(&self, batch: Batch, digest: [u8; 32]) -> Result<u64> {
        self.access(move |state| state.append(Record::Source { batch, digest }))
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

    pub async fn pending(&self) -> Result<Vec<(u64, [u8; 32], Batch)>> {
        self.access(|state| {
            Ok(state
                .pending
                .iter()
                .map(|(seq, (digest, batch))| (*seq, *digest, batch.clone()))
                .collect())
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
    fn inspect_restore(path: &Path) -> Result<RestoreEvidence> {
        let path = fs::symlink_metadata(path)
            .map_err(|_| journal_io())?
            .file_type()
            .is_file()
            .then_some(path)
            .ok_or_else(|| integrity("Runtime journal is not a regular file"))?;
        let mut file = File::open(path).map_err(|_| journal_io())?;
        file.try_lock_shared().map_err(|_| journal_io())?;
        let length = file.metadata().map_err(|_| journal_io())?.len();
        if length > MAX_BYTES {
            return Err(integrity("Runtime journal length exceeds its bound"));
        }
        let Some((Record::Binding { binding }, end)) = read_frame(&mut file, length, 0, 1)? else {
            return Err(integrity("Runtime journal starts without a scope binding"));
        };
        binding.scope.validate()?;
        eliot_core::validate_command_id(&binding.start_op_id)?;
        let mut state = Self {
            file,
            binding,
            end,
            seq: 1,
            commands: HashMap::new(),
            pending: BTreeMap::new(),
            faulted: false,
            repair_tail: false,
        };
        let mut sources = BTreeMap::<u64, SourceEvidence>::new();
        while state.end < length {
            let seq = state.seq + 1;
            let Some((record, end)) = read_frame(&mut state.file, length, state.end, seq)? else {
                return Err(integrity("Runtime restore journal has an incomplete frame"));
            };
            match &record {
                Record::Source { batch, digest } => {
                    sources.insert(
                        seq,
                        SourceEvidence {
                            frame: seq,
                            digest: *digest,
                            batch: batch.clone(),
                            range: None,
                        },
                    );
                }
                Record::Ack {
                    source_frame,
                    first_seq,
                    last_seq,
                    ..
                } => {
                    if let Some(source) = sources.get_mut(source_frame) {
                        source.range = Some((*first_seq, *last_seq));
                    }
                }
                Record::Rejected { source_frame, .. } => {
                    sources.remove(source_frame);
                }
                _ => {}
            }
            state.observe(seq, record)?;
            state.seq = seq;
            state.end = end;
        }
        Ok(RestoreEvidence {
            binding: state.binding,
            commands: state.commands.into_values().collect(),
            sources: sources.into_values().collect(),
        })
    }

    fn open(
        path: &Path,
        binding: Binding,
        create: bool,
        repair_tail: bool,
    ) -> Result<Option<Self>> {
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
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(create);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let file = options.open(path).map_err(|_| journal_io())?;
        let mut state = Self {
            file,
            binding,
            end: 0,
            seq: 0,
            commands: HashMap::new(),
            pending: BTreeMap::new(),
            faulted: false,
            repair_tail,
        };
        state.locked(|state| {
            if state.seq == 0 {
                if !create {
                    return Err(integrity("Runtime journal is missing its scope binding"));
                }
                state.append(Record::Binding {
                    binding: state.binding.clone(),
                })?;
                #[cfg(unix)]
                File::open(path.parent().expect("journal path has a parent"))
                    .and_then(|dir| dir.sync_all())
                    .map_err(|_| journal_io())?;
            }
            Ok(())
        })?;
        Ok(Some(state))
    }

    fn locked<T>(&mut self, action: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.faulted {
            return Err(integrity("Runtime journal needs recovery before dispatch"));
        }
        self.file.lock().map_err(|_| journal_io())?;
        let result = self.refresh().and_then(|()| action(self));
        if self.file.unlock().is_err() {
            self.faulted = true;
            return Err(journal_io());
        }
        result
    }

    fn refresh(&mut self) -> Result<()> {
        let length = self.file.metadata().map_err(|_| journal_io())?.len();
        if !(self.end..=MAX_BYTES).contains(&length) {
            return Err(integrity(
                "Runtime journal length is outside its witnessed bounds",
            ));
        }
        self.file
            .seek(SeekFrom::Start(self.end))
            .map_err(|_| journal_io())?;
        while self.end < length {
            let seq = self.seq + 1;
            let Some((record, frame_end)) = read_frame(&mut self.file, length, self.end, seq)?
            else {
                return if self.repair_tail {
                    self.cut_incomplete_tail()
                } else {
                    Err(integrity("Runtime restore journal has an incomplete frame"))
                };
            };
            self.observe(seq, record)?;
            self.seq = seq;
            self.end = frame_end;
        }
        Ok(())
    }

    fn cut_incomplete_tail(&mut self) -> Result<()> {
        self.file
            .set_len(self.end)
            .and_then(|()| self.file.sync_all())
            .map_err(|_| journal_io())
    }

    fn append(&mut self, record: Record) -> Result<u64> {
        let payload = serde_json::to_vec(&record)
            .map_err(|_| integrity("Runtime journal frame could not be encoded"))?;
        let size = payload.len();
        let end = self.end + (HEADER_BYTES + size) as u64;
        let capacity = match record {
            Record::Ack { .. } | Record::Rejected { .. } => MAX_BYTES,
            _ => MAX_BYTES - 2 * MAX_FRAME as u64,
        };
        if size > MAX_FRAME || end > capacity {
            return Err(Error::new(
                ErrorCode::Busy,
                "Runtime journal is full. Preserve it and recover journal capacity before dispatch.",
            ));
        }
        let seq = self.seq + 1;
        self.observe(seq, record)?;
        let mut header = [0; HEADER_BYTES];
        header[..8].copy_from_slice(MAGIC);
        header[8..16].copy_from_slice(&seq.to_le_bytes());
        header[16..20].copy_from_slice(&(size as u32).to_le_bytes());
        let crc = checksum(&header[..20], &payload);
        header[20..].copy_from_slice(&crc.to_le_bytes());
        if self
            .file
            .seek(SeekFrom::Start(self.end))
            .and_then(|_| self.file.write_all(&header))
            .and_then(|()| self.file.write_all(&payload))
            .and_then(|()| self.file.sync_all())
            .is_err()
        {
            self.faulted = true;
            return Err(journal_io());
        }
        self.seq = seq;
        self.end = end;
        Ok(seq)
    }

    fn observe(&mut self, seq: u64, record: Record) -> Result<()> {
        match record {
            Record::Binding { binding } if seq == 1 && binding == self.binding => Ok(()),
            Record::Binding { .. } => Err(integrity(
                "Runtime journal scope does not match start custody",
            )),
            _ if seq == 1 => Err(integrity("Runtime journal starts without a scope binding")),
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
            Record::Source { batch, digest } if batch.scope() == self.binding.scope => {
                self.pending.insert(seq, (digest, batch));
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
                if !self
                    .pending
                    .get(&source_frame)
                    .is_some_and(|(expected, batch)| {
                        *expected == digest && batch.cursor() == cursor.as_deref()
                    })
                    || first_seq < 0
                    || last_seq < first_seq
                    || (first_seq == 0 && last_seq != 0)
                {
                    return Err(integrity(
                        "Runtime journal ACK does not identify its exact batch",
                    ));
                }
                self.pending.remove(&source_frame);
                Ok(())
            }
            Record::Rejected {
                source_frame,
                digest,
            } => {
                if !self
                    .pending
                    .get(&source_frame)
                    .is_some_and(|(expected, _)| *expected == digest)
                {
                    return Err(integrity(
                        "Runtime journal rejection does not identify its exact batch",
                    ));
                }
                self.pending.remove(&source_frame);
                Ok(())
            }
        }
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
