//! A consistent SQLite snapshot while the daemon still owns the Store.
use super::{Store, schema};
use eliot_core::{Error, Result};
use eliot_core::{ErrorCode, ExecutionScope};
use rusqlite::{
    Connection, OpenFlags,
    backup::{Backup, StepResult},
};
use std::fs::OpenOptions;
use std::path::Path;
use std::time::{Duration, Instant};

#[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeSourceWatermark {
    pub scope: ExecutionScope,
    pub start_op_id: String,
    pub start_rev: Option<i64>,
    pub authorized_rev: Option<i64>,
    pub runtime_id: Option<String>,
    pub source: String,
    pub source_cursor: Option<String>,
    pub last_batch_id: Option<String>,
    pub last_batch_digest: Option<Vec<u8>>,
    pub last_batch_first_seq: Option<i64>,
    pub last_batch_last_seq: Option<i64>,
}

pub struct BackupBoundary {
    pub event_high_water: i64,
    pub control_seq: i64,
    pub control_hash: String,
    pub runtime_sources: Option<Vec<RuntimeSourceWatermark>>,
}

impl Store {
    pub fn runtime_source_watermarks(&self) -> Result<Vec<RuntimeSourceWatermark>> {
        runtime_source_watermarks(&self.connection, self.recorded_schema_version()?)
    }

    pub fn sync_runtime_restore_wait(
        &mut self,
        wait: Option<&eliot_core::api::OwnerWait>,
        now: i64,
    ) -> Result<()> {
        self.task_write(|tx| {
            super::coordination::sync_owner_wait_tx(tx, "runtime:restore", wait, now)
        })
    }

    pub fn online_backup_bytes(&self) -> Result<u64> {
        let page_count = page_count(&self.connection).map_err(sql_error!())?;
        let page_size: i64 = self
            .connection
            .pragma_query_value(None, "page_size", |row| row.get(0))
            .map_err(sql_error!())?;
        page_count
            .checked_mul(page_size)
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidStore,
                    "Store backup size exceeds the platform limit",
                )
            })
    }

    /// The caller owns a fresh private destination. The backup API includes
    /// committed WAL pages and writes a self-contained SQLite database.
    pub fn online_backup(&self, destination: &Path) -> Result<()> {
        self.ensure_committed_reads()?;
        #[cfg(windows)]
        let owned_path = eliot_core::verbatim_path(destination);
        #[cfg(windows)]
        let destination = owned_path.as_path();
        let mut target =
            Connection::open_with_flags(destination, OpenFlags::SQLITE_OPEN_READ_WRITE)
                .map_err(sql_error!())?;
        // This temporary file is discarded after any failure. A destination
        // journal would consume additional space and is unnecessary.
        target
            .execute_batch("PRAGMA journal_mode=OFF;")
            .map_err(sql_error!())?;
        {
            let backup = Backup::new(&self.connection, &mut target).map_err(sql_error!())?;
            let deadline = Instant::now() + Duration::from_secs(120);
            loop {
                match backup.step(256).map_err(sql_error!())? {
                    StepResult::Done => break,
                    StepResult::More => {}
                    _ => std::thread::sleep(Duration::from_millis(20)),
                }
                if Instant::now() >= deadline {
                    return Err(Error::new(
                        ErrorCode::BackupTimeout,
                        "SQLite online backup did not finish within 120 seconds",
                    ));
                }
            }
        }
        target.close().map_err(|(_, error)| sql_error!(error))?;
        // The copied database header can carry the source's WAL mode. Reset
        // it through a fresh writable connection before read-only verification,
        // so the resulting backup has no SQLite sidecars.
        let standalone =
            Connection::open_with_flags(destination, OpenFlags::SQLITE_OPEN_READ_WRITE)
                .map_err(sql_error!())?;
        let journal: String = standalone
            .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
            .map_err(sql_error!())?;
        if journal != "delete" {
            return Err(Error::new(
                ErrorCode::BackupIntegrity,
                "Store backup could not leave WAL mode",
            ));
        }
        standalone.close().map_err(|(_, error)| sql_error!(error))?;
        OpenOptions::new()
            .write(true)
            .open(destination)
            .and_then(|file| file.sync_all())
            .map_err(|error| {
                Error::new(ErrorCode::PlatformIo, format!("sync Store backup: {error}"))
            })?;
        verify_backup(
            destination,
            page_count(&self.connection).map_err(sql_error!())?,
        )
    }

    /// Read every boundary from the already verified standalone snapshot.
    /// The previous manifest format has no Runtime source section.
    pub fn backup_boundary(destination: &Path, runtime_sources: bool) -> Result<BackupBoundary> {
        #[cfg(windows)]
        let owned_path = eliot_core::verbatim_path(destination);
        #[cfg(windows)]
        let destination = owned_path.as_path();
        let backup = Connection::open_with_flags(destination, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(sql_error!())?;
        // A direct conversion snapshots the source before its migration. Only
        // a verified older prefix can predate the corresponding Task journal.
        let version = schema::validate_read_only_schema(&backup)?;
        let (control_seq, control_hash) = if version < schema::TASK_CONTROL_LOG_VERSION {
            (0, String::new())
        } else {
            super::tasks::control_position(&backup, true)?
        };
        Ok(BackupBoundary {
            event_high_water: super::event_high_water(&backup)?,
            control_seq,
            control_hash,
            runtime_sources: runtime_sources
                .then(|| runtime_source_watermarks(&backup, version))
                .transpose()?,
        })
    }
}

fn runtime_source_watermarks(
    backup: &Connection,
    version: i64,
) -> Result<Vec<RuntimeSourceWatermark>> {
    let mut agents = backup
        .prepare(
            "SELECT s.agent, s.generation, c.id, s.source, s.cursor,
                s.last_batch_id, s.last_batch_digest, s.last_batch_first_seq, s.last_batch_last_seq
         FROM source_state s
         JOIN commands c ON c.id = (
             SELECT start.id FROM commands start WHERE start.target=s.agent
               AND start.generation=s.generation AND start.verb IN ('launch','resume')
             ORDER BY start.created_at DESC, start.id DESC LIMIT 1)
         ORDER BY s.agent, s.generation, s.source",
        )
        .map_err(sql_error!())?;
    let mut sources = agents
        .query_map([], |row| {
            Ok(RuntimeSourceWatermark {
                scope: ExecutionScope::AgentGeneration {
                    agent_id: format!("a{}", row.get::<_, i64>(0)?),
                    generation: row.get(1)?,
                },
                start_op_id: row.get(2)?,
                start_rev: None,
                authorized_rev: None,
                runtime_id: None,
                source: row.get(3)?,
                source_cursor: row.get(4)?,
                last_batch_id: row.get(5)?,
                last_batch_digest: row.get(6)?,
                last_batch_first_seq: row.get(7)?,
                last_batch_last_seq: row.get(8)?,
            })
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    if version < schema::TASK_RUNTIME_SOURCE_FACTS_VERSION {
        return Ok(sources);
    }
    let mut tasks = backup.prepare(
        "SELECT i.task_id, i.gen, i.attempt_id, i.op_id, i.rev, a.authorized_rev,
                i.source_runtime_id, i.source_cursor, i.source_last_batch_id,
                i.source_last_batch_digest, i.source_last_batch_first_seq, i.source_last_batch_last_seq
         FROM task_runtime_intents i
         JOIN task_attempts a ON a.task_id=i.task_id AND a.gen=i.gen AND a.attempt_id=i.attempt_id
         WHERE i.kind='start' AND (i.source_state='open' OR i.source_runtime_id IS NOT NULL
                              OR i.source_last_batch_id IS NOT NULL)
         ORDER BY i.task_id, i.gen, i.attempt_id, i.op_id",
    ).map_err(sql_error!())?;
    for source in tasks
        .query_map([], |row| {
            Ok(RuntimeSourceWatermark {
                scope: ExecutionScope::TaskAttempt {
                    task_id: row.get(0)?,
                    r#gen: row.get(1)?,
                    attempt_id: row.get(2)?,
                },
                start_op_id: row.get(3)?,
                start_rev: Some(row.get(4)?),
                authorized_rev: Some(row.get(5)?),
                runtime_id: row.get(6)?,
                source: "runtime".to_owned(),
                source_cursor: row.get(7)?,
                last_batch_id: row.get(8)?,
                last_batch_digest: row.get(9)?,
                last_batch_first_seq: row.get(10)?,
                last_batch_last_seq: row.get(11)?,
            })
        })
        .map_err(sql_error!())?
    {
        sources.push(source.map_err(sql_error!())?);
    }
    Ok(sources)
}

fn page_count(connection: &Connection) -> rusqlite::Result<i64> {
    connection.pragma_query_value(None, "page_count", |row| row.get(0))
}

fn verify_backup(path: &Path, source_pages: i64) -> Result<()> {
    let failure = |error: rusqlite::Error| {
        Error::new(
            ErrorCode::BackupIntegrity,
            format!("could not verify the Store backup: {error}"),
        )
    };
    let backup =
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(failure)?;
    let check: String = backup
        .query_row("PRAGMA quick_check(1)", [], |row| row.get(0))
        .map_err(failure)?;
    if check != "ok" {
        return Err(Error::new(
            ErrorCode::BackupIntegrity,
            "Store backup failed SQLite quick_check",
        ));
    }
    let pages = page_count(&backup).map_err(failure)?;
    if pages != source_pages {
        return Err(Error::new(
            ErrorCode::BackupIntegrity,
            format!("Store backup has {pages} pages; source has {source_pages}"),
        ));
    }
    Ok(())
}
