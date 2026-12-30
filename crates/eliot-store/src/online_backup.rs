//! A consistent SQLite snapshot while the daemon still owns the Store.
use super::{Store, schema};
use eliot_core::{Error, Result};
use eliot_core::{ErrorCode, ExecutionScope};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension,
    backup::{Backup, StepResult},
    params,
};
use std::collections::{BTreeMap, BTreeSet};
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
    pub runtime_sources: Vec<RuntimeSourceWatermark>,
}

impl Store {
    /// Compare the live receipts used by one journal against its pinned proof
    /// snapshot. Event metadata covers batches older than the last source ACK.
    /// Never read event bodies or rehash journal payloads under the writer.
    pub fn runtime_retirement_revision(
        &self,
        scope: &ExecutionScope,
        _start: &str,
        commands: &BTreeSet<String>,
        sources: &BTreeMap<(String, i64, String), BTreeSet<String>>,
    ) -> Result<[u8; 32]> {
        use sha2::{Digest, Sha256};
        let _snapshot = self.begin_projection()?;
        let mut hash = Sha256::new();
        let mut include = |sql: &str, keys: &[&dyn rusqlite::ToSql]| -> Result<()> {
            let mut query = self.connection.prepare_cached(sql).map_err(sql_error!())?;
            let mut rows = query.query(keys).map_err(sql_error!())?;
            while let Some(row) = rows.next().map_err(sql_error!())? {
                let receipt: String = row.get(0).map_err(sql_error!())?;
                hash.update(receipt.as_bytes());
                hash.update(b"\n");
            }
            Ok(())
        };
        match scope {
            ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            } => {
                let agent = super::parse_agent_id(agent_id)?;
                for id in commands {
                    if let Some(row) = super::load_command_row(&self.connection, id)?
                        && row.target == Some(agent)
                        && row.generation == Some(*generation)
                    {
                        include(
                            "SELECT json_array(?1,?2,?3,?4,hex(?5),?6)",
                            params![
                                id,
                                row.verb,
                                row.state,
                                row.outcome,
                                row.payload_digest,
                                row.turn_id
                            ],
                        )?;
                    }
                }
                for ((owner, gen_id, source), native_ids) in sources {
                    let child = super::parse_agent_id(owner)?;
                    if child != agent {
                        super::native_children::require_retained_grant(
                            &self.connection,
                            (agent_id, *generation),
                            (owner, *gen_id),
                            source,
                        )?;
                    }
                    include(
                        "SELECT json_array(agent,generation,source,state,cursor,last_batch_id,
                                hex(last_batch_digest),last_batch_first_seq,last_batch_last_seq)
                         FROM source_state WHERE agent=?1 AND generation=?2 AND source=?3",
                        params![child, gen_id, source],
                    )?;
                    for native_id in native_ids {
                        include(
                            "SELECT json_array(agent,generation,source,seq,native_id,cursor,hex(payload_digest))
                             FROM events WHERE agent=?1 AND generation=?2 AND source=?3 AND native_id=?4",
                            params![child, gen_id, source, native_id],
                        )?;
                    }
                }
            }
            ExecutionScope::TaskAttempt {
                task_id,
                r#gen,
                attempt_id,
            } => {
                include(
                    "SELECT json_array(task_id,gen,attempt_id,status,start_op_id,stop_op_id,
                            stop_reason,wip_json,workspace_id,stop_proof_json)
                     FROM task_attempts WHERE task_id=?1 AND gen=?2 AND attempt_id=?3",
                    params![task_id, r#gen, attempt_id],
                )?;
                let agent: Option<(i64, i64)> = self
                    .connection
                    .query_row(
                        "SELECT id,generation FROM agents WHERE attempt_id=?1 AND task_id=?2",
                        params![attempt_id, task_id],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()
                    .map_err(sql_error!())?;
                if let Some((agent_id, generation)) = agent {
                    for id in commands {
                        if let Some(row) = super::load_command_row(&self.connection, id)?
                            && row.target == Some(agent_id)
                            && row.generation == Some(generation)
                        {
                            include(
                                "SELECT json_array(?1,?2,?3,?4,hex(?5),?6)",
                                params![
                                    id,
                                    row.verb,
                                    row.state,
                                    row.outcome,
                                    row.payload_digest,
                                    row.turn_id
                                ],
                            )?;
                        }
                        include(
                            "SELECT json_array(id,principal,method,receipt) FROM task_admissions
                         WHERE id=?1 AND task_id=?2",
                            params![id, task_id],
                        )?;
                    }
                    for ((owner, owner_generation, source), native_ids) in sources {
                        let child = super::parse_agent_id(owner)?;
                        if child != agent_id {
                            super::native_children::require_retained_grant(
                                &self.connection,
                                (&format!("a{agent_id}"), generation),
                                (owner, *owner_generation),
                                source,
                            )?;
                        }
                        include(
                            "SELECT json_array(agent,generation,source,state,cursor,last_batch_id,
                                hex(last_batch_digest),last_batch_first_seq,last_batch_last_seq)
                         FROM source_state WHERE agent=?1 AND generation=?2 AND source=?3",
                            params![child, owner_generation, source],
                        )?;
                        for native_id in native_ids {
                            include(
                            "SELECT json_array(agent,generation,source,seq,native_id,cursor,hex(payload_digest))
                             FROM events WHERE agent=?1 AND generation=?2 AND source=?3 AND native_id=?4",
                            params![child,owner_generation,source,native_id],
                        )?;
                        }
                    }
                }
            }
        }
        Ok(hash.finalize().into())
    }

    pub fn runtime_source_watermarks(&self) -> Result<Vec<RuntimeSourceWatermark>> {
        self.recorded_schema_version()?;
        runtime_source_watermarks(&self.connection)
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
    pub fn backup_boundary(destination: &Path) -> Result<BackupBoundary> {
        #[cfg(windows)]
        let owned_path = eliot_core::verbatim_path(destination);
        #[cfg(windows)]
        let destination = owned_path.as_path();
        let backup = Connection::open_with_flags(destination, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(sql_error!())?;
        schema::validate_read_only_schema(&backup)?;
        Ok(BackupBoundary {
            event_high_water: super::event_high_water(&backup)?,
            runtime_sources: runtime_source_watermarks(&backup)?,
        })
    }
}

fn runtime_source_watermarks(backup: &Connection) -> Result<Vec<RuntimeSourceWatermark>> {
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
    let sources = agents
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
