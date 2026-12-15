use super::*;
use eliot_core::ErrorCode;

pub struct IntegrationCustody {
    pub command_id: String,
    pub scratch_id: String,
    pub data_root: String,
    pub checkout: String,
    pub common_dir: String,
    pub boot_id: String,
    pub armed: bool,
    pub process: Option<core::ProcessIdentity>,
}

impl IntegrationCustody {
    pub fn path(&self) -> std::path::PathBuf {
        Path::new(&self.data_root).join(format!("git-integrate-{}", self.scratch_id))
    }

    fn owner(&self, conn: &Connection) -> Result<ScratchOwner> {
        let args: String = db!(conn.query_row(
            "SELECT c.args FROM git_integration_custody j JOIN commands c ON j.command_id=c.id
             WHERE j.command_id=?1 AND j.scratch_id=?2 AND j.data_root=?3 AND j.cleaned=0",
            params![self.command_id, self.scratch_id, self.data_root],
            |row| row.get(0)
        ));
        let frozen = projects::decode_frozen_git_integrate(&decode_json(&args)?)?;
        Ok(ScratchOwner::Integration {
            scope: frozen
                .caller
                .map(|caller| core::ExecutionScope::AgentGeneration {
                    agent_id: caller.agent,
                    generation: caller.generation,
                }),
            command_id: self.command_id.clone(),
            scratch_id: self.scratch_id.clone(),
        })
    }
}

impl Store {
    /// Both facts must survive a crash between reservation and mkdir.
    pub fn reserve_integration_custody(
        &mut self,
        record: &IntegrationCustody,
        now: i64,
    ) -> Result<ScratchArtifact> {
        self.task_write(|tx| {
            let admitted = load_command_record(tx, &record.command_id)?.is_some_and(|row| {
                row.command.verb == "git.integrate"
                    && row.state == CommandState::Dispatched
                    && row.command.args["common_dir"].as_str() == Some(&record.common_dir)
                    && row.command.args["canonical_checkout"].as_str() == Some(&record.checkout)
            });
            if !admitted {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "integration custody changed",
                ));
            }
            db!(tx.execute(
                "INSERT INTO git_integration_custody
                     (command_id,scratch_id,data_root,checkout,common_dir,boot_id)
                 VALUES (?1,?2,?3,?4,?5,?6)",
                params![
                    record.command_id,
                    record.scratch_id,
                    record.data_root,
                    record.checkout,
                    record.common_dir,
                    record.boot_id
                ],
            ));
            let owner = record.owner(tx)?;
            cleanup::scratch::reserve_tx(tx, owner, &record.path(), now)
        })
    }

    fn integration_scratch(
        &mut self,
        record: &IntegrationCustody,
        now: i64,
    ) -> Result<ScratchArtifact> {
        let owner = record.owner(&self.connection)?;
        if let Some(row) = self.active_scratch(&owner)? {
            return Ok(row);
        }
        // Older releases retained the command but no directory identity.
        // Reserve the name for reconciliation, never adopt an existing tree.
        self.task_write(|tx| cleanup::scratch::reserve_tx(tx, owner, &record.path(), now))
    }

    /// Decode custody separately so an unreadable identity only blocks its own command.
    pub fn recoverable_integration_commands(
        &self,
        common_dir: Option<&str>,
    ) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let mut stmt = db!(self.connection.prepare(
            "SELECT j.command_id FROM git_integration_custody j JOIN commands c ON c.id=j.command_id
             WHERE j.cleaned=0 AND c.state NOT IN ('dispatched','accepted','queued')
               AND (?1 IS NULL OR j.common_dir=?1)"
        ));
        db!(stmt.query_map([common_dir], |row| row.get(0)))
            .collect::<rusqlite::Result<_>>()
            .map_err(sql_error!())
    }

    pub fn integration_cleanup(
        &mut self,
        command_id: &str,
        now: i64,
    ) -> Result<Option<(IntegrationCustody, ScratchArtifact)>> {
        let Some(record) = self.integration_custody(command_id)? else {
            return Ok(None);
        };
        let row = self.integration_scratch(&record, now)?;
        Ok(Some((record, row)))
    }

    fn integration_custody(&self, command_id: &str) -> Result<Option<IntegrationCustody>> {
        self.ensure_committed_reads()?;
        let mut stmt = db!(self.connection.prepare_cached(
            "SELECT command_id,scratch_id,data_root,checkout,common_dir,boot_id,armed,process_identity
             FROM git_integration_custody WHERE command_id=?1 AND cleaned=0"
        ));
        let mut rows = db!(stmt.query([command_id]));
        let Some(row) = db!(rows.next()) else {
            return Ok(None);
        };
        let process: Option<String> = db!(row.get(7));
        Ok(Some(IntegrationCustody {
            command_id: db!(row.get(0)),
            scratch_id: db!(row.get(1)),
            data_root: db!(row.get(2)),
            checkout: db!(row.get(3)),
            common_dir: db!(row.get(4)),
            boot_id: db!(row.get(5)),
            armed: db!(row.get(6)),
            process: process
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "integration process identity is invalid",
                    )
                })?,
        }))
    }

    pub fn arm_integration_process(&mut self, id: &str) -> Result<()> {
        self.integration_write(
            "UPDATE git_integration_custody SET armed=1,process_identity=NULL
             WHERE command_id=?1 AND armed=0 AND cleaned=0",
            [id],
        )
    }

    pub fn record_integration_process(
        &mut self,
        id: &str,
        identity: &core::ProcessIdentity,
    ) -> Result<()> {
        self.integration_write(
            "UPDATE git_integration_custody SET process_identity=?2
             WHERE command_id=?1 AND armed=1 AND cleaned=0 AND process_identity IS NULL",
            params![id, encode_json(identity)?],
        )
    }

    pub fn clear_integration_process(&mut self, id: &str) -> Result<()> {
        self.integration_write(
            "UPDATE git_integration_custody SET armed=0,process_identity=NULL
             WHERE command_id=?1 AND cleaned=0",
            [id],
        )
    }

    pub fn mark_integration_ref_pending(&mut self, id: &str, pending: bool) -> Result<()> {
        self.integration_write(
            "UPDATE git_integration_custody SET ref_pending=?2 WHERE command_id=?1 AND cleaned=0",
            params![id, pending],
        )
    }

    /// Even a command whose custody cannot be decoded needs an inspectable wait.
    pub fn retain_integration_cleanup(&mut self, id: &str, cause: &Error, now: i64) -> Result<()> {
        self.task_write(|tx| {
            cleanup::scratch::integration_wait_tx(tx, id, Some(&cause.to_string()), false, now)
        })
    }

    /// Release custody, retire the exact reservation and close its wait together.
    pub fn complete_integration_cleanup(&mut self, row: &ScratchArtifact, now: i64) -> Result<()> {
        let ScratchOwner::Integration {
            command_id,
            scratch_id,
            ..
        } = &row.owner
        else {
            return Err(Error::new(
                ErrorCode::BadState,
                "integration scratch required",
            ));
        };
        self.task_write(|tx| {
            if db!(tx.execute(
                "UPDATE git_integration_custody SET cleaned=1,armed=0,process_identity=NULL
                 WHERE command_id=?1 AND scratch_id=?2 AND cleaned=0",
                params![command_id, scratch_id],
            )) != 1
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "integration custody changed",
                ));
            }
            cleanup::scratch::settle_tx(tx, row, ScratchOutcome::Removed, now)
        })
    }

    fn integration_write(&mut self, sql: &str, params: impl rusqlite::Params) -> Result<()> {
        self.ensure_writer_healthy()?;
        let result = self.connection.execute(sql, params);
        self.check_integration_custody_write(result)
    }

    fn check_integration_custody_write(&mut self, result: rusqlite::Result<usize>) -> Result<()> {
        let result = result.map_err(sql_error!()).and_then(|count| {
            if count == 1 {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::BadState,
                    "integration custody changed",
                ))
            }
        });
        self.fault_on_persistence_error(&result);
        result
    }
}
