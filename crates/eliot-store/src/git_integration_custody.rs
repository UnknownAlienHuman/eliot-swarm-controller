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

impl Store {
    /// Reserve an exact scratch name before creating any filesystem state.
    pub fn reserve_integration_custody(&mut self, record: &IntegrationCustody) -> Result<()> {
        self.ensure_writer_healthy()?;
        let result = self.connection.execute(
            "INSERT INTO git_integration_custody
                 (command_id,scratch_id,data_root,checkout,common_dir,boot_id)
             SELECT id,?2,?3,?4,?5,?6 FROM commands
             WHERE id=?1 AND verb='git.integrate' AND state='dispatched'
               AND json_extract(args,'$.common_dir')=?5
               AND json_extract(args,'$.canonical_checkout')=?4",
            params![
                record.command_id,
                record.scratch_id,
                record.data_root,
                record.checkout,
                record.common_dir,
                record.boot_id
            ],
        );
        self.check_integration_custody_write(result)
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

    pub fn integration_custody(&self, command_id: &str) -> Result<Option<IntegrationCustody>> {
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

    /// Only proven cleanup releases custody. Close its wait in the same commit.
    pub fn settle_integration_cleanup(
        &mut self,
        id: &str,
        cause: Option<&Error>,
        now: i64,
    ) -> Result<()> {
        let wait = cause.map(|error| core::api::OwnerWait {
            reason: format!("Git integration cleanup for command {id} is pending ({error})"),
            next_step: "Swarm will recheck custody at daemon startup or on the next new integration for this repository.".to_owned(),
            next_at_ms: None,
            owner_action: None,
        });
        self.task_write(|tx| {
            if wait.is_none()
                && db!(tx.execute(
                    "UPDATE git_integration_custody SET armed=0,process_identity=NULL,cleaned=1
                     WHERE command_id=?1 AND cleaned=0",
                    [id],
                )) != 1
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "integration custody changed",
                ));
            }
            coordination::sync_owner_wait_tx(
                tx,
                &format!("git-integration:{id}"),
                wait.as_ref(),
                now,
            )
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
