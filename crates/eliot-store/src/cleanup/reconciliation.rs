//! Artifact readback is separate from cleanup dispatch. Only an Owner may release custody.
use super::*;

impl Store {
    pub fn unknown_native_sessions(
        &self,
        after: (i64, i64),
        page_size: usize,
    ) -> Result<Vec<((i64, i64), String)>> {
        self.ensure_committed_reads()?;
        let mut query = self
            .connection
            .prepare_cached(&format!(
                "SELECT art.agent,art.rowid,art.id FROM artifacts art INDEXED BY artifacts_unknown_agent
             JOIN agents a ON a.id=art.agent AND a.generation>=art.generation
             WHERE json_valid(art.body) AND json_extract(art.body,'$.state')='unknown'
               AND json_extract(art.body,'$.kind')='native_session'
               AND a.state IN ('failed','lost','stopped')
               AND (art.agent,art.rowid)>(?1,?2)
             UNION ALL
             SELECT art.agent,art.rowid,art.id FROM artifacts art
             JOIN agents a ON a.id=art.agent AND a.generation>=art.generation
             WHERE art.id IN ({PENDING_NATIVE_ONLY})
               AND a.state IN ('failed','lost','stopped')
               AND (art.agent,art.rowid)>(?1,?2)
             ORDER BY 1,2 LIMIT ?3"
            ))
            .map_err(sql_error!())?;
        query
            .query_map(params![after.0, after.1, page_size as i64], |row| {
                Ok(((row.get(0)?, row.get(1)?), row.get(2)?))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<_>>()
            .map_err(sql_error!())
    }

    pub fn unknown_cleanup_artifact(&self, id: &str) -> Result<ArtifactView> {
        self.ensure_committed_reads()?;
        let body: String = self
            .connection
            .query_row("SELECT body FROM artifacts WHERE id=?1", [id], |row| {
                row.get(0)
            })
            .optional()
            .map_err(sql_error!())?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "artifact absent"))?;
        let artifact: ArtifactView = serde_json::from_str(&body)
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid artifact row"))?;
        if artifact.state != "unknown" {
            return Err(Error::new(
                ErrorCode::BadState,
                "artifact custody is no longer unknown",
            ));
        }
        self.require_cleanup_attempt_idle(&artifact)?;
        Ok(artifact)
    }

    pub(super) fn require_cleanup_attempt_idle(&self, artifact: &ArtifactView) -> Result<()> {
        if self
            .cleanup_attempts
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .any(|paths| {
                artifact.kind != ArtifactKind::NativeSession || paths.contains(&artifact.path)
            })
        {
            return Err(Error::new(
                ErrorCode::Busy,
                "an artifact cleanup attempt is still running",
            ));
        }
        Ok(())
    }

    pub fn artifact_reconciliation_quiescent(&self, artifact: &ArtifactView) -> Result<bool> {
        if artifact.kind == ArtifactKind::NativeSession
            && artifact.purpose == STARTUP_NATIVE_SESSION_PURPOSE
        {
            let Some(agent) = self.get_agent(&artifact.agent)? else {
                return Ok(false);
            };
            return Ok(agent.generation == artifact.generation
                && (cleanup_terminal(agent.state) || agent.state == AgentState::Lost)
                && capacity::has_owned_exit_and_reader_drain_tx(
                    &self.connection,
                    parse_agent_id(&agent.id)?,
                    artifact.generation,
                )?);
        }
        if artifact.kind == ArtifactKind::NativeSession && self.connection.query_row(
            &format!("SELECT EXISTS(SELECT 1 {PENDING_CLEANUP_ITEMS}
                 AND (json_extract(r.value,'$.artifact_id')=?1 OR EXISTS(
                    SELECT 1 FROM json_each(p.body,'$.items') i, json_each(i.value,'$.native_cascade') c
                    WHERE json_extract(i.value,'$.artifact.id')=json_extract(r.value,'$.artifact_id')
                      AND json_extract(c.value,'$.artifact.id')=?1)))"),
            [&artifact.id],|r| r.get::<_,bool>(0)
        ).map_err(sql_error!())? {
            return Ok(false);
        }
        self.cleanup_agent_quiescent(artifact)
    }

    pub fn reconcile_cleanup_artifact(
        &mut self,
        observed: &ArtifactView,
        request: &ArtifactReconcileRequest,
        absent: bool,
        now: i64,
    ) -> Result<ArtifactView> {
        self.ensure_writer_healthy()?;
        request.validate()?;
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Invalid, "artifact reconciliation cannot encode"))?;
        if let Some(replay) =
            self.cleanup_replay("owner", &request.id, "artifact.reconcile", &payload)?
        {
            return Ok(replay);
        }
        validate_external_call_id(&self.connection, &request.id, now)?;
        if request.artifact != observed.id {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Readback belongs to another artifact",
            ));
        }
        self.settle_artifact_readback(
            observed,
            &request.id,
            request.release_custody.as_ref(),
            absent,
            Some(&payload),
            now,
        )
    }

    /// A crash can leave a completed removal reserved. Only settle absence,
    /// never retry the deletion or release a still-present directory.
    pub fn settle_missing_generation_directory(
        &mut self,
        observed: &ArtifactView,
        now: i64,
    ) -> Result<ArtifactView> {
        self.ensure_writer_healthy()?;
        if !Self::generation_directory(observed) || self.cleanup_root_has_descendants(observed)? {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Generation directory is not independently reclaimable",
            ));
        }
        self.settle_artifact_readback(
            observed,
            &ulid::Ulid::generate().to_string(),
            None,
            true,
            None,
            now,
        )
    }

    /// Internal readback has no Owner operation or release authority.
    pub fn settle_native_session_readback(
        &mut self,
        observed: &ArtifactView,
        present: bool,
        now: i64,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        if observed.kind != ArtifactKind::NativeSession {
            return Err(Error::new(ErrorCode::Invalid, "Expected a native session"));
        }
        self.settle_artifact_readback(
            observed,
            &ulid::Ulid::generate().to_string(),
            None,
            !present,
            None,
            now,
        )?;
        Ok(())
    }
}
