//! All writes to the artifacts and cleanup_plans tables.
use super::apply::{prior_project_cleanup, update_cleanup_receipt};
use super::custody::{cleanup_path, cleanup_root_has_descendants};
use super::native::{
    known_native_session_artifact, native_cascade_binding, native_root_absent,
    native_session_namespace,
};
use super::*;
use crate::coordination::{Sender, parse_sender, retain_write_tx};
use rusqlite::named_params;

pub(crate) mod scratch {
    //! Scratch has a durable reservation before mkdir and a separate identity
    //! receipt before use. Only the owning subsystem can prove process closure.
    use super::*;
    use eliot_core::ExecutionScope;

    #[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    #[serde(tag = "kind", deny_unknown_fields)]
    pub enum ScratchOwner {
        #[serde(rename = "runtime_scratch")]
        Runtime {
            scope: ExecutionScope,
            start_op_id: String,
            start_rev: Option<i64>,
        },
        #[serde(rename = "integration_scratch")]
        Integration {
            scope: Option<ExecutionScope>,
            command_id: String,
            scratch_id: String,
        },
        #[serde(rename = "reader_scratch")]
        Reader {
            scope: Option<ExecutionScope>,
            reader_id: String,
        },
    }

    #[derive(Clone, Debug)]
    pub struct ScratchArtifact {
        pub artifact: ArtifactView,
        pub owner: ScratchOwner,
    }

    pub enum ScratchOutcome<'a> {
        Removed,
        Retained(&'a str),
        Orphan(&'a str),
    }

    fn changed() -> Error {
        Error::new(ErrorCode::IdentityChanged, "scratch custody changed")
    }

    impl ScratchOwner {
        fn binding(&self) -> Result<(ArtifactKind, Option<&ExecutionScope>)> {
            let (kind, scope) = match self {
                Self::Runtime {
                    scope,
                    start_op_id,
                    start_rev,
                } => {
                    core::validate_command_id(start_op_id)?;
                    if !matches!(
                        (scope, start_rev),
                        (ExecutionScope::AgentGeneration { .. }, None)
                            | (ExecutionScope::TaskAttempt { .. }, Some(1..))
                    ) {
                        return Err(changed());
                    }
                    (ArtifactKind::RuntimeScratch, Some(scope))
                }
                Self::Integration {
                    scope,
                    command_id,
                    scratch_id,
                } => {
                    core::validate_command_id(command_id)?;
                    core::validate_command_id(scratch_id)?;
                    (ArtifactKind::IntegrationScratch, scope.as_ref())
                }
                Self::Reader { scope, reader_id } => {
                    core::validate_command_id(reader_id)?;
                    (ArtifactKind::ReaderScratch, scope.as_ref())
                }
            };
            if let Some(scope) = scope {
                scope.validate()?;
            }
            Ok((kind, scope))
        }
    }

    pub(crate) fn reserve_tx(
        tx: &Transaction<'_>,
        owner: ScratchOwner,
        path: &Path,
        now: i64,
    ) -> Result<ScratchArtifact> {
        reserve_scoped_tx(tx, owner, path, now, false)
    }

    fn reserve_scoped_tx(
        tx: &Transaction<'_>,
        owner: ScratchOwner,
        path: &Path,
        now: i64,
        legacy_import: bool,
    ) -> Result<ScratchArtifact> {
        let (kind, scope) = owner.binding()?;
        let (agent, generation) = match scope {
            Some(ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            }) => {
                let id = parse_agent_id(agent_id)?;
                // A pre-ledger receipt can outlive its Agent. Keep the exact
                // scope in scratch without requiring a dangling foreign key.
                let agent = if legacy_import {
                    load_agent_record(tx, id)?.map(|row| row.id)
                } else {
                    Some(id)
                };
                (agent, *generation)
            }
            Some(ExecutionScope::TaskAttempt {
                task_id,
                r#gen,
                attempt_id,
            }) => {
                if !db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM task_attempts
                     WHERE task_id=?1 AND gen=?2 AND attempt_id=?3)",
                    params![task_id, r#gen, attempt_id],
                    |r| r.get::<_, bool>(0)
                )) {
                    return Err(changed());
                }
                (None, *r#gen)
            }
            None => (None, 0),
        };
        let path = path
            .to_str()
            .filter(|_| path.is_absolute())
            .ok_or_else(changed)?;
        let artifact = ArtifactView {
            id: ulid::Ulid::generate().to_string(),
            agent: agent.map(|num| format!("a{num}")).unwrap_or_default(),
            generation,
            project: String::new(),
            tree: Vec::new(),
            path: path.to_owned(),
            kind,
            purpose: "Private scratch".to_owned(),
            identity: String::new(),
            created_at: now,
            expires_at: None,
            state: "reserved".to_owned(),
            reconciliation: None,
            git: None,
        };
        db!(tx.execute(
            "INSERT INTO artifacts(id,agent,generation,path,body,seq,custody_namespace,scratch)
         VALUES (?1,?2,?3,?4,?5,(SELECT COALESCE(MAX(seq),0)+1 FROM artifacts),
                 (SELECT namespace FROM custody_binding WHERE singleton=1),?6)",
            params![
                artifact.id,
                agent,
                generation,
                path,
                encode_json(&artifact)?,
                encode_json(&owner)?
            ]
        ));
        Ok(ScratchArtifact { artifact, owner })
    }

    // Compare the whole reservation, including its namespace and previous phase.
    // A late result cannot retire another start or a replacement at the same path.
    fn transition_tx(
        tx: &Transaction<'_>,
        row: &ScratchArtifact,
        state: &str,
        identity: &str,
    ) -> Result<ScratchArtifact> {
        let mut next = row.clone();
        next.artifact.state = state.to_owned();
        next.artifact.identity = identity.to_owned();
        if db!(tx.execute(
            "UPDATE artifacts SET body=?1 WHERE id=?2 AND path=?3 AND body=?4 AND scratch=?5
           AND (?6='orphan' OR custody_namespace=(SELECT namespace FROM custody_binding WHERE singleton=1))
           AND cleanup_state <> 'removed'",
            params![
                encode_json(&next.artifact)?,
                row.artifact.id,
                row.artifact.path,
                encode_json(&row.artifact)?,
                encode_json(&row.owner)?,
                state
            ],
        )) != 1
        {
            return Err(changed());
        }
        Ok(next)
    }

    // Integration already has a command-scoped wait with a command.get action.
    // Use the same subject even when the scratch receipt cannot be read.
    pub(crate) fn integration_wait_tx(
        tx: &Transaction<'_>,
        id: &str,
        cause: Option<&str>,
        orphan: bool,
        now: i64,
    ) -> Result<()> {
        let wait = cause.map(|error| OwnerWait {
            reason: format!("Git integration cleanup for command {id} is pending ({error})"),
            next_step: if orphan {
                "Preserve the orphaned checkout until its ownership is verified."
            } else {
                "Swarm will recheck custody at daemon startup or on the next new integration for this repository."
            }.to_owned(),
            next_at_ms: None,
            owner_action: orphan.then(|| "Inspect the command and directory identity.".to_owned()),
        });
        crate::coordination::sync_owner_wait_tx(
            tx,
            &format!("git-integration:{id}"),
            retained_owner_wait(wait).as_ref(),
            now,
        )
    }

    pub(crate) fn settle_tx(
        tx: &Transaction<'_>,
        row: &ScratchArtifact,
        outcome: ScratchOutcome<'_>,
        now: i64,
    ) -> Result<()> {
        let (state, reason) = match outcome {
            ScratchOutcome::Removed if row.artifact.state == "removing" => ("removed", None),
            ScratchOutcome::Removed => return Err(changed()),
            ScratchOutcome::Retained(reason) => ("retained", Some(reason)),
            ScratchOutcome::Orphan(reason) => ("orphan", Some(reason)),
        };
        transition_tx(tx, row, state, &row.artifact.identity)?;
        if let ScratchOwner::Integration { command_id, .. } = &row.owner {
            return integration_wait_tx(tx, command_id, reason, state == "orphan", now);
        }
        let wait = reason.map(|reason| OwnerWait {
            reason: format!(
                "Scratch {} ({}) {state}. {reason}",
                row.artifact.id, row.artifact.path
            ),
            next_step: if state == "orphan" {
                "Preserve the directory until its ownership is verified."
            } else {
                "Cleanup will recheck custody before retrying."
            }
            .to_owned(),
            next_at_ms: None,
            owner_action: (state == "orphan")
                .then(|| "Inspect the original operation and directory identity.".to_owned()),
        });
        crate::coordination::sync_owner_wait_tx(
            tx,
            &format!("scratch:{}", row.artifact.id),
            retained_owner_wait(wait).as_ref(),
            now,
        )
    }

    impl Store {
        pub fn reserve_scratch(
            &mut self,
            owner: ScratchOwner,
            path: &Path,
            now: i64,
        ) -> Result<ScratchArtifact> {
            if matches!(owner, ScratchOwner::Integration { .. }) {
                return Err(changed());
            }
            self.task_write(|tx| reserve_tx(tx, owner, path, now))
        }

        /// Upgrade a verified pre-ledger creation receipt. Commit both facts
        /// before the daemon retires the original receipt on disk.
        pub fn import_runtime_scratch(
            &mut self,
            owner: ScratchOwner,
            path: &Path,
            identity: &str,
            now: i64,
        ) -> Result<()> {
            if !matches!(owner, ScratchOwner::Runtime { .. }) || identity.is_empty() {
                return Err(changed());
            }
            if let Some(row) = self.active_scratch(&owner)? {
                // Stored rows keep the spelling of the daemon that wrote
                // them; compare through the spelling-insensitive key.
                let same_path = path.to_str().is_some_and(|current| {
                    core::workspace_path_key(&row.artifact.path)
                        == core::workspace_path_key(current)
                });
                return if same_path && row.artifact.identity == identity {
                    Ok(())
                } else {
                    Err(changed())
                };
            }
            if self
                .known_artifact_path(path.to_str().ok_or_else(changed)?)?
                .is_some()
            {
                return Err(changed());
            }
            self.task_write(|tx| {
                let row = reserve_scoped_tx(tx, owner, path, now, true)?;
                transition_tx(tx, &row, "live", identity)?;
                Ok(())
            })
        }

        /// A crash can leave the original marker after the event commits.
        pub fn record_foreign_runtime_scratch(&mut self, journal: &str, now: i64) -> Result<()> {
            const KIND: &str = "runtime_scratch_foreign";
            self.task_write(|tx| {
                if !db!(tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM events WHERE kind=?1 AND source='daemon'
                     AND json_extract(data,'$.runtime_journal')=?2)",
                    params![KIND, journal],
                    |row| row.get::<_, bool>(0)
                )) {
                    insert_daemon_event(
                        tx,
                        now,
                        KIND,
                        "cleanup",
                        None,
                        None,
                        json!({"runtime_journal": journal}),
                    )?;
                }
                Ok(())
            })
        }

        pub fn bind_scratch(
            &mut self,
            row: &ScratchArtifact,
            identity: &str,
        ) -> Result<ScratchArtifact> {
            if row.artifact.state != "reserved" || identity.is_empty() {
                return Err(changed());
            }
            self.task_write(|tx| transition_tx(tx, row, "live", identity))
        }

        pub fn plan_scratch_removal(&mut self, row: &ScratchArtifact) -> Result<ScratchArtifact> {
            if !matches!(
                row.artifact.state.as_str(),
                "live" | "retained" | "removing" | "reserved"
            ) {
                return Err(changed());
            }
            self.task_write(|tx| transition_tx(tx, row, "removing", &row.artifact.identity))
        }

        pub fn settle_scratch(
            &mut self,
            row: &ScratchArtifact,
            outcome: ScratchOutcome<'_>,
            now: i64,
        ) -> Result<()> {
            self.task_write(|tx| settle_tx(tx, row, outcome, now))
        }

        pub fn active_scratch(&self, owner: &ScratchOwner) -> Result<Option<ScratchArtifact>> {
            self.ensure_committed_reads()?;
            let found: Option<(String, bool)> = db!(self
                .connection
                .query_row(
                    "SELECT body, custody_namespace IS (SELECT namespace FROM custody_binding WHERE singleton=1)
                     FROM artifacts WHERE scratch=?1 AND cleanup_state <> 'removed'",
                    [encode_json(owner)?],
                    |r| Ok((r.get(0)?, r.get(1)?))
                )
                .optional());
            match found {
                Some((body, true)) => decode(&body, owner.clone()).map(Some),
                Some((_, false)) => Err(changed()),
                None => Ok(None),
            }
        }

        pub fn orphan_foreign_scratch(&mut self, now: i64) -> Result<()> {
            self.task_write(|tx| {
                let mut stmt = db!(tx.prepare(
                    "SELECT body,scratch FROM artifacts WHERE scratch IS NOT NULL
                     AND cleanup_state NOT IN ('orphan','removed')
                     AND custody_namespace IS NOT (SELECT namespace FROM custody_binding WHERE singleton=1)"
                ));
                let rows = db!(stmt.query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))));
                for (body, owner) in db!(rows.collect::<rusqlite::Result<Vec<_>>>()) {
                    let row = decode(&body, serde_json::from_str(&owner).map_err(|_| changed())?)?;
                    settle_tx(tx, &row, ScratchOutcome::Orphan("Store data root changed."), now)?;
                }
                Ok(())
            })
        }

        pub fn scratch_inventory(&self, kind: ArtifactKind) -> Result<Vec<ScratchArtifact>> {
            self.ensure_committed_reads()?;
            let mut stmt = db!(self.connection.prepare(
                "SELECT body,scratch FROM artifacts WHERE scratch IS NOT NULL AND cleanup_state <> 'removed'
                 AND custody_namespace=(SELECT namespace FROM custody_binding WHERE singleton=1)
                 AND json_extract(body,'$.kind')=?1 AND cleanup_state <> 'orphan' ORDER BY seq"
            ));
            let mut rows = db!(stmt.query([serde_json::to_value(kind)
                .map_err(|_| changed())?
                .as_str()
                .ok_or_else(changed)?]));
            let mut result = Vec::new();
            while let Some(row) = db!(rows.next()) {
                let owner: String = db!(row.get(1));
                result.push(decode(
                    &db!(row.get::<_, String>(0)),
                    serde_json::from_str(&owner).map_err(|_| changed())?,
                )?);
            }
            Ok(result)
        }
    }

    pub(super) fn decode(body: &str, owner: ScratchOwner) -> Result<ScratchArtifact> {
        let artifact: ArtifactView = serde_json::from_str(body).map_err(|_| changed())?;
        if owner.binding()?.0 != artifact.kind || !Path::new(&artifact.path).is_absolute() {
            return Err(changed());
        }
        Ok(ScratchArtifact { artifact, owner })
    }
}

const SWARM_PLUGIN_INSTANCE_PURPOSE: &str = "Swarm plugin instance directory";

pub(super) const STARTUP_NATIVE_SESSION_PURPOSE: &str = "failed native start";

fn insert_artifact(tx: &Transaction<'_>, agent: i64, artifact: &ArtifactView) -> Result<()> {
    // Preserve known native provenance, including a foreign namespace. A new
    // observation without a process binding still belongs in this ledger.
    let namespace = if artifact.kind == ArtifactKind::NativeSession {
        native_session_namespace(tx, artifact)?
    } else {
        None
    };
    tx.execute(
        "INSERT INTO artifacts(id,agent,generation,path,body,seq,custody_namespace)
         VALUES (?1,?2,?3,?4,?5,(SELECT COALESCE(MAX(seq),0)+1 FROM artifacts),
                 COALESCE(?6,(SELECT namespace FROM custody_binding WHERE singleton=1)))",
        params![
            artifact.id,
            agent,
            artifact.generation,
            artifact.path,
            encode_json(artifact)?,
            namespace
        ],
    )
    .map_err(sql_error!())?;
    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum ModelCatalogueKind {
    ModelCatalogue,
}

/// A reader has no agents.id. Its synthetic generation is shared by model
/// queries, so authority also binds one process birth and one private instance.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct ModelCatalogueArtifact {
    kind: ModelCatalogueKind,
    pub id: String,
    pub scope: core::ExecutionScope,
    pub process: ProcessIdentity,
    pub path: String,
    pub instance_identity: String,
    pub identity: String,
    pub created_at: i64,
}

impl ModelCatalogueArtifact {
    pub const READER: &str = "model-list";

    pub fn owns_scope(scope: &core::ExecutionScope) -> bool {
        matches!(scope, core::ExecutionScope::AgentGeneration { agent_id, generation: 0 }
            if agent_id == Self::READER)
    }

    pub fn planned(
        id: String,
        scope: core::ExecutionScope,
        process: ProcessIdentity,
        path: String,
        instance_identity: String,
        created_at: i64,
    ) -> Self {
        Self {
            kind: ModelCatalogueKind::ModelCatalogue,
            id,
            scope,
            process,
            path,
            instance_identity,
            identity: String::new(),
            created_at,
        }
    }
}

pub enum ModelCatalogueSettlement {
    Removed,
    Retained,
    Retry,
}

impl Store {
    /// Schema 221 also permits agentless Git resources. Enforce the exact
    /// reader scope here and commit its reservation before exclusive creation.
    pub fn create_model_catalogue(
        &mut self,
        row: &mut ModelCatalogueArtifact,
        create: impl FnOnce() -> Result<String>,
    ) -> Result<()> {
        if !ModelCatalogueArtifact::owns_scope(&row.scope)
            || !row.identity.is_empty()
            || row.instance_identity.is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid catalogue reservation",
            ));
        }
        self.task_write(|tx| {
            let inserted = db!(tx.execute(
                "INSERT INTO artifacts(id,generation,path,body,seq,custody_namespace)
                 SELECT ?1,0,?2,json_set(?3,'$.state','planned'),
                        (SELECT COALESCE(MAX(seq),0)+1 FROM artifacts),namespace
                 FROM custody_binding WHERE singleton=1 AND namespace IS NOT NULL",
                params![row.id, row.path, encode_json(row)?]
            ));
            if inserted != 1 {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "missing catalogue custody",
                ));
            }
            Ok(())
        })?;
        if let Err(error) = create().and_then(|identity| self.bind_model_catalogue(row, identity)) {
            // A collision or an unbound child never grants authority to delete.
            self.transition_catalogue(row, "planned", "retained", "")?;
            self.report_model_catalogue(&row.path, "model_catalogue_orphan");
            return Err(error);
        }
        Ok(())
    }

    // Compare the entire frozen receipt, including scope, process, parent and
    // child identity. A path lookup alone can never grant removal authority.
    fn transition_catalogue(
        &mut self,
        row: &ModelCatalogueArtifact,
        from: &str,
        to: &str,
        identity: &str,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        if !ModelCatalogueArtifact::owns_scope(&row.scope) {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "invalid catalogue owner",
            ));
        }
        let changed = self
            .connection
            .prepare_cached(
                "UPDATE artifacts SET body=json_set(body,'$.state',?5,'$.identity',?6),
                    path=CASE WHEN ?5='removed' THEN 'retired:'||id ELSE path END
             WHERE agent IS NULL AND generation=0 AND id=?1 AND path=?2
               AND (body=json_set(?3,'$.state',?4)
                    OR (?5='removing' AND body=json_set(?3,'$.state','removing')))
               AND custody_namespace=(SELECT namespace FROM custody_binding WHERE singleton=1)",
            )
            .map_err(sql_error!())?
            .execute(params![
                row.id,
                row.path,
                encode_json(row)?,
                from,
                to,
                identity
            ])
            .map_err(sql_error!())?;
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "model catalogue ownership changed",
            ));
        }
        Ok(())
    }

    fn bind_model_catalogue(
        &mut self,
        row: &mut ModelCatalogueArtifact,
        identity: String,
    ) -> Result<()> {
        if identity.is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "missing model catalogue identity",
            ));
        }
        self.transition_catalogue(row, "planned", "live", &identity)?;
        row.identity = identity;
        Ok(())
    }

    /// The reader owner or its successor must prove exit before planning.
    /// Recheck the same durable authority even for an interrupted removal.
    pub fn plan_model_catalogue_removal(&mut self, row: &ModelCatalogueArtifact) -> Result<bool> {
        if row.identity.is_empty() {
            return Err(Error::new(ErrorCode::NotAllowed, "unbound model catalogue"));
        }
        match self.transition_catalogue(row, "live", "removing", &row.identity) {
            Ok(()) => Ok(true),
            Err(error) if error.code == ErrorCode::IdentityChanged => {
                self.report_model_catalogue(&row.path, "model_catalogue_orphan");
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// Read back both public and staged names under the Store lock. On a failed
    /// observation leave the durable removal intent intact for the next sweep.
    pub fn settle_model_catalogue(
        &mut self,
        row: &ModelCatalogueArtifact,
        confirm_absence: impl FnOnce(&ModelCatalogueArtifact) -> Result<()>,
    ) -> Result<ModelCatalogueSettlement> {
        if let Err(error) = confirm_absence(row) {
            if matches!(
                error.code,
                ErrorCode::IdentityChanged | ErrorCode::Unsupported
            ) {
                self.transition_catalogue(row, "removing", "retained", &row.identity)?;
                self.resolve_model_catalogue(&row.path);
                self.report_model_catalogue(
                    &row.path,
                    if error.code == ErrorCode::IdentityChanged {
                        "model_catalogue_orphan"
                    } else {
                        "model_catalogue_retained"
                    },
                );
                return Ok(ModelCatalogueSettlement::Retained);
            }
            self.report_model_catalogue(&row.path, "model_catalogue_retained");
            return Ok(ModelCatalogueSettlement::Retry);
        }
        self.transition_catalogue(row, "removing", "removed", &row.identity)?;
        self.resolve_model_catalogue(&row.path);
        Ok(ModelCatalogueSettlement::Removed)
    }

    /// Discovery only. A matching name or identity is never a removal plan.
    pub fn model_catalogue_bound(&self, path: &str, identity: &str) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM artifacts WHERE agent IS NULL AND generation=0
               AND path=?1 AND json_valid(body) AND json_extract(body,'$.identity')=?2
               AND json_extract(body,'$.kind')='model_catalogue'
               AND custody_namespace=(SELECT namespace FROM custody_binding WHERE singleton=1))",
                params![path, identity],
                |r| r.get(0),
            )
            .map_err(sql_error!())
    }

    /// Boot candidates only. The daemon must prove exit and call
    /// plan_model_catalogue_removal before touching either state on disk.
    pub fn recover_model_catalogues(&mut self) -> Result<Vec<ModelCatalogueArtifact>> {
        let rows = self
            .connection
            .prepare(
                "SELECT path,body,cleanup_state FROM artifacts
             WHERE agent IS NULL AND generation=0 AND cleanup_state IS NOT 'removed'
               AND json_valid(body) AND json_extract(body,'$.kind')='model_catalogue'
               AND custody_namespace=(SELECT namespace FROM custody_binding WHERE singleton=1)",
            )
            .map_err(sql_error!())?
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let mut pending = Vec::new();
        for (path, body, state) in rows {
            let Ok(row) = serde_json::from_str::<ModelCatalogueArtifact>(&body) else {
                self.report_model_catalogue(&path, "model_catalogue_orphan");
                continue;
            };
            if !ModelCatalogueArtifact::owns_scope(&row.scope)
                || row.path != path
                || row.process.pid == 0
                || row.process.start_time == 0
                || row.process.host_boot_id.is_empty()
                || row.identity.is_empty()
                || row.instance_identity.is_empty()
            {
                self.report_model_catalogue(&path, "model_catalogue_orphan");
                continue;
            }
            match state.as_deref() {
                Some("live" | "removing") => pending.push(row),
                _ => self.report_model_catalogue(&path, "model_catalogue_retained"),
            }
        }
        Ok(pending)
    }
}

// The creating operation owns the row, even when a later publication reuses
// the same ref name. Only the original operation can bind its readback.
pub(crate) fn record_git_tx(tx: &Connection, id: &str, path: &str, body: Value) -> Result<()> {
    let raw = encode_json(&body)?;
    if body["state"] == "live" {
        // Only the latest publication owns this head or native PR. Do not
        // retire an unresolved sender or a receipt for another endpoint.
        db!(tx.execute(
            "UPDATE artifacts AS a SET body=json_set(a.body,'$.state','superseded')
             WHERE a.agent IS NULL AND json_valid(a.body) AND a.cleanup_state='live' AND a.id<>?1
               AND a.generation=json_extract(?2,'$.gen')
               AND json_extract(a.body,'$.task')=json_extract(?2,'$.task')
               AND json_extract(a.body,'$.kind')=json_extract(?2,'$.kind')
               AND json_extract(a.body,'$.reference')=json_extract(?2,'$.reference')
               AND json_extract(a.body,'$.pr') IS json_extract(?2,'$.pr')
               AND EXISTS (SELECT 1 FROM integration_steps old JOIN integration_steps new
                 ON new.common_dir=old.common_dir AND json_extract(new.transport,'$.endpoint')=json_extract(old.transport,'$.endpoint')
                 WHERE old.id=json_extract(a.body,'$.op_id') AND new.id=json_extract(?2,'$.op_id'))",
            params![id,raw]));
    }
    let changed = db!(tx.execute(
        "INSERT INTO artifacts(id,generation,path,body,seq)
         SELECT ?1,COALESCE(json_extract(?3,'$.gen'),0),?2,?3,COALESCE(MAX(seq),0)+1 FROM artifacts WHERE true
         ON CONFLICT(id) DO UPDATE SET body=excluded.body
         WHERE artifacts.agent IS NULL AND artifacts.path=excluded.path
           AND json_extract(artifacts.body,'$.op_id')=json_extract(excluded.body,'$.op_id')
           AND json_extract(artifacts.body,'$.kind')=json_extract(excluded.body,'$.kind')
           AND json_extract(artifacts.body,'$.oid')=json_extract(excluded.body,'$.oid')",
        params![id,path,raw]));
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::IdentityChanged,
            "Git resource binding changed",
        ));
    }
    Ok(())
}

/// Backfill remote resources from settled Task publication receipts. Receipt
/// fields provide ownership and ref identity, including the final train member.
pub(crate) fn backfill_task_remote_resources_tx(tx: &Connection) -> Result<()> {
    db!(tx.execute_batch(
        "CREATE INDEX artifacts_git_owner ON artifacts(json_extract(body,'$.task'),generation,json_extract(body,'$.reference'))
           WHERE agent IS NULL AND json_valid(body);
         WITH receipts AS (
            SELECT id,task_id,gen,new_oid AS oid,common_dir,updated_at,
              json_extract(transport,'$.canonical_checkout') AS repo,
              json_extract(admissions,'$.pr_receipt.repository_id') AS repository_id,
              CASE kind WHEN 'pr' THEN 'pull_request' ELSE 'remote_branch' END AS kind,
              CASE kind WHEN 'pr' THEN 'refs/heads/'||json_extract(admissions,'$.pr_receipt.head_ref')
                   ELSE json_extract(admissions,'$.forge.head_ref') END AS head,
              json_extract(admissions,'$.pr_receipt.number') AS pr,
              json_extract(input,'$.train.members[#-1].candidate.author') AS tail
            FROM integration_steps WHERE kind IN ('push_branch','pr') AND state='done' AND outcome='published'
         ), owned AS (
            SELECT *, 'git:'||kind||':'||id AS key,
              CASE WHEN head IN ('refs/heads/swarm/'||task_id,'refs/heads/swarm/'||task_id||'-g'||gen)
                   THEN task_id ELSE json_extract(tail,'$.task') END AS owner,
              CASE WHEN head IN ('refs/heads/swarm/'||task_id,'refs/heads/swarm/'||task_id||'-g'||gen)
                   THEN gen ELSE json_extract(tail,'$.gen') END AS generation
            FROM receipts WHERE oid IS NOT NULL
         )
         INSERT INTO artifacts(id,path,generation,body,seq)
         SELECT key,key,generation,json_object('kind',kind,'op_id',id,'task',owner,'gen',generation,
            'reference',head,'oid',oid,'pr',pr,'repo',repo,'common',common_dir,'repository_id',repository_id,
            'state',CASE WHEN EXISTS (
              SELECT 1 FROM integration_steps c WHERE c.kind='cleanup' AND c.task_id=owned.owner
                AND c.common_dir=owned.common_dir AND c.gen=owned.generation AND c.updated_at>=owned.updated_at
                AND json_extract(c.admissions,'$.head_ref')=owned.head AND c.outcome='remote_absent'
            ) THEN 'removed'
              WHEN row_number() OVER (PARTITION BY owner,generation,common_dir,kind,head,pr
                                      ORDER BY updated_at DESC,id DESC)>1 THEN 'superseded'
              ELSE 'live' END),
            (SELECT COALESCE(MAX(seq),0) FROM artifacts)+row_number() OVER (ORDER BY id)
         FROM owned WHERE head IN ('refs/heads/swarm/'||owner,'refs/heads/swarm/'||owner||'-g'||generation);

         UPDATE artifacts AS a SET body=json_set(a.body,'$.removal',c.id,'$.boot',c.sender_boot,
             '$.armed',json(CASE WHEN c.sender_armed THEN 'true' ELSE 'false' END),
             '$.process',json(c.sender_process),'$.state','removing')
         FROM integration_steps c JOIN integration_steps p ON p.common_dir=c.common_dir
           AND json_extract(p.transport,'$.endpoint') IS json_extract(c.transport,'$.endpoint')
         WHERE c.kind='cleanup' AND c.state IN ('sending','unknown')
           AND json_extract(a.body,'$.op_id')=p.id AND json_extract(a.body,'$.oid')=c.new_oid
           AND json_extract(c.admissions,'$.effect')='remove_remote_branch'
           AND a.agent IS NULL AND json_valid(a.body) AND a.cleanup_state='live' AND a.generation=c.gen
           AND json_extract(a.body,'$.task')=c.task_id
           AND json_extract(a.body,'$.reference')=json_extract(c.admissions,'$.head_ref')
           AND json_extract(a.body,'$.pr') IS json_extract(c.admissions,'$.closing_pr');"));
    Ok(())
}

/// Scalar head of one due ledger row. Discovery never decodes the body.
pub struct DueGitResourceHead {
    pub id: String,
    pub common: String,
    pub due_at: i64,
}

/// How one Git removal attempt settled. Final facts leave the ledger;
/// conditional facts park without a clock until their deciding input
/// re-arms them; only genuinely transient failures keep a recheck delay.
pub enum GitRemovalOutcome {
    Removed,
    /// The pin vanished before any removal was recorded. No longer owned.
    Lost,
    /// The published head (or local pin) belongs to someone else now.
    /// Preserved and no longer owned.
    Foreign,
    Retained {
        wait: OwnerWait,
        parked: Option<GitParkReason>,
    },
    RegistrationMissing {
        project: String,
        wait: OwnerWait,
    },
}

/// The deciding input a parked row waits for. Parked rows carry no due
/// instant; the matching input re-arms them instead of a fixed clock.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum GitParkReason {
    MergeProof,
    NotAllowed,
    OriginSweep,
}

impl GitParkReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MergeProof => "merge_proof",
            Self::NotAllowed => "not_allowed",
            Self::OriginSweep => "origin_sweep",
        }
    }
}

/// One rule for every retained resource (Git refs, scratch): only a wait
/// that names an owner action reaches the Owner inbox. Anything else stays
/// readable on the artifact itself; passing `None` closes an already open
/// Envelope through the ordinary write path.
fn retained_owner_wait(wait: Option<OwnerWait>) -> Option<OwnerWait> {
    wait.filter(|wait| wait.owner_action.is_some())
}

/// First live wait of one creating operation, if any. Every retained sync
/// for the operation keys off this single read.
fn retained_pending_tx(tx: &Transaction<'_>, op: &str) -> Result<Option<OwnerWait>> {
    let pending: Option<String> = db!(tx
        .query_row(
            "SELECT json_extract(body,'$.wait') FROM artifacts
             WHERE agent IS NULL AND json_valid(body) AND json_extract(body,'$.op_id')=?1
               AND json_type(body,'$.wait')='object'
               AND cleanup_state<>'removed' ORDER BY seq LIMIT 1",
            [op],
            |r| r.get(0)
        )
        .optional());
    pending.as_deref().map(decode_typed_json).transpose()
}

#[derive(serde::Deserialize)]
pub struct GitResource {
    pub kind: String,
    pub task: Option<String>,
    pub pr: Option<u64>,
    pub repository_id: Option<u64>,
    pub id: String,
    pub op_id: String,
    pub removal: Option<String>,
    pub boot: Option<String>,
    #[serde(default)]
    pub armed: bool,
    pub process: Option<core::ProcessIdentity>,
    pub state: String,
    pub repo: String,
    pub common: String,
    pub reference: String,
    pub oid: String,
    pub remote: Option<String>,
    pub endpoint_digest: Option<String>,
    pub branch: Option<ArtifactView>,
}

fn ref_id(op: &str, reference: &str) -> String {
    format!(
        "git:{op}:{}",
        core::task_revision_digest(reference.as_bytes())
    )
}

/// Record an observed archive with the absent branch's receipt. As for a
/// pre-existing archive after CAS, the terminal row grants no removal rights.
pub(super) fn record_preserved_archive_tx(
    tx: &Transaction<'_>,
    op: &str,
    artifact: &ArtifactView,
    oid: &str,
) -> Result<()> {
    let git = artifact
        .git
        .as_ref()
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Missing branch binding"))?;
    let reference = format!("refs/eliot/archive/{}", git.branch);
    let id = ref_id(op, &format!("{}:{reference}", git.common));
    record_git_tx(
        tx,
        &id,
        &id,
        json!({
            "kind":"archive_ref", "op_id":op, "state":"removed", "preserve":true,
            "agent":artifact.agent, "gen":artifact.generation, "branch":artifact,
            "repo":git.repo, "common":git.common, "reference":reference, "oid":oid
        }),
    )
}

pub(crate) fn reserve_task_ref_tx(
    tx: &Connection,
    op: &str,
    scope: &core::CommandScope,
    input: &core::WorkspacePreparationInput,
    reference: &str,
    oid: &str,
) -> Result<()> {
    let id = ref_id(op, reference);
    let kind = if reference.starts_with("refs/swarm/cloud/") {
        "cloud_ref"
    } else {
        "archive_ref"
    };
    record_git_tx(
        tx,
        &id,
        &id,
        json!({"kind":kind,"state":"planned","op_id":op,
        "task":scope.task,"gen":scope.r#gen,"attempt":scope.attempt_id,
        "repo":input.repo_path,"common":input.repo_common_dir,"reference":reference,"oid":oid}),
    )
}

impl Store {
    pub fn reserve_cloud_pin(
        &mut self,
        scope: &core::CommandScope,
        input: &core::WorkspacePreparationInput,
        reference: &str,
        oid: &str,
    ) -> Result<()> {
        self.task_write(|tx| {
            if !is_git_oid(oid) || reference != format!("refs/swarm/cloud/{}-g{}",scope.task,scope.r#gen)
                || !db!(tx.query_row("SELECT EXISTS(SELECT 1 FROM task_attempts a JOIN tasks t ON t.id=a.task_id
                   WHERE a.task_id=?1 AND a.gen=?2 AND a.attempt_id=?3 AND t.project_id=?4 AND t.gen=a.gen
                     AND t.status NOT IN ('done','cancelled'))",
                   params![scope.task,scope.r#gen,scope.attempt_id,input.project],|r| r.get::<_,bool>(0))) {
                return Err(Error::new(ErrorCode::IdentityChanged,"Cloud pin authority changed"));
            }
            reserve_task_ref_tx(tx,&scope.op_id,scope,input,reference,oid)
        })
    }

    pub fn confirm_cloud_pin(&mut self, scope: &core::CommandScope, oid: &str) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute(
                "UPDATE artifacts SET body=json_set(body,'$.state','live')
                 WHERE agent IS NULL AND json_valid(body) AND json_extract(body,'$.kind')='cloud_ref'
                   AND json_extract(body,'$.attempt')=?1 AND json_extract(body,'$.oid')=?2
                   AND cleanup_state='planned'",
                params![scope.attempt_id, oid]
            ));
            Ok(())
        })
    }

    pub fn reserve_branch_retirement(
        &mut self,
        op: &str,
        artifact: &ArtifactView,
        creating: bool,
        remote: Option<(&str, &str)>,
        now: i64,
    ) -> Result<()> {
        let git = artifact
            .git
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Missing branch binding"))?;
        self.task_write(|tx|{
            if !db!(tx.query_row("SELECT EXISTS(SELECT 1 FROM artifacts a JOIN cleanup_plans p ON p.apply_id=?1
                WHERE a.id=?2 AND a.agent=?3 AND a.generation=?4 AND a.cleanup_state='unknown'
                  AND json_extract(a.body,'$.identity')=?5
                  AND (?6=0 OR (p.principal='owner' AND json_extract(p.body,'$.apply_request.delete_remote')=1)))",
                params![op,artifact.id,parse_agent_id(&artifact.agent)?,artifact.generation,artifact.identity,remote.is_some()],
                |r|r.get::<_,bool>(0))) {
                return Err(Error::new(ErrorCode::IdentityChanged,"Branch retirement authority changed"));
            }
            let archive=format!("refs/eliot/archive/{}",git.branch);
            let head=format!("refs/heads/{}",git.branch);
            for (kind,reference,target) in [("archive_ref",&archive,None),("remote_branch",&head,remote)] {
                if kind=="remote_branch" && target.is_none() {continue;}
                let id=ref_id(op,&format!("{}:{reference}",git.common));
                record_git_tx(tx,&id,&id,json!({"kind":kind,"op_id":op,"state":"planned",
                    "agent":artifact.agent,"gen":artifact.generation,"branch":artifact,"due_at":now,
                    "preserve":target.is_none() && !creating,
                    "repo":git.repo,"common":git.common,"reference":reference,"oid":artifact.identity,
                    "remote":target.map(|t|t.0),"endpoint_digest":target.map(|t|core::task_revision_digest(t.1.as_bytes()))}))?;
            }
            Ok(())
        })
    }

    pub fn record_retirement_refs(
        &mut self,
        workspace: &core::WorkspacePreparation,
        op: &str,
        refs: impl IntoIterator<Item = (String, String)>,
    ) -> Result<()> {
        self.task_write(|tx| {
            for (reference,oid) in refs {
                let id=ref_id(op,&reference);
                record_git_tx(tx,&id,&id,json!({"kind":"archive_ref","state":"planned","op_id":op,
                    "agent":workspace.agent,"gen":workspace.target_generation,"workspace":workspace.worktree_path,
                    "repo":workspace.repo_path,"common":workspace.repo_common_dir,"reference":reference,"oid":oid}))?;
            }
            Ok(())
        })
    }
}

// One worker slot per repository common directory. Rows without a recorded
// common share the empty slot instead of blocking every repository.
const GIT_COMMON_SQL: &str = "COALESCE(json_extract(a.body,'$.common'),'')";

// Workspace deletion and publication are separate authorities. A generation
// alone never proves that its writer or handoff has finished.
const RELEASED_GIT: &str = "FROM artifacts a WHERE a.agent IS NULL AND json_valid(a.body)
    AND a.cleanup_state IN ('planned','live','removing','retained')
    AND json_extract(a.body,'$.reference') IS NOT NULL
    AND CASE
      WHEN json_type(a.body,'$.branch')='object' THEN
        a.cleanup_state<>'planned' OR json_extract(a.body,'$.kind')='archive_ref'
      WHEN json_extract(a.body,'$.kind') IN ('remote_branch','pull_request') THEN
        a.cleanup_state<>'planned' AND EXISTS (
          SELECT 1 FROM tasks t WHERE t.id=json_extract(a.body,'$.task')
            AND (a.generation<t.gen OR t.status IN ('done','cancelled'))
            AND (a.cleanup_state='removing' OR t.held_reason IS NOT 'blocked:owner_stop'))
        AND (json_extract(a.body,'$.kind')='pull_request' OR NOT EXISTS (
          SELECT 1 FROM artifacts p WHERE p.agent IS NULL AND json_valid(p.body) AND p.generation=a.generation
            AND p.cleanup_state IN ('planned','live','removing','retained')
            AND json_extract(p.body,'$.task')=json_extract(a.body,'$.task')
            AND json_extract(p.body,'$.reference')=json_extract(a.body,'$.reference')
            AND json_extract(p.body,'$.kind')='pull_request'))
      WHEN json_extract(a.body,'$.workspace') IS NOT NULL THEN NOT EXISTS (
        SELECT 1 FROM workspaces w WHERE w.worktree_path=json_extract(a.body,'$.workspace') AND w.phase<>'removed')
      WHEN json_extract(a.body,'$.kind')='archive_ref' THEN EXISTS (
        SELECT 1 FROM integration_steps s WHERE s.id=json_extract(a.body,'$.op_id') AND s.kind='cleanup'
          AND s.state='done' AND s.outcome='ok')
      WHEN json_extract(a.body,'$.kind')='cloud_ref' THEN EXISTS (
        SELECT 1 FROM tasks t WHERE t.id=json_extract(a.body,'$.task') AND t.status IN ('done','cancelled')
          AND NOT EXISTS (SELECT 1 FROM integration_steps s WHERE s.task_id=t.id AND s.state IN ('planned','sending','unknown')))
      ELSE 0 END";

fn git_resource_wakes_on(
    connection: &Connection,
    now: i64,
    exclude: &str,
    limit: i64,
) -> Result<(Vec<DueGitResourceHead>, Option<i64>)> {
    const DUE: &str = "COALESCE(json_extract(a.body,'$.due_at'),0)";
    let mut deadline = db!(connection.prepare_cached(&format!(
        "SELECT MIN({DUE}) {RELEASED_GIT}
           AND json_extract(a.body,'$.parked') IS NULL
           AND {GIT_COMMON_SQL} NOT IN (SELECT value FROM json_each(?1))"
    )));
    let next: Option<i64> = db!(deadline.query_row([exclude], |row| row.get(0)));
    // A future deadline has no head to dispatch. Do not sort or spool
    // the future inventory into a window just to find that deadline.
    if limit <= 0 || next.is_none_or(|at| at > now) {
        return Ok((Vec::new(), next));
    }
    let mut stmt = db!(connection.prepare_cached(&format!(
        "SELECT a.id,{GIT_COMMON_SQL},{DUE} {RELEASED_GIT}
           AND {DUE}<=?1 AND json_extract(a.body,'$.parked') IS NULL
           AND {GIT_COMMON_SQL} NOT IN (SELECT value FROM json_each(?2))
         ORDER BY json_extract(a.body,'$.due_at'),a.seq LIMIT ?3"
    )));
    let mut rows = db!(stmt.query(params![now, exclude, limit]));
    let mut heads = Vec::new();
    while let Some(row) = db!(rows.next()) {
        heads.push(DueGitResourceHead {
            id: db!(row.get(0)),
            common: db!(row.get(1)),
            due_at: db!(row.get(2)),
        });
    }
    Ok((heads, next))
}

#[cfg(test)]
#[test]
fn git_cleanup_registration_rearms_exact_project_without_timer() {
    crate::store_regression_tests::register_test_harness_metadata();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let path = root.join("eliot.db");
    let mut writer = Store::open(&path).unwrap();
    let project = |id: &str| crate::ProjectRegistrationInput {
        id: id.into(),
        checkout: root.to_string_lossy().into_owned(),
        repo_common_dir: root.to_string_lossy().into_owned(),
        git: None,
        profiles: vec![],
        actions: vec![],
    };
    for (id, park) in [("affected", "project-a"), ("retained", "project-b")] {
        let task = ulid::Ulid::generate().to_string();
        let attempt = ulid::Ulid::generate().to_string();
        writer
            .connection
            .execute(
                "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
               project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
               counters,created_at,updated_at,current_attempt_id)
             VALUES (?1,2,1,'done','fixture','[]','change','direct',0,'[]',
               ?2,?1,1,0,0,'{}',10,10,?3)",
                params![task, park, attempt],
            )
            .unwrap();
        record_git_tx(
            &writer.connection,
            id,
            id,
            json!({
                "kind": "remote_branch", "state": "retained", "gen": 1,
                "task": task, "reference": id, "common": id,
                "parked": "publication_registration", "parked_project": park,
            }),
        )
        .unwrap();
    }
    let reader = Store::open_read_only(&path).unwrap();
    let wakes = |now| reader.git_resource_wakes(now, "[]", 8).unwrap();
    assert!(wakes(100_000).1.is_none());
    assert!(
        !writer
            .upsert_project_registration("owner", &project("project-c"), 10)
            .unwrap()
            .value
            .1
    );
    assert!(wakes(100_000).1.is_none());
    assert!(
        writer
            .upsert_project_registration("owner", &project("project-a"), 11)
            .unwrap()
            .value
            .1
    );
    let (heads, next) = wakes(100_000);
    assert_eq!(next, Some(11));
    assert_eq!(
        heads
            .iter()
            .map(|head| head.id.as_str())
            .collect::<Vec<_>>(),
        ["affected"]
    );
    assert!(
        !writer
            .upsert_project_registration("owner", &project("project-a"), 12)
            .unwrap()
            .value
            .1
    );
    assert_eq!(wakes(100_000).1, Some(11));
    drop(reader);
    drop(writer);
    temp.close().unwrap();
}

#[cfg(test)]
#[test]
fn git_cleanup_registration_writer_rechecks_late_matching_commit() {
    crate::store_regression_tests::register_test_harness_metadata();
    let id = || ulid::Ulid::generate().to_string();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let mut store = Store::open(&root.join("eliot.db")).unwrap();
    let mut workflow = core::api::WorkflowDefinition::default();
    workflow.gate.claim = "owner".into();
    workflow.gate.cleanup = "auto".into();
    store
        .bootstrap_definitions(Some(&workflow), None, false, None)
        .unwrap();
    let (task, attempt) = (id(), id());
    let workspace = format!("task:{attempt}");
    let scope = core::CommandScope {
        task: task.clone(),
        rev: 1,
        r#gen: 1,
        attempt_id: attempt.clone(),
        op_id: id(),
    };
    let head = format!(
        "refs/heads/{}",
        scope.workspace_branch(core::AttemptRole::Executor)
    );
    let oid = "a".repeat(40);
    let checkout = root.to_string_lossy().into_owned();
    let transport = core::api::FrozenGitFetch {
        repository: "missing".into(),
        registration_revision: 1,
        canonical_checkout: checkout.clone(),
        common_dir: checkout.clone(),
        remote: "origin".into(),
        endpoint: "unused".into(),
        source_ref: "refs/heads/main".into(),
        advertised_oid: oid.clone(),
        tracking_ref: "refs/remotes/origin/main".into(),
        expected_old_oid: None,
        legacy_timeout_ms: (),
        credential_helper: None,
        hardened: None,
    };
    store.connection.execute(
        "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,project_id,
           budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,counters,created_at,
           updated_at,current_attempt_id)
         VALUES (?1,1,1,'done','fixture','[]','change','direct',0,'[]','missing',?1,1,0,0,'{}',1,1,?2)",
        params![task, attempt],
    ).unwrap();
    store
        .connection
        .execute(
            "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
           budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
         VALUES (?1,1,?2,1,'executor',1,'stopped','spent','observed',1,'{}',1,1)",
            params![task, attempt],
        )
        .unwrap();
    store
        .connection
        .execute(
            "INSERT INTO workspaces(id,target_generation,project,repo_path,repo_common_dir,
           requested_branch,base_oid,worktree_path,frozen_setup,phase,updated_at)
         VALUES (?1,1,'missing',?2,?2,?3,?4,?2,'{}','removed',1)",
            params![workspace, checkout, head, oid],
        )
        .unwrap();
    store.connection.execute(
        "INSERT INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,workspace_id,updated_at)
         VALUES (?1,1,?2,'task',?3,1)",
        params![task, attempt, workspace],
    ).unwrap();
    // A terminal Task may still carry the owner pause in its durable receipt.
    // Exercise the actual admission fence without issuing a Git command.
    for case in [
        "cancelled",
        "paused",
        "unsettled",
        "wrong_attempt",
        "incomplete",
        "sender",
        "stale_sender",
        "old_oid",
        "foreign_ref",
        "cloud_ref",
        "remote_branch",
        "pull_request",
    ] {
        let tx = store.connection.transaction().unwrap();
        let op = id();
        let status = if case == "paused" {
            "held"
        } else {
            "cancelled"
        };
        tx.execute(
            "UPDATE tasks SET status=?2,held_reason='blocked:owner_stop' WHERE id=?1",
            params![task, status],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,
                transport,admissions,new_oid,updated_at,outcome)
             VALUES (?1,?2,1,1,?3,'cleanup',?4,?5,'{}','{}',?6,1,'ok')",
            params![
                op,
                task,
                checkout,
                if case == "unsettled" {
                    "unknown"
                } else {
                    "done"
                },
                json!({"scope":scope}).to_string(),
                oid
            ],
        )
        .unwrap();
        let mut body = json!({
            "id":"archive", "kind":"archive_ref", "state":"retained", "task":task, "gen":1,
            "attempt":attempt, "op_id":op, "repo":checkout, "common":checkout,
            "reference":format!("refs/swarm/archive/{task}-g1"), "oid":oid
        });
        match case {
            "incomplete" => body["removal"] = json!("prior"),
            "sender" | "stale_sender" => {
                body["removal"] = json!("prior");
                body["boot"] = json!("boot");
                body["armed"] = json!(true);
            }
            "wrong_attempt" => body["attempt"] = json!(id()),
            "foreign_ref" => body["reference"] = json!("refs/eliot/archive/other"),
            "cloud_ref" | "remote_branch" | "pull_request" => body["kind"] = json!(case),
            _ => {}
        }
        record_git_tx(&tx, "archive", "archive", body.clone()).unwrap();
        let mut row = serde_json::from_value::<GitResource>(body).unwrap();
        if case == "old_oid" {
            row.oid = "b".repeat(40);
        }
        if case == "stale_sender" {
            row.armed = false;
        }
        let result = Store::begin_git_removal_tx(&tx, &row, "remove", "boot");
        if case == "cancelled" {
            result.unwrap();
        } else {
            assert_eq!(
                result.unwrap_err().code,
                ErrorCode::IdentityChanged,
                "{case}"
            );
        }
        let raw: String = tx
            .query_row("SELECT body FROM artifacts WHERE id='archive'", [], |r| {
                r.get(0)
            })
            .unwrap();
        let mut current: GitResource = serde_json::from_str(&raw).unwrap();
        if case != "cancelled" {
            assert_eq!(current.state, "retained", "{case}");
            continue;
        }
        // Restart before the local CAS, then a failed CAS retained for readback.
        assert_eq!(current.state, "removing");
        assert_eq!(current.removal.as_deref(), Some("remove"));
        Store::begin_git_removal_tx(&tx, &current, "next", "second").unwrap();
        tx.execute(
            "UPDATE artifacts SET body=json_set(body,'$.state','retained') WHERE id='archive'",
            [],
        )
        .unwrap();
        current.state = "retained".into();
        assert!(Store::begin_git_removal_tx(&tx, &current, "stale", "boot").is_err());
        current.removal = Some("next".into());
        current.boot = Some("second".into());
        Store::begin_git_removal_tx(&tx, &current, "retry", "third").unwrap();
    }
    let mut rows = Vec::new();
    for path in ["park-first", "commit-first", "sender-first"] {
        let op = id();
        store
            .connection
            .execute(
                "INSERT INTO integration_steps(id,task_id,rev,gen,common_dir,kind,state,input,
               transport,admissions,new_oid,observed_oid,updated_at,outcome,sender_started)
             VALUES (?1,?2,1,1,?3,'push_branch','done',?4,?5,?6,?7,?7,1,'published',1)",
                params![
                    op,
                    task,
                    checkout,
                    json!({"author":scope}).to_string(),
                    serde_json::to_string(&transport).unwrap(),
                    json!({"forge":{"head_ref":head}}).to_string(),
                    oid
                ],
            )
            .unwrap();
        let body = json!({
            "id": path, "kind": "remote_branch", "state": "retained", "gen": 1, "task": task,
            "reference": head, "repo": checkout, "common": checkout, "op_id": op, "oid": oid, "due_at": 5,
        });
        record_git_tx(&store.connection, path, path, body.clone()).unwrap();
        let row = serde_json::from_value::<GitResource>(body).unwrap();
        assert!(matches!(
            store.publication_removal_read(&row).unwrap(),
            crate::PublicationRemovalRead::RegistrationMissing { project } if project == "missing"
        ));
        rows.push(row);
    }
    let outcome = GitRemovalOutcome::RegistrationMissing {
        project: "missing".into(),
        wait: OwnerWait {
            reason: "registration absent".into(),
            next_step: "wait for registration".into(),
            next_at_ms: None,
            owner_action: None,
        },
    };
    let due = |store: &Store, id: &str| -> Option<i64> {
        store
            .connection
            .query_row(
                "SELECT json_extract(body,'$.due_at') FROM artifacts WHERE id=?1",
                [id],
                |r| r.get(0),
            )
            .unwrap()
    };
    store.settle_git_removal(&rows[0], &outcome, 6).unwrap();
    assert_eq!(due(&store, "park-first"), None);
    store.connection.execute(
        "UPDATE artifacts SET body=json_set(body,'$.state','removing','$.removal','other-sender',
            '$.armed',json('true')) WHERE id='sender-first'", [],
    ).unwrap();
    store.settle_git_removal(&rows[2], &outcome, 6).unwrap();
    assert_eq!(due(&store, "sender-first"), Some(5));
    assert!(
        store
            .upsert_project_registration(
                "owner",
                &crate::ProjectRegistrationInput {
                    id: "missing".into(),
                    checkout: checkout.clone(),
                    repo_common_dir: checkout,
                    git: None,
                    profiles: vec![],
                    actions: vec![],
                },
                7
            )
            .unwrap()
            .value
            .1
    );
    store.settle_git_removal(&rows[1], &outcome, 8).unwrap();
    assert_eq!(due(&store, "park-first"), Some(7));
    assert_eq!(due(&store, "commit-first"), Some(5));

    // Restoring publication opens a new interval, not a deletion lease.
    let row = &rows[0];
    let git = serde_json::from_value(json!({"publication":{
        "remotes":{"origin":transport.endpoint}, "task_publication":"pull_request",
        "github_cli":{"program":root.join("gh"),"config_dir":root,"host":"github.com",
            "repository":"owner/name","base_ref":"main"}
    }}))
    .unwrap();
    store
        .upsert_project_registration(
            "owner",
            &crate::ProjectRegistrationInput {
                id: transport.repository.clone(),
                checkout: row.repo.clone(),
                repo_common_dir: row.common.clone(),
                git: Some(git),
                profiles: vec![],
                actions: vec![],
            },
            9,
        )
        .unwrap();
    assert!(store.publication_removal_read(row).is_err_and(
        |err| err.failure_where.as_deref() == Some("publication.admission.registration")
    ));
    // One origin read answers every retained ref of the project, whatever
    // folder each was recorded with. The active sender row stays out.
    let input = store.origin_sweep_input_for_row(row).unwrap().unwrap();
    assert_eq!(input.project, "missing");
    assert_eq!(input.endpoint, transport.endpoint);
    assert_eq!(input.rows.len(), 2);
    // A retained ref that keeps failing settles without a timer.
    let stale = GitRemovalOutcome::Retained {
        wait: OwnerWait {
            reason: "stale".into(),
            next_step: "wait".into(),
            next_at_ms: Some(60_000),
            owner_action: None,
        },
        parked: None,
    };
    store.settle_git_removal(&rows[1], &stale, 10).unwrap();
    assert_eq!(due(&store, "commit-first"), None);
    let parked: Option<String> = store
        .connection
        .query_row(
            "SELECT json_extract(body,'$.parked') FROM artifacts WHERE id='commit-first'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(parked.as_deref(), Some("origin_sweep"));
    // An absent origin ref closes the local record.
    store
        .settle_git_removal(&rows[1], &GitRemovalOutcome::Removed, 11)
        .unwrap();
    let state: String = store
        .connection
        .query_row(
            "SELECT json_extract(body,'$.state') FROM artifacts WHERE id='commit-first'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(state, "removed");
    // A present or unreachable ref parks without a timer; the armed sender
    // row is untouched.
    store.park_origin_sweep_project("missing", 11).unwrap();
    let (due_at, parked): (Option<i64>, Option<String>) = store
        .connection
        .query_row(
            "SELECT json_extract(body,'$.due_at'),json_extract(body,'$.parked')
         FROM artifacts WHERE id='park-first'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(due_at, None);
    assert_eq!(parked.as_deref(), Some("origin_sweep"));
    assert_eq!(due(&store, "sender-first"), Some(5));
    drop(store);
    temp.close().unwrap();
}

#[cfg(test)]
#[test]
fn git_resource_wakes_preserves_deadline_and_page_order() {
    crate::store_regression_tests::register_test_harness_metadata();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let path = root.join("eliot.db");
    let writer = Store::open(&path).unwrap();
    for (id, common, due, parked) in [
        ("null", json!("site"), None, None),
        ("negative", json!("site"), Some(-7), None),
        ("parked", json!("site"), Some(-99), Some("waiting")),
        ("busy", json!("busy"), Some(-100), None),
        ("future", json!("future-repo"), Some(10), None),
        ("same-due", json!("site"), Some(-7), None),
    ] {
        let mut body = json!({
            "kind": "archive_ref", "state": "live", "gen": 1,
            "branch": {}, "reference": id, "common": common,
        });
        if let Some(due) = due {
            body["due_at"] = json!(due);
        }
        if let Some(parked) = parked {
            body["parked"] = json!(parked);
        }
        record_git_tx(&writer.connection, id, id, body).unwrap();
    }
    let readers = crate::ProjectionReaders::new(path.clone());
    let wakes = |now, exclude, limit| {
        readers
            .read(|store| store.git_resource_wakes(now, exclude, limit))
            .unwrap()
    };
    let (heads, next) = wakes(0, r#"["busy"]"#, 1);
    assert_eq!(
        heads.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
        ["null"]
    );
    assert_eq!(next, Some(-7));
    let (heads, next) = wakes(0, r#"["busy"]"#, 8);
    assert_eq!(
        heads.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
        ["null", "negative", "same-due"]
    );
    assert_eq!(next, Some(-7));
    let (heads, next) = wakes(0, r#"["busy","site"]"#, 8);
    assert!(heads.is_empty());
    assert_eq!(next, Some(10));
    let (heads, next) = wakes(10, r#"["busy","site"]"#, 8);
    assert_eq!(heads[0].id, "future");
    assert_eq!(next, Some(10));
    let (heads, next) = wakes(0, r#"["busy"]"#, 0);
    assert!(heads.is_empty());
    assert_eq!(next, Some(-7));
    // The same public entry also pins a standalone read when not called
    // from an existing ProjectionReaders transaction.
    let standalone = Store::open_read_only(&path).unwrap();
    let (heads, next) = standalone.git_resource_wakes(0, r#"["busy"]"#, 1).unwrap();
    assert_eq!(heads[0].id, "null");
    assert_eq!(next, Some(-7));
    drop(standalone);
    drop(readers);
    drop(writer);
    temp.close().unwrap();
}

impl Store {
    /// A crash can leave the local ref transaction committed and its apply
    /// receipt open. Only the exact frozen branch/plan pair can release it.
    pub fn confirm_branch_retirement(
        &mut self,
        row: &GitResource,
        artifact: &ArtifactView,
    ) -> Result<()> {
        self.require_cleanup_attempt_idle(artifact)?;
        let (principal, request): (String, String) = db!(self.connection.query_row(
            "SELECT p.principal,json_extract(p.body,'$.apply_request') FROM cleanup_plans p
             JOIN artifacts b ON b.id=?2 AND b.cleanup_state='unknown'
             WHERE p.apply_id=?1 AND json_extract(b.body,'$.identity')=?3",
            params![row.op_id, artifact.id, row.oid],
            |r| Ok((r.get(0)?, r.get(1)?))
        ));
        let CleanupJobReceipt::Apply(mut response) =
            self.cleanup_job_receipt(&principal, &row.op_id)?
        else {
            return Err(Error::new(
                ErrorCode::BadState,
                "Branch cleanup receipt changed",
            ));
        };
        let item = response
            .items
            .iter_mut()
            .find(|i| i.artifact_id == artifact.id && i.outcome == "unknown")
            .ok_or_else(|| Error::new(ErrorCode::BadState, "No pending branch retirement"))?;
        item.outcome = "removed".into();
        item.reason = None;
        let outcome = item.clone();
        self.settle_cleanup_item(
            &principal,
            &decode_typed_json(&request)?,
            &mut response,
            artifact,
            &outcome,
            None,
        )
    }

    /// Read the deadline and due heads from one committed snapshot.
    /// A due head identifies work; it does not authorize a filesystem effect.
    pub fn git_resource_wakes(
        &self,
        now: i64,
        exclude: &str,
        limit: i64,
    ) -> Result<(Vec<DueGitResourceHead>, Option<i64>)> {
        let _snapshot = self.begin_projection()?;
        git_resource_wakes_on(&self.connection, now, exclude, limit)
    }

    /// Oldest due row in one repository, undecided until the worker decodes
    /// it. The worker re-selects at dispatch so a stale head never acts.
    pub fn due_git_resource_raw_in(
        &self,
        now: i64,
        common: &str,
    ) -> Result<Option<(String, String)>> {
        let mut stmt = db!(self.connection.prepare_cached(&format!(
            "SELECT a.id,json_set(a.body,'$.id',a.id) {RELEASED_GIT}
               AND COALESCE(json_extract(a.body,'$.due_at'),0)<=?1
               AND json_extract(a.body,'$.parked') IS NULL
               AND {GIT_COMMON_SQL}=?2
             ORDER BY json_extract(a.body,'$.due_at'),a.seq LIMIT 1"
        )));
        Ok(db!(stmt
            .query_row(params![now, common], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })
            .optional()))
    }

    /// Fence one row the worker could not decode. The row keeps its state;
    /// only its due instant and wait move, and the creating operation's
    /// Owner wait stays in sync exactly like a settled retention.
    pub fn defer_git_resource(&mut self, id: &str, wait: &OwnerWait, now: i64) -> Result<()> {
        self.task_write(|tx| {
            let changed = db!(tx.execute(
                "UPDATE artifacts SET body=json_set(body,'$.due_at',?2,'$.wait',json(?3))
                 WHERE agent IS NULL AND json_valid(body) AND id=?1
                   AND cleanup_state IN ('planned','live','removing','retained')",
                params![id, wait.next_at_ms, encode_json(wait)?]
            ));
            if changed == 0 {
                return Ok(());
            }
            let op: Option<String> = db!(tx
                .query_row(
                    "SELECT json_extract(body,'$.op_id') FROM artifacts WHERE id=?1",
                    [id],
                    |r| r.get(0)
                )
                .optional());
            let Some(op) = op else { return Ok(()) };
            let pending = retained_pending_tx(tx, &op)?;
            crate::coordination::sync_owner_wait_tx(
                tx,
                &format!(
                    "git:retention:{}",
                    core::task_revision_digest(op.as_bytes())
                ),
                retained_owner_wait(pending).as_ref(),
                now,
            )?;
            Ok(())
        })
    }
}

/// One finished Task's retained refs with the live origin that answers
/// them all. The recorded folder never matters, only the registered
/// origin and the exact ref.
pub struct OriginSweepInput {
    pub project: String,
    pub checkout: String,
    pub endpoint: String,
    pub rows: Vec<GitResource>,
}

fn is_finished_task_git_row(tx: &Connection, row: &GitResource) -> Result<bool> {
    if !matches!(row.kind.as_str(), "remote_branch" | "pull_request") {
        return Ok(false);
    }
    let Some(task) = row.task.as_deref() else {
        return Ok(false);
    };
    let current: Option<bool> = db!(tx
        .query_row(
            "SELECT status IN ('done','cancelled') FROM tasks WHERE id=?1",
            [task],
            |row| row.get::<_, bool>(0)
        )
        .optional());
    Ok(current.unwrap_or(false))
}

impl Store {
    /// Every retained branch or PR ref of finished Tasks in the row's
    /// project, with the project's currently registered origin. None when
    /// this row is not a finished Task's retained ref or the project has
    /// no registered origin to read.
    pub fn origin_sweep_input_for_row(
        &self,
        row: &GitResource,
    ) -> Result<Option<OriginSweepInput>> {
        if row.state != "retained" || !matches!(row.kind.as_str(), "remote_branch" | "pull_request")
        {
            return Ok(None);
        }
        let Some(task) = row.task.as_deref() else {
            return Ok(None);
        };
        self.ensure_committed_reads()?;
        let project: Option<String> = db!(self
            .connection
            .query_row(
                "SELECT project_id FROM tasks WHERE id=?1 AND status IN ('done','cancelled')",
                [task],
                |row| row.get(0)
            )
            .optional());
        let Some(project) = project else {
            return Ok(None);
        };
        self.origin_sweep_input(&project)
    }

    fn origin_sweep_input(&self, project: &str) -> Result<Option<OriginSweepInput>> {
        let registration: Option<(String, Option<String>)> = db!(self
            .connection
            .query_row(
                "SELECT checkout,json_extract(git,'$.publication.remotes.origin')
                 FROM project_registrations WHERE id=?1",
                [project],
                |row| Ok((row.get(0)?, row.get(1)?))
            )
            .optional());
        let Some((checkout, Some(endpoint))) = registration else {
            return Ok(None);
        };
        let mut stmt = db!(self.connection.prepare(
            "SELECT a.id,json_set(a.body,'$.id',a.id) FROM artifacts a
             JOIN tasks t ON t.id=json_extract(a.body,'$.task')
             WHERE a.agent IS NULL AND json_valid(a.body)
               AND json_extract(a.body,'$.kind') IN ('remote_branch','pull_request')
               AND json_extract(a.body,'$.state')='retained'
               AND t.project_id=?1 AND t.status IN ('done','cancelled')
             ORDER BY a.seq"
        ));
        let mut rows = db!(stmt.query([project]));
        let mut refs = Vec::new();
        while let Some(row) = db!(rows.next()) {
            let raw: String = db!(row.get(1));
            refs.push(serde_json::from_str::<GitResource>(&raw).map_err(|_| {
                Error::new(ErrorCode::SourceIntegrity, "Git resource row cannot decode")
            })?);
        }
        if refs.is_empty() {
            return Ok(None);
        }
        Ok(Some(OriginSweepInput {
            project: project.to_owned(),
            checkout,
            endpoint,
            rows: refs,
        }))
    }

    /// Park every retained finished ref of a project after an origin read
    /// that answered nothing new. No due instant: the next boot or
    /// registration change re-arms the sweep.
    pub fn park_origin_sweep_project(&mut self, project: &str, _now: i64) -> Result<()> {
        self.task_write(|tx| {
            db!(tx.execute(
                "UPDATE artifacts
                 SET body=json_remove(json_set(body,'$.due_at',NULL,'$.parked',?2),'$.wait.next_at_ms')
                 WHERE agent IS NULL AND json_valid(body)
                   AND json_extract(body,'$.kind') IN ('remote_branch','pull_request')
                   AND json_extract(body,'$.state')='retained'
                   AND json_extract(body,'$.task') IN
                       (SELECT id FROM tasks WHERE project_id=?1 AND status IN ('done','cancelled'))",
                params![project, GitParkReason::OriginSweep.as_str()]
            ));
            Ok(())
        })
    }

    pub fn bind_git_sender(
        &mut self,
        op: &str,
        armed: bool,
        process: Option<&core::ProcessIdentity>,
    ) -> Result<()> {
        self.task_write(|tx|{
            let changed=db!(tx.execute(
                "UPDATE artifacts SET body=json_set(body,'$.armed',json(?2),'$.process',json(?3))
                 WHERE agent IS NULL AND json_valid(body) AND cleanup_state='removing' AND json_extract(body,'$.removal')=?1
                   AND json_extract(body,'$.armed')=?4 AND (?3='null' OR json_extract(body,'$.process') IS NULL)",
                params![op,encode_json(&armed)?,encode_json(&process)?,!armed || process.is_some()]));
            if changed!=1 {return Err(Error::new(ErrorCode::IdentityChanged,"Git sender custody changed"));}
            Ok(())
        })
    }

    pub(crate) fn begin_git_removal_tx(
        tx: &Connection,
        row: &GitResource,
        op: &str,
        boot: &str,
    ) -> Result<()> {
        // Cancellation can retain the former pause reason. Only a completed
        // cleanup for this Task's local archive can disprove that pause here.
        let archive_task = row.task.as_deref().filter(|_| {
            row.kind == "archive_ref"
                && row.reference.starts_with("refs/swarm/archive/")
                && row.branch.is_none()
                && row.remote.is_none()
                // A failed local ref CAS keeps its operation identity for readback.
                && row.removal.is_some() == row.boot.is_some()
                && !row.armed
                && row.process.is_none()
        });
        let changed = db!(tx.execute(
            &format!(
                "UPDATE artifacts SET body=json_set(body,'$.state','removing','$.removal',?4,
                        '$.boot',?5,'$.armed',json('false'),'$.process',NULL)
                 WHERE id IN (SELECT a.id {RELEASED_GIT} AND a.id=?1 AND a.cleanup_state=?2
                  AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.id=json_extract(a.body,'$.task')
                    AND t.held_reason='blocked:owner_stop'
                    AND NOT EXISTS (
                      SELECT 1 FROM integration_steps s
                      WHERE t.id=?6 AND t.status='cancelled' AND s.task_id=t.id
                        AND s.id=?9 AND s.id=json_extract(a.body,'$.op_id') AND s.gen=a.generation
                        AND s.kind='cleanup' AND s.state='done' AND s.outcome='ok'
                        AND s.sender_armed=0 AND s.sender_process IS NULL AND s.new_oid=?3
                        AND json_extract(s.input,'$.scope.attempt_id')=json_extract(a.body,'$.attempt')
                        AND json_extract(a.body,'$.kind')='archive_ref'
                        AND json_extract(a.body,'$.branch') IS NULL AND json_extract(a.body,'$.workspace') IS NULL
                        AND json_extract(a.body,'$.remote') IS NULL
                        AND json_extract(a.body,'$.reference')=?7 AND s.common_dir=?8
                        AND json_extract(a.body,'$.common')=s.common_dir
                        AND json_extract(a.body,'$.removal') IS ?10 AND json_extract(a.body,'$.boot') IS ?11
                        AND json_extract(a.body,'$.process') IS NULL
                        AND COALESCE(json_extract(a.body,'$.armed'),0)=0))
                  AND json_extract(a.body,'$.oid')=?3)"
            ),
            params![row.id, row.state, row.oid, op, boot, archive_task, row.reference, row.common,
                row.op_id, row.removal, row.boot]
        ));
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "Git resource owner changed",
            ));
        }
        Ok(())
    }

    pub(crate) fn settle_git_removal_when(
        &mut self,
        row: &GitResource,
        outcome: &GitRemovalOutcome,
        now: i64,
        still_current: impl FnOnce(&Connection) -> Result<bool>,
    ) -> Result<Option<Event>> {
        self.task_write(|tx| {
            if !still_current(tx)? {
                return Ok(None);
            }
            // Terminal states leave the released set, which only admits
            // planned/live/removing/retained. A terminal row drops its due
            // instant, wait and park marker with the same write.
            let terminal = match outcome {
                GitRemovalOutcome::Removed => Some("removed"),
                GitRemovalOutcome::Lost => Some("lost"),
                GitRemovalOutcome::Foreign => Some("foreign"),
                GitRemovalOutcome::Retained { .. } | GitRemovalOutcome::RegistrationMissing { .. } => None,
            };
            let changed = if let Some(state) = terminal {
                db!(tx.execute(
                    "UPDATE artifacts SET body=json_set(json_remove(body,'$.due_at','$.wait','$.parked','$.parked_project'),'$.state',?2)
                     WHERE agent IS NULL AND json_valid(body) AND id=?1 AND json_extract(body,'$.oid')=?3
                       AND (cleanup_state=?4 OR cleanup_state='removing')",
                    params![row.id, state, row.oid, row.state]
                ))
            } else {
                // A finished Task's retained ref never retries on a clock.
                // One origin sweep at boot or after a registration change
                // answers every retained ref of its project at once.
                let finished = is_finished_task_git_row(tx, row)?;
                let coerced;
                let (wait, parked, project) = match outcome {
                    GitRemovalOutcome::Retained { wait, .. } if finished => {
                        coerced = OwnerWait {
                            reason: wait.reason.clone(),
                            next_step: wait.next_step.clone(),
                            next_at_ms: None,
                            owner_action: wait.owner_action.clone(),
                        };
                        (&coerced, Some(GitParkReason::OriginSweep.as_str()), None)
                    }
                    GitRemovalOutcome::Retained { wait, parked } => {
                        (wait, parked.map(GitParkReason::as_str), None)
                    }
                    GitRemovalOutcome::RegistrationMissing { project, wait } => {
                        (wait, Some("publication_registration"), Some(project.as_str()))
                    }
                    _ => unreachable!("terminal outcomes settle above"),
                };
                db!(tx.execute(
                    "UPDATE artifacts SET body=json_set(body,'$.state',CASE
                        WHEN json_extract(body,'$.armed') THEN 'removing'
                        WHEN cleanup_state='planned' AND json_type(body,'$.branch')='object' THEN 'planned'
                        ELSE 'retained' END,'$.due_at',?3,'$.wait',json(?2),'$.parked',?4,'$.parked_project',?7)
                    WHERE agent IS NULL AND json_valid(body) AND id=?1 AND json_extract(body,'$.oid')=?5
                      AND (cleanup_state=?6 OR cleanup_state='removing')
                      AND (?7 IS NULL OR (
                        json_extract(body,'$.kind')='remote_branch' AND cleanup_state='retained'
                        AND json_extract(body,'$.remote') IS NULL
                        AND json_extract(body,'$.pr') IS NULL
                        AND json_extract(body,'$.removal') IS NULL
                        AND json_extract(body,'$.boot') IS NULL
                        AND COALESCE(json_extract(body,'$.armed'),0)=0
                        AND json_extract(body,'$.process') IS NULL
                        AND json_extract(body,'$.op_id')=?8
                        AND json_extract(body,'$.reference')=?9
                        AND json_extract(body,'$.task')=?10))",
                    params![row.id,encode_json(wait)?,wait.next_at_ms,parked,row.oid,row.state,project,row.op_id,row.reference,row.task]
                ))
            };
            if changed==0 {return Ok(None);}
            // One wait per creating operation, even for a whole reflog.
            let pending = retained_pending_tx(tx, &row.op_id)?;
            crate::coordination::sync_owner_wait_tx(tx,
                &format!("git:retention:{}",core::task_revision_digest(row.op_id.as_bytes())),
                retained_owner_wait(pending).as_ref(),now)?;
            terminal.map(|state| {
                let mut data=json!({"artifact_id":row.id,"op_id":row.op_id,"task_id":row.task,"state":state});
                // A lost pin is the visible signal of a vanished ref.
                if matches!(outcome, GitRemovalOutcome::Lost) {
                    data["reference"]=json!(row.reference);
                    data["oid"]=json!(row.oid);
                }
                crate::insert_daemon_event(tx,now,
                    if row.task.is_some() {"task.artifact_removed"} else {"artifact.removed"},"cleanup",None,None,data)
            }).transpose()
        })
    }

    /// Rearm the exact parked project on the same registration transaction.
    /// The origin sweep rows of every project re-arm too: one changed
    /// registration may restore the origin any of them reads.
    /// Run the original publication/custody verifier before any Git I/O.
    pub(crate) fn rearm_publication_registration_tx(
        tx: &Transaction<'_>,
        project: &str,
        now: i64,
    ) -> Result<bool> {
        let rearmed = db!(tx.execute(
            "UPDATE artifacts INDEXED BY artifacts_git_publication_registration
             SET body=json_remove(json_set(body,'$.due_at',?2),'$.parked','$.parked_project')
             WHERE agent IS NULL AND json_valid(body) AND json_extract(body,'$.kind')='remote_branch'
               AND cleanup_state='retained' AND json_extract(body,'$.parked')='publication_registration'
               AND json_extract(body,'$.parked_project')=?1",
            params![project, now],
        ));
        let swept = db!(tx.execute(
            "UPDATE artifacts SET body=json_remove(json_set(body,'$.due_at',?1),'$.parked')
             WHERE agent IS NULL AND json_valid(body)
               AND cleanup_state='retained' AND json_extract(body,'$.parked')='origin_sweep'",
            params![now],
        ));
        Ok(rearmed + swept > 0)
    }

    /// Re-arm parked rows whose deciding input just landed: an integration
    /// commit that recorded a new merged_oid re-arms that repository's
    /// merge-proof parks; a settings save, mode restore or boot re-arms
    /// every not-allowed park. The rows keep their Owner wait and go due.
    pub(crate) fn rearm_parked_git_resources_tx(
        tx: &Transaction<'_>,
        common: Option<&str>,
        parked: GitParkReason,
        now: i64,
    ) -> Result<usize> {
        Ok(db!(tx.execute(
            "UPDATE artifacts SET body=json_remove(json_set(body,'$.due_at',?3),'$.parked')
             WHERE agent IS NULL AND json_valid(body)
               AND cleanup_state IN ('planned','live','removing','retained')
               AND json_extract(body,'$.parked')=?2
               AND (?1 IS NULL OR COALESCE(json_extract(body,'$.common'),'')=?1)",
            params![common, parked.as_str(), now]
        )))
    }

    pub fn rearm_parked_git_resources(
        &mut self,
        common: Option<&str>,
        parked: GitParkReason,
        now: i64,
    ) -> Result<usize> {
        self.task_write(|tx| Self::rearm_parked_git_resources_tx(tx, common, parked, now))
    }
}

pub(crate) fn delete_agent_tree_artifacts_tx(tx: &Transaction<'_>, now: i64) -> Result<()> {
    // A deleted Agent cannot supply later process proofs. Keep its immutable
    // scope and the outstanding path even when automatic cleanup was disabled.
    let mut stmt = db!(tx.prepare(
        "UPDATE artifacts SET agent=NULL WHERE agent IN (SELECT id FROM deleted_agents)
         AND scratch IS NOT NULL AND cleanup_state <> 'removed' RETURNING body,scratch"
    ));
    let mut rows = db!(stmt.query([]));
    while let Some(row) = db!(rows.next()) {
        let body: String = db!(row.get(0));
        let owner: String = db!(row.get(1));
        let row = scratch::decode(
            &body,
            serde_json::from_str(&owner)
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid scratch owner"))?,
        )?;
        scratch::settle_tx(
            tx,
            &row,
            scratch::ScratchOutcome::Orphan("Owning Agent was deleted."),
            now,
        )?;
    }
    db!(tx.execute(
        "DELETE FROM artifacts WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    ));
    Ok(())
}

pub(crate) fn start_chat_directory_artifact_tx(
    tx: &Transaction<'_>,
    agent: i64,
) -> rusqlite::Result<usize> {
    tx.execute("UPDATE artifacts SET generation=1,body=json_set(body,'$.generation',1) WHERE agent=?1 AND generation=0 AND json_extract(body,'$.purpose')='Swarm chat directory'",[agent])
}

pub(crate) struct ChatDirectoryResume<'a> {
    pub(crate) generation: i64,
    pub(crate) agent: i64,
    pub(crate) old_generation: i64,
    pub(crate) workspace: &'a str,
    pub(crate) agent_id: &'a str,
}

pub(crate) fn resume_chat_directory_artifact_tx(
    tx: &Transaction<'_>,
    resume: ChatDirectoryResume<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE artifacts
             SET generation = ?1, body = json_set(body, '$.generation', ?1)
             WHERE agent = ?2 AND generation = ?3 AND path = ?4
               AND json_extract(body, '$.agent') = ?5
               AND json_extract(body, '$.generation') = ?3
               AND json_extract(body, '$.path') = ?4
               AND json_extract(body, '$.kind') = 'other'
               AND json_extract(body, '$.purpose') = 'Swarm chat directory'
               AND json_extract(body, '$.state') = 'registered'",
        params![
            resume.generation,
            resume.agent,
            resume.old_generation,
            resume.workspace,
            resume.agent_id
        ],
    )
}

pub(crate) struct WorkspaceArtifactTransfer<'a> {
    pub(crate) successor_agent: i64,
    pub(crate) successor_generation: i64,
    pub(crate) successor_id: &'a str,
    pub(crate) ancestry_json: &'a str,
    pub(crate) predecessor_agent: i64,
    pub(crate) path: &'a str,
}

pub(crate) fn transfer_workspace_artifacts_tx(
    tx: &Transaction<'_>,
    transfer: WorkspaceArtifactTransfer<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE artifacts SET agent=?1,generation=?2,
         body=json_set(body,'$.agent',?3,'$.generation',?2,'$.tree',json(?4))
         WHERE agent=?5 AND json_extract(body,'$.state')='registered'
           AND ((path=?6 AND json_extract(body,'$.kind')='worktree')
             OR (json_extract(body,'$.git.worktree')=?6 AND json_extract(body,'$.kind')='branch'))",
        params![
            transfer.successor_agent,
            transfer.successor_generation,
            transfer.successor_id,
            transfer.ancestry_json,
            transfer.predecessor_agent,
            transfer.path
        ],
    )
}

pub(crate) const REMOVED_ARTIFACT: &str = "json_extract(a.body, '$.state') = 'removed'";
pub(crate) const CLEANUP_PLAN_AGE: &str = "json_extract(p.body, '$.created_at') <= :plan_cutoff";

// SQLite cannot index the members of a JSON array. Keep a reverse index on
// the sole writer, transactionally including rollbacks and cross-page apply
// (which can replace the items). No change to durable plan bodies or replay.
const REBUILD_PLAN_REFS: &str = "
    DELETE FROM cleanup_refs;
    INSERT INTO cleanup_refs
        SELECT p.id,json_extract(i.value,'$.artifact.id')
        FROM main.cleanup_plans p, json_each(p.body,'$.items') i;";

const TOMBSTONES: &str = "SELECT a.id FROM artifacts a INDEXED BY artifacts_removed
    WHERE a.cleanup_state='removed' AND json_extract(a.body,'$.kind')<>'native_session'
      AND a.seq < (SELECT MAX(seq) FROM artifacts)";
const UNPINNED: &str = "NOT EXISTS (SELECT 1 FROM temp.cleanup_refs WHERE artifact=a.id)";

// Offline preview uses a hypothetical ledger without the plans due to expire.
pub(crate) fn artifact_tombstone_select(plans: &str) -> String {
    format!(
        "WITH refs AS MATERIALIZED (
                 SELECT DISTINCT json_extract(i.value, '$.artifact.id') AS id
                 FROM {plans} p, json_each(p.body, '$.items') i
             )
             SELECT a.id FROM artifacts a
                 WHERE a.seq < (SELECT MAX(seq) FROM artifacts)
                   AND {REMOVED_ARTIFACT}
                   AND json_extract(a.body, '$.kind') <> 'native_session'
                   AND NOT EXISTS (SELECT 1 FROM refs WHERE refs.id = a.id)
                 ORDER BY a.seq LIMIT :tombstone_limit"
    )
}

// A completed apply is still needed until the outer Agent deletion settles.
// Use an uncorrelated set so a retention pass reads the write ledger once.
// A pending deletion receipt is exactly an unsettled agent.delete write:
// inserts store settled_at NULL and settling stamps it alongside the result,
// so the exclusion seeks the writes_pending_effect partial index instead of
// scanning the ledger. The JSON predicate stays for exactness.
const UNBOUND_DELETE_PLAN: &str = "p.id NOT IN (
    SELECT COALESCE(json_extract(result,'$.__eliot_agent_delete.binding.cleanup.request.plan_id'),'')
    FROM writes WHERE settled_at IS NULL AND method='agent.delete'
      AND json_extract(result,'$.__eliot_agent_delete.state')='pending'
)";

pub(crate) fn settled_cleanup_plan_select() -> String {
    settled_plans("")
}

fn settled_plans(keys: &str) -> String {
    // CROSS JOIN keeps the small plans side outside: each plan probes its
    // receipt by primary key instead of scanning the whole writes ledger
    // once per pass. The same rows match; only the join order is fixed.
    // The PK bound seeks old ids first without reading young plan bodies;
    // the exact created_at predicate stays next to it.
    format!(
        "SELECT p.id FROM cleanup_plans p CROSS JOIN writes w ON w.id = p.apply_id
             WHERE {keys} p.id < :plan_cutoff_id AND w.method = 'cleanup.apply'
               AND {CLEANUP_PLAN_AGE} AND {UNBOUND_DELETE_PLAN}
               AND json_extract(w.result, '$.state') IS NOT 'running'
               AND json_type(w.result, '$.items') = 'array'
               AND NOT EXISTS (
                   SELECT 1 FROM json_each(w.result, '$.items') r
                   WHERE json_extract(r.value, '$.outcome') = 'unknown'
                     AND NOT EXISTS (
                         SELECT 1 FROM json_each(p.body, '$.items') i
                         LEFT JOIN artifacts a ON a.id = json_extract(i.value, '$.artifact.id')
                         WHERE json_extract(i.value, '$.artifact.id') = json_extract(r.value, '$.artifact_id')
                           AND json_extract(i.value, '$.artifact.kind') <> 'project_registration'
                           AND (
                               (json_type(r.value, '$.native_cascade') IS NOT 'array'
                                AND json_type(a.body, '$.reconciliation') = 'object'
                                AND json_extract(a.body, '$.state') IN ('registered','removed','released'))
                               OR (a.id IS NULL AND NOT EXISTS (
                                   SELECT 1 FROM agents g WHERE g.id =
                                       CAST(substr(json_extract(i.value, '$.artifact.agent'), 2) AS INTEGER)
                               ))
                           )
                     )
               )
             ORDER BY p.id LIMIT :plan_limit"
    )
}

pub(crate) fn stale_cleanup_plan_select() -> String {
    stale_plans("")
}

fn stale_plans(keys: &str) -> String {
    format!(
        "SELECT p.id FROM cleanup_plans p
        WHERE {keys} p.id < :plan_cutoff_id AND p.apply_id IS NULL AND {CLEANUP_PLAN_AGE} AND {UNBOUND_DELETE_PLAN}
        ORDER BY p.id LIMIT :plan_limit"
    )
}

pub(crate) fn cleanup_metadata_cutoff(now: i64) -> i64 {
    now.saturating_sub(RETRY_WINDOW_MS + RETRY_CLOCK_SKEW_MS + 1)
}

/// ULID-text upper bound for plan age: timestamp part of cutoff + 1 ms for
/// the generation skew verified on production (plan id time equals
/// body.created_at within 1 ms), randomness zeros. Rows older than the
/// cutoff sort below it; the exact created_at predicate stays next to it.
pub(crate) fn plan_cutoff_id(cutoff: i64) -> String {
    ulid::Ulid::from_parts(cutoff.saturating_add(1) as u64, 0).to_string()
}

/// The reader checks the partial index for work. Only the writer sees
/// current plan references, so a pinned prefix cannot hide later candidates.
pub(crate) enum CleanupPrune {
    Plans {
        cutoff: i64,
        settled: String,
        stale: String,
    },
    Tombstones,
}

impl CleanupPrune {
    pub(crate) fn prepare_plans(db: &Connection, now: i64, limit: i64) -> Result<Option<Self>> {
        let cutoff = cleanup_metadata_cutoff(now);
        let select = |sql: String| {
            db.query_row(
                &format!("SELECT json_group_array(id) FROM ({sql})"),
                named_params! {
                    ":plan_cutoff": cutoff,
                    ":plan_limit": (limit / 4).max(1),
                    ":plan_cutoff_id": plan_cutoff_id(cutoff),
                },
                |row| row.get::<_, String>(0),
            )
            .map_err(sql_error!())
        };
        let settled = select(settled_cleanup_plan_select())?;
        let stale = select(stale_cleanup_plan_select())?;
        Ok((settled != "[]" || stale != "[]").then_some(Self::Plans {
            cutoff,
            settled,
            stale,
        }))
    }

    pub(crate) fn prepare_tombstones(db: &Connection) -> Result<Option<Self>> {
        let any = db!(
            db.query_row(&format!("SELECT EXISTS({TOMBSTONES})"), [], |row| row
                .get::<_, bool>(0))
        );
        Ok(any.then_some(Self::Tombstones))
    }
}

impl Store {
    pub(crate) fn index_cleanup_plans(&mut self) -> Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        tx.execute_batch(
            "CREATE INDEX IF NOT EXISTS artifacts_removed ON artifacts(seq,id)
                WHERE cleanup_state='removed' AND json_extract(body,'$.kind')<>'native_session';
             CREATE TEMP TABLE cleanup_refs(plan TEXT, artifact TEXT);
             CREATE INDEX temp.cleanup_refs_plan ON cleanup_refs(plan);
             CREATE INDEX temp.cleanup_refs_artifact ON cleanup_refs(artifact);
             CREATE TEMP TRIGGER cleanup_refs_insert AFTER INSERT ON main.cleanup_plans BEGIN
                 INSERT INTO cleanup_refs SELECT NEW.id,json_extract(value,'$.artifact.id')
                     FROM json_each(NEW.body,'$.items');
             END;
             CREATE TEMP TRIGGER cleanup_refs_update AFTER UPDATE OF body ON main.cleanup_plans
             WHEN json_extract(OLD.body,'$.items') IS NOT json_extract(NEW.body,'$.items') BEGIN
                 DELETE FROM cleanup_refs WHERE plan=OLD.id;
                 INSERT INTO cleanup_refs SELECT NEW.id,json_extract(value,'$.artifact.id')
                     FROM json_each(NEW.body,'$.items');
             END;
             CREATE TEMP TRIGGER cleanup_refs_delete AFTER DELETE ON main.cleanup_plans BEGIN
                 DELETE FROM cleanup_refs WHERE plan=OLD.id;
             END;",
        )
        .map_err(sql_error!())?;
        tx.execute_batch(REBUILD_PLAN_REFS).map_err(sql_error!())?;
        commit_transaction(tx, &self.write_faulted)
    }

    pub(crate) fn prune_cleanup_metadata(
        &mut self,
        batch: CleanupPrune,
        limit: i64,
    ) -> Result<(i64, i64)> {
        // A reader cannot see TEMP pins. Avoid a write transaction if only
        // pinned rows remain. A positive hint never authorizes deletion.
        if matches!(batch, CleanupPrune::Tombstones)
            && !db!(self.connection.query_row(
                &format!("SELECT EXISTS({TOMBSTONES} AND {UNPINNED})"),
                [],
                |row| row.get::<_, bool>(0)
            ))
        {
            return Ok((0, 0));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let (plans, artifacts) = match batch {
            CleanupPrune::Plans {
                cutoff,
                settled,
                stale,
            } => {
                let delete = |ids: &str, select: fn(&str) -> String| -> Result<i64> {
                    if ids == "[]" {
                        return Ok(0);
                    }
                    let sql = select("p.id IN (SELECT value FROM json_each(:ids)) AND");
                    tx.execute(
                        &format!("DELETE FROM cleanup_plans WHERE id IN ({sql})"),
                        named_params! {
                            ":ids": ids,
                            ":plan_cutoff": cutoff,
                            ":plan_limit": (limit / 4).max(1),
                            ":plan_cutoff_id": plan_cutoff_id(cutoff),
                        },
                    )
                    .map(|n| n as i64)
                    .map_err(sql_error!())
                };
                (
                    delete(&settled, settled_plans)? + delete(&stale, stale_plans)?,
                    0,
                )
            }
            CleanupPrune::Tombstones => {
                // The connection-local index is built once at Store open
                // and maintained by the TEMP triggers above; the
                // pin check below stays inside this deleting transaction.
                let deleted = tx
                    .execute(
                        &format!(
                            "DELETE FROM artifacts WHERE id IN (
                            {TOMBSTONES} AND {UNPINNED} ORDER BY a.seq LIMIT ?1)"
                        ),
                        [limit],
                    )
                    .map_err(sql_error!())?;
                (0, deleted as i64)
            }
        };
        commit_transaction(tx, &self.write_faulted)?;
        Ok((plans, artifacts))
    }

    /// Retire exactly one empty plugin instance after the daemon has removed
    /// its directory. This leaves the normal artifact tombstone without
    /// creating a synthetic cleanup plan or receipt.
    pub fn settle_empty_plugin_instance_removal(&mut self, expected: &ArtifactView) -> Result<()> {
        self.ensure_writer_healthy()?;
        if expected.kind != ArtifactKind::Other
            || expected.purpose != SWARM_PLUGIN_INSTANCE_PURPOSE
            || expected.state != "registered"
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "artifact is not a registered plugin instance directory",
            ));
        }
        if !self.cleanup_agent_quiescent(expected)? {
            return Err(Error::new(
                ErrorCode::AgentNotQuiescent,
                "plugin instance generation is not terminal and quiescent",
            ));
        }

        let agent_num = parse_agent_id(&expected.agent)?;
        let mut retired = expected.clone();
        retired.state = "removed".to_owned();
        retired.path = format!("retired:{}", retired.id);
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let changed = tx
            .execute(
                "UPDATE artifacts SET body=?1,path=?2
                 WHERE id=?3 AND agent=?4 AND generation=?5 AND path=?6
                   AND json_extract(body,'$.id')=?3
                   AND json_extract(body,'$.agent')=?7
                   AND json_extract(body,'$.generation')=?5
                   AND json_extract(body,'$.path')=?6
                   AND json_extract(body,'$.identity')=?8
                   AND json_extract(body,'$.kind')='other'
                   AND json_extract(body,'$.purpose')=?9
                   AND json_extract(body,'$.state')='registered'",
                params![
                    encode_json(&retired)?,
                    retired.path,
                    expected.id,
                    agent_num,
                    expected.generation,
                    expected.path,
                    expected.agent,
                    expected.identity,
                    SWARM_PLUGIN_INSTANCE_PURPOSE
                ],
            )
            .map_err(sql_error!())?;
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "plugin instance artifact registration changed before settlement",
            ));
        }
        commit_transaction(tx, &self.write_faulted)
    }

    /// Reclassify an existing exact build registration without changing its
    /// owner, identity, expiry or plan binding.
    pub fn recognize_registered_cargo_target(
        &mut self,
        existing: &ArtifactView,
        discovered: &ArtifactView,
    ) -> Result<()> {
        if discovered.kind != ArtifactKind::Build
            || discovered.purpose != core::api::SWARM_CARGO_TARGET_ARTIFACT_PURPOSE
            || existing.kind != ArtifactKind::Build
            || existing.state != "registered"
            || existing.purpose == discovered.purpose
            || existing.agent != discovered.agent
            || existing.generation != discovered.generation
            || existing.path != discovered.path
            || existing.identity != discovered.identity
            || !self.contains_owned_cleanup_child(discovered)?
        {
            return Ok(());
        }
        self.ensure_writer_healthy()?;
        let mut updated = existing.clone();
        updated.purpose.clone_from(&discovered.purpose);
        let result = self
            .connection
            .execute(
                "UPDATE artifacts SET body=?1 WHERE id=?2 AND path=?3
                 AND json_extract(body,'$.state')='registered'
                 AND json_extract(body,'$.identity')=?4",
                params![
                    encode_json(&updated)?,
                    existing.id,
                    existing.path,
                    existing.identity
                ],
            )
            .map_err(sql_error!());
        self.fault_on_persistence_error(&result);
        result.map(|_| ())
    }

    /// Retain the native identity reported by the exact dispatched start.
    /// This records possible custody without admitting a native archive.
    pub fn record_startup_native_session(
        &mut self,
        command_id: &str,
        mut artifact: ArtifactView,
    ) -> Result<()> {
        let command = self
            .get_command(command_id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "artifact start command absent"))?;
        if !core::is_start_verb(&command.verb)
            || !matches!(
                command.state,
                CommandState::Dispatched | CommandState::Unknown
            )
            || command.target.as_deref() != Some(artifact.agent.as_str())
            || command.generation != Some(artifact.generation)
            || artifact.kind != ArtifactKind::NativeSession
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "artifact start binding changed",
            ));
        }
        artifact.purpose = STARTUP_NATIVE_SESSION_PURPOSE.to_owned();
        artifact.state = "unknown".to_owned();
        self.record_known_artifact(artifact)
    }

    /// Only use after this daemon exclusively created or proved the directory.
    pub fn record_created_artifact(&mut self, artifact: ArtifactView) -> Result<()> {
        self.record_known_artifact(artifact)
    }

    /// A positive exact registration skips duplicate automatic inventory work.
    /// Leave new, changed, and retired bindings to the normal writer path.
    pub fn automatic_inventory_registered(&self, expected: &ArtifactView) -> Result<bool> {
        Ok(self
            .known_artifact_path(&expected.path)?
            .is_some_and(|existing| same_automatic_inventory_custody(&existing, expected)))
    }

    /// Record the scope without rebinding a previously registered artifact.
    pub fn record_known_artifact(&mut self, mut artifact: ArtifactView) -> Result<()> {
        self.ensure_writer_healthy()?;
        let agent = self
            .get_agent(&artifact.agent)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "artifact Agent absent"))?;
        if artifact.generation > agent.generation
            || (agent.generation != artifact.generation
                && !self.contains_owned_cleanup_child(&artifact)?)
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "automatic artifact generation changed",
            ));
        }
        artifact.tree.clear();
        let mut current = Some(agent);
        for _ in 0..64 {
            let Some(row) = current else {
                break;
            };
            artifact.tree.push(format!("{}:{}", row.id, row.generation));
            current = row
                .parent
                .as_deref()
                .map(|p| self.get_agent(p))
                .transpose()?
                .flatten();
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if matches!(artifact.kind, ArtifactKind::Worktree | ArtifactKind::Branch)
            && let Some(git) = &artifact.git
            && let Some(workspace) = workspace::load_workspace_by_path(&tx, &git.worktree)?
            && workspace.agent != artifact.agent
        {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "worktree artifact custody changed",
            ));
        }
        let agent_num = parse_agent_id(&artifact.agent)?;
        let existing_id: Option<String> = tx
            .query_row(
                "SELECT body FROM artifacts WHERE id=?1",
                [&artifact.id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some(body) = existing_id {
            let existing: ArtifactView = serde_json::from_str(&body).map_err(|_| {
                Error::new(ErrorCode::SourceIntegrity, "invalid artifact custody row")
            })?;
            if !same_known_custody(&existing, &artifact) {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "daemon artifact custody ID collides with another binding",
                ));
            }
            return commit_transaction(tx, &self.write_faulted);
        }
        if artifact.kind == ArtifactKind::NativeSession
            && let Some(previous) = known_native_session_artifact(&tx, agent_num, &artifact.path)?
        {
            // Resuming the same native subject retains its old attempt fence.
            if previous.state == "registered"
                && (previous.generation < artifact.generation
                    || (previous.generation == artifact.generation && artifact.state == "unknown"))
            {
                artifact.id = previous.id;
                tx.execute(
                    "UPDATE artifacts SET generation=?1,body=?2 WHERE id=?3",
                    params![artifact.generation, encode_json(&artifact)?, artifact.id],
                )
                .map_err(sql_error!())?;
            }
            return commit_transaction(tx, &self.write_faulted);
        }
        if artifact.kind == ArtifactKind::NativeSession {
            let reference = artifact
                .path
                .strip_prefix(&format!("native:{}:", artifact.identity))
                .ok_or_else(native_cascade_custody_changed)?;
            require_native_cleanup_unreserved(&tx, &artifact.identity, reference)?;
        }
        let existing_path: Option<String> = tx
            .query_row(
                "SELECT body FROM artifacts WHERE path=?1",
                [&artifact.path],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some(body) = existing_path {
            let mut existing: ArtifactView = serde_json::from_str(&body).map_err(|_| {
                Error::new(ErrorCode::SourceIntegrity, "invalid artifact custody row")
            })?;
            if same_known_custody(&existing, &artifact) {
                return commit_transaction(tx, &self.write_faulted);
            }
            if let Some(workspace) = superseding_workspace(&tx, &existing, &artifact)? {
                artifact.id.clone_from(&existing.id);
                tx.execute(
                    "UPDATE artifacts SET generation=?1,body=?2 WHERE id=?3",
                    params![artifact.generation, encode_json(&artifact)?, artifact.id],
                )
                .map_err(sql_error!())?;
                crate::insert_daemon_event(
                    &tx,
                    workspace.updated_at,
                    "artifact.custody_rebound",
                    "cleanup",
                    Some(agent_num),
                    Some(artifact.generation),
                    json!({"artifact_id":artifact.id,"previous_generation":existing.generation,
                        "workspace_start_command":workspace.start_command_id}),
                )?;
                return commit_transaction(tx, &self.write_faulted);
            }
            if existing.kind == ArtifactKind::Branch
                && artifact.kind == ArtifactKind::Branch
                && existing.agent == artifact.agent
                && existing.generation == artifact.generation
                && existing.state == "registered"
            {
                // Keep the same branch row and sequence while its exact tip moves.
                existing.identity = artifact.identity;
                existing.tree = artifact.tree;
                existing.git = artifact.git;
                tx.execute(
                    "UPDATE artifacts SET body=?1 WHERE id=?2",
                    params![encode_json(&existing)?, existing.id],
                )
                .map_err(sql_error!())?;
                return commit_transaction(tx, &self.write_faulted);
            }
            return Err(Error::new(
                ErrorCode::Conflict,
                "daemon artifact custody path has another binding",
            ));
        }
        insert_artifact(&tx, agent_num, &artifact)?;
        commit_transaction(tx, &self.write_faulted)
    }

    /// Refresh the tip of the exact registered branch without rebinding
    /// its frozen custody or invalidating its inventory position.
    pub fn refresh_cleanup_branch_tip(&mut self, expected: &ArtifactView, tip: &str) -> Result<()> {
        self.ensure_writer_healthy()?;
        let current = self.known_artifact_path(&expected.path)?.filter(|current| {
            current.kind == ArtifactKind::Branch
                && current.state == "registered"
                && current.id == expected.id
                && current.agent == expected.agent
                && current.generation == expected.generation
                && current.git == expected.git
                && current.reconciliation.as_ref().map(|r| &r.id)
                    == expected.reconciliation.as_ref().map(|r| &r.id)
                && (current.identity == expected.identity || current.identity == tip)
        });
        let mut current = current.ok_or_else(|| {
            Error::new(
                ErrorCode::IdentityChanged,
                "branch registration changed during planning",
            )
        })?;
        if current.identity != tip {
            current.identity = tip.to_owned();
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            tx.execute(
                "UPDATE artifacts SET body=?1 WHERE id=?2",
                params![encode_json(&current)?, current.id],
            )
            .map_err(sql_error!())?;
            commit_transaction(tx, &self.write_faulted)?;
        }
        Ok(())
    }

    /// Called after the Router pins and validates the existing local directory.
    pub fn register_artifact(
        &mut self,
        principal: &str,
        request: &ArtifactRegisterRequest,
        path: &str,
        identity: &str,
        now: i64,
    ) -> Result<ArtifactView> {
        self.ensure_writer_healthy()?;
        request.validate()?;
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Invalid, "artifact cannot encode"))?;
        if let Some(value) =
            self.cleanup_replay(principal, &request.id, "artifact.register", &payload)?
        {
            return Ok(value);
        }
        validate_external_call_id(&self.connection, &request.id, now)?;
        if let Some(expires_at) = request.expires_at
            && (expires_at <= 0 || expires_at > now.saturating_add(MAX_ARTIFACT_TTL_MS))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "artifact expiry is out of range (must be positive and within 30 days)",
            ));
        }
        let Sender::Agent {
            num, generation, ..
        } = parse_sender(principal, "artifact")?
        else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "artifact registration requires an Agent",
            ));
        };
        let agent = self
            .get_agent(&format!("a{num}"))?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "artifact Agent is absent"))?;
        observer::require_controlled(&agent)?;
        if agent.generation != generation || agent.state.is_terminal() {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "artifact needs a current live Agent",
            ));
        }
        let root = self
            .agent_artifact_root(&agent.id, generation)?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "Agent has no Swarm-created artifact root",
                )
            })?;
        let normalized = |path: &str| {
            if cfg!(windows) {
                cleanup_path(&path.to_lowercase())
            } else {
                cleanup_path(path)
            }
        };
        let proposed = normalized(path);
        let owned = normalized(&root.path);
        if proposed == owned || !proposed.starts_with(&owned) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "artifact is outside the Agent generation's durable root",
            ));
        }
        let mut tree = Vec::new();
        let mut current = Some(agent.clone());
        while let Some(row) = current {
            if tree.len() >= 64 {
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    "artifact ancestry exceeds bound",
                ));
            }
            tree.push(format!("{}:{}", row.id, row.generation));
            current = row
                .parent
                .as_deref()
                .map(|id| self.get_agent(id))
                .transpose()?
                .flatten();
        }
        let artifact = ArtifactView {
            reconciliation: None,
            id: request.id.clone(),
            agent: agent.id,
            generation,
            project: agent.project,
            tree,
            path: path.to_owned(),
            kind: request.kind,
            purpose: request.purpose.clone(),
            identity: identity.to_owned(),
            created_at: now,
            expires_at: request.expires_at,
            state: "registered".to_owned(),
            git: None,
        };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        {
            let mut query = tx
                .prepare("SELECT path FROM artifacts WHERE id <> ?1")
                .map_err(sql_error!())?;
            let paths = query
                .query_map([&root.id], |r| r.get::<_, String>(0))
                .map_err(sql_error!())?;
            for existing in paths {
                let existing = normalized(&existing.map_err(sql_error!())?);
                if existing.starts_with(&proposed) || proposed.starts_with(&existing) {
                    return Err(Error::new(
                        ErrorCode::Conflict,
                        "artifact overlaps an existing ownership record",
                    ));
                }
            }
        }
        insert_artifact(&tx, num, &artifact)?;
        retain_write_tx(
            &tx,
            &request.id,
            principal,
            "artifact.register",
            &canonical::digest(&payload)?,
            &serde_json::to_value(&artifact)
                .map_err(|_| Error::new(ErrorCode::Invalid, "artifact cannot encode"))?,
            now,
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(artifact)
    }

    pub(super) fn settle_artifact_readback(
        &mut self,
        observed: &ArtifactView,
        id: &str,
        release: Option<&String>,
        absent: bool,
        owner_payload: Option<&Value>,
        now: i64,
    ) -> Result<ArtifactView> {
        let mut artifact = self.unknown_cleanup_artifact(&observed.id)?;
        if encode_json(&artifact)? != encode_json(observed)? {
            return Err(Error::new(
                ErrorCode::IdentityChanged,
                "artifact custody changed during readback",
            ));
        }
        if !self.artifact_reconciliation_quiescent(&artifact)? {
            return Err(Error::new(
                ErrorCode::AgentNotQuiescent,
                "artifact Agent custody is still active",
            ));
        }
        artifact.state = if release.is_some() {
            "released"
        } else if absent {
            "removed"
        } else {
            "registered"
        }
        .to_owned();
        artifact.reconciliation = Some(ArtifactReconciliation {
            id: id.to_owned(),
            owner_reason: release.cloned(),
        });
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let path = if absent {
            format!("retired:{}", artifact.id)
        } else {
            artifact.path.clone()
        };
        tx.execute(
            "UPDATE artifacts SET body=?1,path=?2 WHERE id=?3",
            params![encode_json(&artifact)?, path, artifact.id],
        )
        .map_err(sql_error!())?;
        if let Some(payload) = owner_payload {
            retain_write_tx(
                &tx,
                id,
                "owner",
                "artifact.reconcile",
                &canonical::digest(payload)?,
                &serde_json::to_value(&artifact)
                    .map_err(|_| Error::new(ErrorCode::Invalid, "artifact cannot encode"))?,
                now,
            )?;
        }
        commit_transaction(tx, &self.write_faulted)?;
        Ok(artifact)
    }

    pub(crate) fn retain_cleanup_plan_tx(
        tx: &Transaction<'_>,
        principal: &str,
        plan: &CleanupPlan,
        listing: Option<&str>,
    ) -> Result<()> {
        if plan.items.len() > MAX_CLEANUP_ITEMS
            || plan.items.iter().any(|item| {
                item.native_cascade
                    .as_ref()
                    .is_some_and(|c| c.len() >= MAX_CLEANUP_ITEMS)
            })
        {
            return Err(Error::new(ErrorCode::Invalid, "cleanup plan exceeds bound"));
        }
        let assignment_binding = project_assignment::coordination_binding(tx, principal)?;
        let mut body = serde_json::to_value(plan)
            .map_err(|_| Error::new(ErrorCode::Internal, "cleanup plan cannot encode"))?;
        if let Some(listing) = listing {
            body["listing"] = json!(listing);
        }
        tx.execute(
            "INSERT INTO cleanup_plans(id,principal,body,assignment_binding) VALUES (?1,?2,?3,?4)",
            params![
                plan.plan_id,
                principal,
                encode_json(&body)?,
                assignment_binding
            ],
        )
        .map_err(sql_error!())?;
        Ok(())
    }

    pub(crate) fn admit_cleanup_apply_tx(
        tx: &Transaction<'_>,
        principal: &str,
        request: &CleanupApplyRequest,
        plan: &CleanupPlan,
        selected_plan: Option<String>,
        now: i64,
        mode: CleanupAdmission,
    ) -> Result<CleanupApplyResponse> {
        let job = mode == CleanupAdmission::Job;
        let mut covered = HashSet::new();
        for root in plan.items.iter().filter(|item| {
            item.verdict == "safe"
                && request.selects(&item.artifact.id)
                && item.artifact.workspace_native_session()
        }) {
            for child in root
                .native_cascade
                .iter()
                .flatten()
                .filter_map(|c| c.artifact.as_ref())
            {
                if !request.selects(&child.id)
                    || child.expires_at.is_some_and(|expiry| expiry > now)
                    || !Self::cleanup_authorized_at(tx, principal, child)?
                {
                    return Err(Error::new(
                        ErrorCode::NativeDeleteRefused,
                        "select every authorized native descendant with its root",
                    ));
                }
                covered.insert(child.id.as_str());
            }
        }
        let attempted = |item: &CleanupCandidate| {
            item.verdict == "safe"
                && request.selects(&item.artifact.id)
                && !covered.contains(item.artifact.id.as_str())
        };
        let mut response = CleanupApplyResponse {
            id: job.then(|| request.id.clone()),
            state: job.then_some(CleanupJobState::Running),
            plan_id: plan.plan_id.clone(),
            bytes_reclaimed: 0,
            items: plan
                .items
                .iter()
                .map(|item| CleanupItemOutcome {
                    native_cascade: item.native_cascade.clone().filter(|_| attempted(item)),
                    native_effects: Vec::new(),
                    artifact_id: item.artifact.id.clone(),
                    detail: None,
                    outcome: if attempted(item) {
                        "unknown"
                    } else if item.verdict == "failed" {
                        "failed"
                    } else {
                        "skipped"
                    }
                    .to_owned(),
                    reason: Some(
                        if attempted(item) {
                            "attempt_reserved"
                        } else if covered.contains(item.artifact.id.as_str()) {
                            "native_cascade"
                        } else if item.verdict == "safe" {
                            "not_selected"
                        } else {
                            &item.reason
                        }
                        .to_owned(),
                    ),
                    bytes_reclaimed: 0,
                })
                .collect(),
        };
        let retained_binding: Option<String> = tx
            .query_row(
                "SELECT assignment_binding FROM cleanup_plans WHERE id=?1",
                [&request.plan_id],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if retained_binding != project_assignment::coordination_binding(tx, principal)? {
            return Err(Error::new(
                ErrorCode::StaleAssignment,
                "project assignment changed after cleanup planning",
            ));
        }
        let changed = tx
            .execute(
                "UPDATE cleanup_plans SET apply_id=?1,body=json_set(COALESCE(?3,body),'$.apply_request',json(?4))
                 WHERE id=?2 AND apply_id IS NULL AND principal=?5",
                params![request.id, request.plan_id, selected_plan, encode_json(request)?,principal],
            )
            .map_err(sql_error!())?;
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::BadState,
                "cleanup plan is already consumed; read the original apply id",
            ));
        }
        for (index, item) in plan.items.iter().enumerate() {
            if attempted(item)
                && let Err(error) = require_workspace_unreserved(
                    tx,
                    &item.artifact.path,
                    item.artifact.git.as_ref().map(|git| git.common.as_str()),
                )
            {
                if mode != CleanupAdmission::Automatic || error.code != ErrorCode::Busy {
                    return Err(error);
                }
                response.items[index].outcome = "skipped".to_owned();
                response.items[index].reason = Some(error.code.as_str().to_owned());
                continue;
            }
            // A project registration belongs to settings, not to an Agent, so
            // Agent deletion never supersedes it.
            if item.artifact.kind == ArtifactKind::ProjectRegistration {
                if attempted(item) {
                    if principal != "owner" {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            "project cleanup requires Owner",
                        ));
                    }
                    if prior_project_cleanup(tx, &request.id, &item.artifact)? {
                        response.items[index].outcome = "skipped".to_owned();
                        response.items[index].reason = Some("prior_cleanup_attempt".to_owned());
                    }
                }
                continue;
            }
            // Read ownership in the same transaction that reserves attempts. Agent
            // ids are never reused, so deletion supersedes even a snapshot retained
            // after the Agent was removed.
            let agent = parse_agent_id(&item.artifact.agent)?;
            let retained = load_agent_record(tx, agent)?.is_some();
            if !retained {
                response.items[index].outcome = "skipped".to_owned();
                response.items[index].reason = Some("superseded".to_owned());
                continue;
            }
            // Fence every attempted artifact across new plans and daemon restarts.
            if attempted(item) {
                if item.artifact.kind == ArtifactKind::Worktree
                    && let Some(preparation) = workspace::load_workspace(tx, agent)?
                    && cleanup_path(&preparation.worktree_path) == cleanup_path(&item.artifact.path)
                    && workspace::workspace_removal_fence_tx(tx, agent, &preparation)?.is_some()
                {
                    response.items[index].outcome = "skipped".to_owned();
                    response.items[index].reason = Some("prior_cleanup_attempt".to_owned());
                    continue;
                }
                let body: Option<String> = tx
                    .query_row(
                        "SELECT body FROM artifacts WHERE id=?1 AND agent=?2",
                        params![item.artifact.id, agent],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql_error!())?;
                let current: Option<ArtifactView> = body
                    .map(|body| {
                        serde_json::from_str(&body).map_err(|_| {
                            Error::new(ErrorCode::SourceIntegrity, "invalid artifact row")
                        })
                    })
                    .transpose()?;
                let mut expected = item.artifact.clone();
                if let Some(git) = expected.git.as_mut() {
                    // Worktree preflight adds this tip to the preview only.
                    git.planned_tip = None;
                }
                // A preview is only a proposal. Discovery can reclassify an
                // exact registered path without changing its id or identity.
                // Reserve only the classification and eligibility still in
                // the ledger, in this transaction.
                let Some(current) = current.filter(|a| {
                    (a.state == "registered"
                        || (principal == "owner"
                            && a.state == "ownership_root"
                            && item.artifact.state == "ownership_root"))
                        && a == &expected
                        && a.expires_at.is_none_or(|expiry| now >= expiry)
                }) else {
                    response.items[index].outcome = "skipped".to_owned();
                    response.items[index].reason = Some("prior_cleanup_attempt".to_owned());
                    continue;
                };
                if matches!(
                    current.kind,
                    ArtifactKind::Worktree
                        | ArtifactKind::Build
                        | ArtifactKind::DataDir
                        | ArtifactKind::Temp
                        | ArtifactKind::Other
                ) && cleanup_root_has_descendants(tx, &current)?
                {
                    response.items[index].outcome = "skipped".to_owned();
                    response.items[index].reason = Some("registered_descendants".to_owned());
                    continue;
                }
                if let Some(cascade) = &item.native_cascade {
                    let workspace = item.artifact.workspace_native_session();
                    if (!workspace && principal != "owner")
                        || item.artifact.kind != ArtifactKind::NativeSession
                    {
                        return Err(native_cascade_custody_changed());
                    }
                    for child in cascade {
                        if (!workspace && child.agent == item.artifact.agent)
                            || child.generation <= 0
                            || child.native_ref.is_empty()
                        {
                            return Err(native_cascade_custody_changed());
                        }
                        let Some(artifact) = &child.artifact else {
                            continue;
                        };
                        if artifact.kind != ArtifactKind::NativeSession
                            || !matches!(artifact.state.as_str(), "registered" | "removed")
                            || artifact.agent != child.agent
                            || artifact.generation != child.generation
                            || artifact.identity != item.artifact.identity
                            || artifact.purpose != item.artifact.purpose
                            || artifact.path
                                != format!("native:{}:{}", item.artifact.identity, child.native_ref)
                        {
                            return Err(native_cascade_custody_changed());
                        }
                        let after = if child.already_removed() {
                            "removed"
                        } else {
                            "unknown"
                        };
                        transition_native_cascade_artifact(tx, artifact, &artifact.state, after)?;
                    }
                }
                if item.artifact.kind != ArtifactKind::Worktree {
                    let mut artifact = item.artifact.clone();
                    artifact.state = "unknown".to_owned();
                    tx.execute(
                        "UPDATE artifacts SET body=?1 WHERE id=?2",
                        params![encode_json(&artifact)?, artifact.id],
                    )
                    .map_err(sql_error!())?;
                }
            }
        }
        retain_write_tx(
            tx,
            &request.id,
            principal,
            "cleanup.apply",
            &canonical::digest_serializable(request)?,
            &serde_json::to_value(&response)
                .map_err(|_| Error::new(ErrorCode::Invalid, "cleanup response cannot encode"))?,
            now,
        )?;
        Ok(response)
    }

    pub(super) fn settle_cleanup_item_tx(
        tx: &Transaction<'_>,
        principal: &str,
        request: &CleanupApplyRequest,
        response: &CleanupApplyResponse,
        artifact: &ArtifactView,
        outcome: &CleanupItemOutcome,
    ) -> Result<()> {
        update_cleanup_receipt(tx, principal, request, response)?;
        if artifact.kind == ArtifactKind::Branch && outcome.outcome != "unknown" {
            // Release both follow-ups with the local receipt. Their authority
            // survives pruning of the original branch tombstone.
            db!(tx.execute("UPDATE artifacts SET body=json_set(body,'$.state',
                    CASE WHEN json_extract(body,'$.preserve') THEN 'removed' ELSE ?3 END,'$.due_at',0)
                WHERE agent IS NULL AND cleanup_state='planned' AND json_extract(body,'$.branch.id')=?1
                  AND json_extract(body,'$.op_id')=?2",
                params![artifact.id, request.id, if outcome.outcome=="removed" {"live"} else {"removed"}]));
        }
        if artifact.kind != ArtifactKind::Worktree || outcome.outcome == "removed" {
            let mut updated = artifact.clone();
            updated.state = match outcome.outcome.as_str() {
                "removed" => "removed",
                // The receipt covers the whole cascade. This row covers only
                // its exact root, which can disappear before any child does.
                _ if native_root_absent(artifact, outcome) => "removed",
                "skipped" | "failed" if artifact.state == "ownership_root" => "ownership_root",
                "skipped" | "failed" => "registered",
                _ => "unknown",
            }
            .to_owned();
            tx.execute(
                "UPDATE artifacts SET body=?1,path=?3 WHERE id=?2",
                params![
                    encode_json(&updated)?,
                    artifact.id,
                    if outcome.outcome == "removed" && artifact.kind != ArtifactKind::NativeSession
                    {
                        format!("retired:{}", artifact.id)
                    } else {
                        artifact.path.clone()
                    }
                ],
            )
            .map_err(sql_error!())?;
        }
        if artifact.kind == ArtifactKind::Worktree && outcome.outcome == "removed" {
            let git = artifact.git.as_ref().ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "worktree Git binding absent")
            })?;
            // The workspace row is keyed by agent; its target generation
            // advances past the artifact's creation-time fence on resume,
            // restart-resume and switch, so the live row is found by
            // agent and path, not by the stale fence generation.
            let current: Option<(String, String)> = tx
                .query_row(
                    "SELECT phase, outcome FROM workspaces WHERE agent=?1 AND worktree_path=?2",
                    params![parse_agent_id(&artifact.agent)?, artifact.path],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .map_err(sql_error!())?;
            let settled = current.is_some_and(|(phase, outcome)| {
                phase == "removed"
                    && serde_json::from_str::<Value>(&outcome)
                        .ok()
                        .is_some_and(|value| {
                            value
                                .get("result")
                                .and_then(|result| result.get("branch"))
                                .and_then(Value::as_str)
                                == Some(git.branch.as_str())
                                && value
                                    .get("result")
                                    .and_then(|result| result.get("branch_retained"))
                                    .and_then(Value::as_bool)
                                    == Some(true)
                        })
            });
            if !settled {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "worktree removal has not settled in its workspace row",
                ));
            }
        }
        Ok(())
    }
}

pub(super) fn transition_native_cascade_artifact(
    tx: &Transaction<'_>,
    expected: &ArtifactView,
    before: &str,
    after: &str,
) -> Result<()> {
    let (current, row) = native_cascade_binding(tx, expected)?;
    let mut bound = expected.clone();
    bound.state = before.to_owned();
    if row != bound {
        return Err(native_cascade_custody_changed());
    }
    bound.state = after.to_owned();
    if tx
        .execute(
            "UPDATE artifacts SET body=?1 WHERE id=?2 AND body=?3",
            params![encode_json(&bound)?, expected.id, current],
        )
        .map_err(sql_error!())?
        != 1
    {
        return Err(native_cascade_custody_changed());
    }
    Ok(())
}

fn same_automatic_inventory_custody(existing: &ArtifactView, expected: &ArtifactView) -> bool {
    matches!(
        existing.kind,
        ArtifactKind::NativeSession | ArtifactKind::Build
    ) && existing.state == "registered"
        && expected.state == "registered"
        && existing.project == expected.project
        && same_known_custody(existing, expected)
}

#[cfg(test)]
#[test]
fn automatic_inventory_skip_requires_same_registered_custody() {
    let existing = ArtifactView {
        reconciliation: None,
        id: "original".to_owned(),
        agent: "a1".to_owned(),
        generation: 1,
        project: "project".to_owned(),
        tree: vec!["a1:1".to_owned()],
        path: "native:test-scope:session".to_owned(),
        kind: ArtifactKind::NativeSession,
        purpose: "test-harness".to_owned(),
        identity: "test-scope".to_owned(),
        created_at: 1,
        expires_at: None,
        state: "registered".to_owned(),
        git: None,
    };
    let candidate = ArtifactView {
        id: "rediscovered".to_owned(),
        created_at: 2,
        tree: Vec::new(),
        ..existing.clone()
    };
    assert!(same_automatic_inventory_custody(&existing, &candidate));

    let changes: [fn(&mut ArtifactView); 7] = [
        |row| row.agent = "a2".to_owned(),
        |row| row.generation += 1,
        |row| row.project = "other".to_owned(),
        |row| row.path = "native:test-scope:other".to_owned(),
        |row| row.state = "unknown".to_owned(),
        |row| row.purpose = "other".to_owned(),
        |row| row.identity = "other".to_owned(),
    ];
    for change in changes {
        let mut other = candidate.clone();
        change(&mut other);
        assert!(!same_automatic_inventory_custody(&existing, &other));
        assert!(!same_automatic_inventory_custody(&other, &candidate));
    }
    let build = ArtifactView {
        kind: ArtifactKind::Build,
        path: "fixture/target".to_owned(),
        purpose: core::api::SWARM_CARGO_TARGET_ARTIFACT_PURPOSE.to_owned(),
        ..existing
    };
    let discovered = ArtifactView {
        purpose: "frozen CARGO_TARGET_DIR".to_owned(),
        ..build.clone()
    };
    assert!(same_automatic_inventory_custody(&build, &discovered));
    let replaced = ArtifactView {
        identity: "replacement directory".to_owned(),
        ..discovered.clone()
    };
    assert!(!same_automatic_inventory_custody(&build, &replaced));
    let retired = ArtifactView {
        state: "removed".to_owned(),
        ..build.clone()
    };
    assert!(!same_automatic_inventory_custody(&retired, &discovered));
}

fn same_known_custody(existing: &ArtifactView, artifact: &ArtifactView) -> bool {
    existing.agent == artifact.agent
        && existing.generation == artifact.generation
        && existing.path == artifact.path
        && existing.kind == artifact.kind
        && (existing.purpose == artifact.purpose
            || (existing.purpose == core::api::SWARM_CARGO_TARGET_ARTIFACT_PURPOSE
                && artifact.kind == ArtifactKind::Build
                && matches!(
                    artifact.purpose.as_str(),
                    "frozen CARGO_TARGET_DIR" | "frozen profile scratch"
                )))
        && existing.identity == artifact.identity
}

fn superseding_workspace(
    tx: &Transaction<'_>,
    existing: &ArtifactView,
    artifact: &ArtifactView,
) -> Result<Option<core::WorkspacePreparation>> {
    if !matches!(artifact.kind, ArtifactKind::Worktree | ArtifactKind::Branch)
        || existing.kind != artifact.kind
        || existing.agent != artifact.agent
        || existing.generation >= artifact.generation
        || existing.state != "registered"
        || artifact.state != "registered"
        || existing.purpose != artifact.purpose
        || (artifact.kind == ArtifactKind::Worktree && existing.identity != artifact.identity)
    {
        return Ok(None);
    }
    let (Some(previous), Some(current)) = (&existing.git, &artifact.git) else {
        return Ok(None);
    };
    if cleanup_path(&previous.worktree) != cleanup_path(&current.worktree)
        || cleanup_path(&previous.repo) != cleanup_path(&current.repo)
        || cleanup_path(&previous.common) != cleanup_path(&current.common)
        || previous.branch != current.branch
        || cleanup_path(&previous.admin) != cleanup_path(&current.admin)
        || previous.admin_identity != current.admin_identity
    {
        return Ok(None);
    }
    let Some(workspace) = workspace::load_workspace_by_path(tx, &current.worktree)? else {
        return Ok(None);
    };
    if workspace.agent != artifact.agent
        || workspace.target_generation != artifact.generation
        || !matches!(
            workspace.phase,
            core::WorkspacePhase::Ready | core::WorkspacePhase::Failed
        )
        || cleanup_path(&workspace.repo_path) != cleanup_path(&current.repo)
        || cleanup_path(&workspace.repo_common_dir) != cleanup_path(&current.common)
        || workspace.requested_branch != current.branch
    {
        return Ok(None);
    }
    let agent_num = parse_agent_id(&artifact.agent)?;
    let mut prior = workspace.clone();
    prior.target_generation = existing.generation;
    prior.outcome = None;
    if workspace::workspace_removal_fence_tx(tx, agent_num, &workspace)?.is_some()
        || workspace::workspace_removal_fence_tx(tx, agent_num, &prior)?.is_some()
    {
        return Ok(None);
    }
    Ok(Some(workspace))
}

impl Store {
    /// Watch through Removing so a refused removal restoring Ready does not
    /// look like a newly registered checkout.
    pub fn worktree_controller_keys(&self) -> Result<Vec<(String, String)>> {
        self.ensure_committed_reads()?;
        let mut stmt = db!(self.connection.prepare_cached(
            "SELECT 'a'||agent, worktree_path FROM workspaces
             WHERE agent IS NOT NULL AND phase IN ('ready','unknown','removing')"
        ));
        let keys = db!(stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?))));
        Ok(db!(keys.collect::<rusqlite::Result<_>>()))
    }

    /// Hints never authorize removal. Require the ledger row for the live
    /// workspace and let the ordinary command recheck its generation.
    pub fn worktree_for_observation(&self, agent: &str) -> Result<Option<ArtifactView>> {
        self.ensure_committed_reads()?;
        let mut stmt = db!(self.connection.prepare_cached(
            "SELECT a.body FROM artifacts a JOIN workspaces w ON w.agent=a.agent AND w.worktree_path=a.path
             WHERE a.agent=?1 AND a.cleanup_rank=1 AND a.cleanup_state IN ('registered','unknown')
               AND w.phase IN ('ready','unknown')"
        ));
        let body = db!(stmt
            .query_row([parse_agent_id(agent)?], |r| r.get::<_, String>(0))
            .optional());
        body.as_deref().map(decode_typed_json).transpose()
    }
}
