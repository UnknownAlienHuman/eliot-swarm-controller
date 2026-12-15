//! Workspace bindings, artifact lookups and quiescence checks.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorktreeScratchBinding {
    Creation(String),
    Registration {
        artifact: Box<ArtifactView>,
        ready_at_ms: i64,
    },
}

/// Registered branch rows that decoded, plus the count fenced out. One
/// corrupt ledger row must not fail the whole branch listing.
#[derive(Clone, Debug)]
pub struct RegisteredBranches {
    pub rows: Vec<ArtifactView>,
    pub unusable: usize,
}

impl Store {
    /// Return only the durable identity captured by the exact workspace
    /// creation custody. A directory found at the path is never its own proof.
    pub fn worktree_cache_identity(
        &self,
        scope: &core::ExecutionScope,
        path: &str,
    ) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let identity = match scope {
            core::ExecutionScope::AgentGeneration {
                agent_id,
                generation,
            } => {
                let Some(workspace) = self.get_workspace(agent_id)? else {
                    return Ok(None);
                };
                let Some(agent) = self.get_agent(agent_id)? else {
                    return Ok(None);
                };
                if workspace.target_generation != *generation
                    || workspace.worktree_path != path
                    || agent.generation != *generation
                {
                    return Ok(None);
                }
                let Some(artifact) = self.known_artifact_path(path)? else {
                    return Ok(None);
                };
                if artifact.kind != ArtifactKind::Worktree
                    || artifact.state != "registered"
                    || artifact.agent != *agent_id
                    || artifact.generation != *generation
                {
                    return Ok(None);
                }
                let outcome = workspace.outcome.as_ref();
                let retained = outcome
                    .and_then(|value| value.get("worktree_identity"))
                    .and_then(Value::as_str);
                if let Some(retained) = retained {
                    Some(retained.to_owned())
                } else if agent.state.is_terminal()
                    && outcome.is_some_and(|value| value["reuse"].as_bool() == Some(true))
                {
                    self.resumed_worktree_creation_identity(&workspace, &artifact.identity)?
                } else {
                    None
                }
            }
            core::ExecutionScope::TaskAttempt {
                task_id,
                r#gen,
                attempt_id,
            } => self.task_workspace_cache_identity(task_id, *r#gen, attempt_id, path)?,
        };
        Ok(identity.filter(|identity| !identity.trim().is_empty()))
    }

    /// Legacy checkout registration can authorize only frozen-profile scratch.
    /// The daemon must prove the recorded directories against held Windows handles.
    pub fn worktree_scratch_binding(
        &self,
        workspace: &core::WorkspacePreparation,
    ) -> Result<Option<WorktreeScratchBinding>> {
        if workspace.phase != core::WorkspacePhase::Ready
            || !self.agent_cache_workspace_quiescent(workspace)?
        {
            return Ok(None);
        }
        let scope = core::ExecutionScope::AgentGeneration {
            agent_id: workspace.agent.clone(),
            generation: workspace.target_generation,
        };
        if let Some(identity) = self.worktree_cache_identity(&scope, &workspace.worktree_path)? {
            return Ok(Some(WorktreeScratchBinding::Creation(identity)));
        }
        let Some(artifact) = self.known_artifact_path(&workspace.worktree_path)? else {
            return Ok(None);
        };
        if artifact.kind != ArtifactKind::Worktree
            || artifact.state != "registered"
            || artifact.agent != workspace.agent
            || artifact.generation != workspace.target_generation
            || artifact.purpose != "Swarm managed worktree"
            || !self.cleanup_artifact_matches_registration(&artifact)?
            || artifact.git.as_ref().is_none_or(|git| {
                cleanup_path(&git.worktree) != cleanup_path(&workspace.worktree_path)
                    || cleanup_path(&git.repo) != cleanup_path(&workspace.repo_path)
                    || cleanup_path(&git.common) != cleanup_path(&workspace.repo_common_dir)
                    || git.branch != workspace.requested_branch
            })
        {
            return Ok(None);
        }
        Ok(Some(WorktreeScratchBinding::Registration {
            artifact: Box::new(artifact),
            ready_at_ms: workspace.updated_at,
        }))
    }

    /// Older Resume rows can have dropped the creation witness. Only the
    /// registered checkout and its original, verified Git creation can supply it.
    fn resumed_worktree_creation_identity(
        &self,
        workspace: &core::WorkspacePreparation,
        registered_file_id: &str,
    ) -> Result<Option<String>> {
        let recorded: Option<String> = self
            .connection
            .query_row(
                "SELECT json_extract(data,'$.outcome.result.worktree_identity')
             FROM events WHERE agent=?1 AND generation < ?2 AND source='daemon'
               AND kind IN ('workspace.ready','workspace.setup_ready')
               AND json_extract(data,'$.outcome.stage')='creation'
               AND json_extract(data,'$.outcome.reuse')=0
               AND json_extract(data,'$.outcome.native_git_write_dispatched')=1
               AND json_extract(data,'$.outcome.result.state')='verified'
               AND json_extract(data,'$.outcome.result.worktree_path')=?3
               AND json_extract(data,'$.outcome.result.repo_path')=?4
               AND json_extract(data,'$.outcome.result.repo_common_dir')=?5
               AND json_extract(data,'$.outcome.result.branch')=?6
             ORDER BY seq DESC LIMIT 1",
                params![
                    parse_agent_id(&workspace.agent)?,
                    workspace.target_generation,
                    workspace.worktree_path,
                    workspace.repo_path,
                    workspace.repo_common_dir,
                    workspace.requested_branch
                ],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map_err(sql_error!())?
            .flatten();
        Ok(recorded.filter(|identity| {
            identity
                .rsplit_once(':')
                .is_some_and(|(file_id, _)| file_id == registered_file_id)
        }))
    }

    /// Whether the exact current managed workspace of a terminal ordinary
    /// Agent has no remaining runtime or assignment custody. Historical turns
    /// alone do not retain the cache once all possible writers are settled.
    pub fn agent_cache_workspace_quiescent(
        &self,
        preparation: &core::WorkspacePreparation,
    ) -> Result<bool> {
        Ok(self.agent_cache_workspace_hold(preparation)?.is_none())
    }

    /// The first failed custody check for the cache cleanup gate.
    pub fn agent_cache_workspace_hold(
        &self,
        preparation: &core::WorkspacePreparation,
    ) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let Some(workspace) = self.get_workspace(&preparation.agent)? else {
            return Ok(Some("workspace_binding_unverified".to_owned()));
        };
        let agent_num = parse_agent_id(&preparation.agent)?;
        let Some(agent) = crate::load_agent_record(&self.connection, agent_num)? else {
            return Ok(Some("workspace_binding_unverified".to_owned()));
        };
        if workspace != *preparation
            || workspace.target_generation != agent.generation
            || !matches!(
                workspace.phase,
                core::WorkspacePhase::Ready | core::WorkspacePhase::Failed
            )
            || !matches!(agent.state.as_str(), "stopped" | "failed" | "lost")
            || agent.observe_only
        {
            return Ok(Some("workspace_binding_unverified".to_owned()));
        }
        if agent.active_turn.is_some() {
            return Ok(Some("active_turn".to_owned()));
        }
        let held: Option<String> = self.connection.query_row(
            "SELECT CASE
                 WHEN EXISTS(SELECT 1 FROM processes INDEXED BY processes_live_owner WHERE
                           (owner GLOB 'agent:a'||?1||'#*' OR owner GLOB 'workspace:a'||?1||'#*')
                           AND state IN ('running','unknown')) THEN 'unproven_process'
                 WHEN EXISTS(SELECT 1 FROM source_state WHERE agent=?1 AND state='open'
                           AND source NOT IN ('daemon','os','git','workspace_process')) THEN 'open_source'
                 WHEN EXISTS(SELECT 1 FROM commands WHERE target=?1 AND state IN ('accepted','queued','dispatched','unknown'))
                     THEN 'unresolved_command'
                 WHEN EXISTS(SELECT 1 FROM turns WHERE agent=?1 AND state='running') THEN 'active_turn'
                 WHEN EXISTS(SELECT 1 FROM goal_markers WHERE agent=?1 AND state IN ('running','unknown'))
                     THEN 'unsettled_goal'
                 WHEN ?2 IS NOT NULL THEN 'capacity_held' END",
            params![agent_num, agent.capacity_generation],
            |row| row.get(0),
        ).map_err(sql_error!())?;
        if held.is_some() {
            return Ok(held);
        }
        if workspace::assignment_overlaps_workspace(&self.connection, &workspace.worktree_path)? {
            return Ok(Some("overlapping_assignment".to_owned()));
        }
        Ok(workspace::workspace_has_writers(
            &self.connection,
            Some(&preparation.agent),
            &workspace.worktree_path,
            workspace::workspace_paths_overlap,
        )?
        .then(|| "overlapping_writer".to_owned()))
    }

    /// Workspace helpers have a separate process owner from the Agent Runtime.
    pub fn workspace_start_temp_quiescent(&self, agent: &str, generation: i64) -> Result<bool> {
        self.ensure_committed_reads()?;
        if self.get_workspace(agent)?.is_some_and(|workspace| {
            workspace.target_generation == generation
                && !matches!(
                    workspace.phase,
                    core::WorkspacePhase::Ready
                        | core::WorkspacePhase::Failed
                        | core::WorkspacePhase::Removed
                )
        }) {
            return Ok(false);
        }
        self.connection.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM processes WHERE owner = ?1 AND state IN ('running','unknown'))",
            [format!("workspace:{agent}#{generation}")],
            |row| row.get(0),
        ).map_err(sql_error!())
    }

    /// Identifies the narrow case where a retained unknown turn from an older
    /// generation is the only historical cleanup gate for a terminal worktree.
    pub fn cleanup_has_retained_unknown_turn(&self, artifact: &ArtifactView) -> Result<bool> {
        self.ensure_committed_reads()?;
        if artifact.kind != ArtifactKind::Worktree {
            return Ok(false);
        }
        let Some(agent) = self.get_agent(&artifact.agent)? else {
            return Ok(false);
        };
        let Some(workspace) = self.get_workspace(&artifact.agent)? else {
            return Ok(false);
        };
        if !cleanup_terminal(agent.state)
            || workspace.worktree_path != artifact.path
            || !self.agent_cache_workspace_quiescent(&workspace)?
        {
            return Ok(false);
        }
        let agent_num = parse_agent_id(&agent.id)?;
        let current_unknown: bool = self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM turns WHERE agent=?1 AND generation=?2 AND state='unknown')",
            params![agent_num, agent.generation], |row| row.get(0),
        ).map_err(sql_error!())?;
        let older_unknown: bool = self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM turns WHERE agent=?1 AND generation<?2 AND state='unknown')",
            params![agent_num, agent.generation], |row| row.get(0),
        ).map_err(sql_error!())?;
        Ok(older_unknown && !current_unknown)
    }

    /// Artifact rows of a stopped daemon's Store, read without a writer.
    pub fn list_artifacts_readonly(db_path: &Path) -> Result<Vec<ArtifactView>> {
        let Some(connection) = open_stopped_store_table(db_path, "artifacts")? else {
            return Ok(Vec::new());
        };
        let mut statement = connection
            .prepare("SELECT body FROM artifacts WHERE agent IS NOT NULL")
            .map_err(sql_error!())?;
        let bodies = statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        bodies
            .iter()
            .map(|body| {
                serde_json::from_str(body)
                    .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid artifact"))
            })
            .collect()
    }

    pub fn known_artifact_path(&self, path: &str) -> Result<Option<ArtifactView>> {
        let body: Option<String> = self
            .connection
            .query_row(
                "SELECT body FROM artifacts WHERE path=?1 AND agent IS NOT NULL",
                [path],
                |r| r.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        body.map(|s| {
            serde_json::from_str(&s)
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid artifact"))
        })
        .transpose()
    }

    /// Whether a dispatched or unresolved stop still targets this exact
    /// generation. The actor epilogue waits for progress only while this fence
    /// remains open.
    pub fn generation_has_open_stop(&self, agent: &str, generation: i64) -> Result<bool> {
        self.ensure_committed_reads()?;
        let agent_num = parse_agent_id(agent)?;
        let (dispatched, unknown) = crate::open_stops_tx(&self.connection, agent_num, generation)?;
        Ok(dispatched || unknown)
    }

    /// Internal, non-deletable custody row committed before the native Agent
    /// receives its new directory. Legacy paths are never adopted as roots.
    pub fn agent_artifact_root(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<ArtifactView>> {
        let body: Option<String> = self.connection.query_row(
            "SELECT body FROM artifacts WHERE agent=?1 AND generation=?2 AND json_extract(body,'$.state')='ownership_root'",
            params![parse_agent_id(agent)?, generation], |row| row.get(0),
        ).optional().map_err(sql_error!())?;
        body.map(|body| {
            serde_json::from_str(&body)
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid artifact root"))
        })
        .transpose()
    }

    pub fn cleanup_root_has_descendants(&self, root: &ArtifactView) -> Result<bool> {
        self.ensure_committed_reads()?;
        cleanup_root_has_descendants(&self.connection, root)
    }

    pub fn artifact_workspace_exclusive(&self, workspace: &str) -> Result<bool> {
        let count: i64 = self
            .connection
            .query_row(
                "SELECT COUNT(*) FROM agents WHERE workspace=?1",
                [workspace],
                |r| r.get(0),
            )
            .map_err(sql_error!())?;
        Ok(count == 1)
    }
    /// Page past generations independently of the current Agent's reservation.
    pub fn cleanup_owned_roots_page(&self, after: i64) -> Result<Vec<(i64, ArtifactView)>> {
        const PAGE: i64 = 64;
        self.ensure_committed_reads()?;
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT ar.seq,ar.body FROM artifacts ar JOIN agents a ON a.id=ar.agent
             WHERE ar.seq>?1 AND (ar.generation<a.generation OR (a.capacity_generation IS NULL
               AND (a.state IN ('stopped','failed') OR (a.archived=1 AND a.state IN ('idle','lost')))))
               AND json_extract(ar.body,'$.state')='ownership_root'
               AND json_extract(ar.body,'$.purpose')='Swarm artifact root'
             ORDER BY ar.seq LIMIT ?2",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after, PAGE], |r| {
                Ok((r.get(0)?, r.get::<_, String>(1)?))
            })
            .map_err(sql_error!())?;
        rows.map(|row| {
            let (seq, body) = row.map_err(sql_error!())?;
            Ok((
                seq,
                serde_json::from_str(&body).map_err(|_| {
                    Error::new(ErrorCode::SourceIntegrity, "invalid owned artifact root")
                })?,
            ))
        })
        .collect()
    }

    pub(super) fn contains_owned_cleanup_child(&self, artifact: &ArtifactView) -> Result<bool> {
        if !artifact.is_owned_cleanup_child() {
            return Ok(false);
        }
        let Some(root) = self.agent_artifact_root(&artifact.agent, artifact.generation)? else {
            return Ok(false);
        };
        let root = cleanup_path(&root.path);
        let path = cleanup_path(&artifact.path);
        Ok(path != root && path.starts_with(&root))
    }

    pub fn artifact_registered_here(&self, artifact: &ArtifactView) -> Result<bool> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM artifacts a JOIN custody_binding b ON b.singleton=1
                     WHERE a.id=?1 AND a.agent=?2 AND a.generation=?3 AND a.path=?4
                       AND json_extract(a.body, '$.identity')=?5
                       AND a.custody_namespace=b.namespace
                 )",
                params![
                    artifact.id,
                    parse_agent_id(&artifact.agent)?,
                    artifact.generation,
                    artifact.path,
                    artifact.identity,
                ],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Fence a late read-only observation against the exact retained artifact.
    pub fn cleanup_artifact_matches_registration(&self, artifact: &ArtifactView) -> Result<bool> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM artifacts
                     WHERE id=?1 AND agent=?2 AND generation=?3 AND path=?4
                       AND json_extract(body, '$.identity')=?5
                       AND json_extract(body, '$.state')='registered'
                 )",
                params![
                    artifact.id,
                    parse_agent_id(&artifact.agent)?,
                    artifact.generation,
                    artifact.path,
                    artifact.identity,
                ],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Registered branch rows for one agent generation, including the
    /// retained git binding used to re-resolve the live tip after the
    /// worktree is gone. Rows that cannot be read or decoded are fenced out
    /// and counted in `unusable` instead of failing the listing.
    pub fn registered_branches(
        &self,
        agent_id: &str,
        generation: i64,
    ) -> Result<RegisteredBranches> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT body FROM artifacts WHERE agent=?1 AND generation=?2 AND json_extract(body,'$.kind')='branch' AND json_extract(body,'$.state')='registered'",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![parse_agent_id(agent_id)?, generation], |row| {
                row.get::<_, String>(0)
            })
            .map_err(sql_error!())?;
        let mut out = Vec::new();
        let mut unusable = 0;
        for body in rows {
            let Ok(body) = body.map_err(sql_error!()) else {
                unusable += 1;
                continue;
            };
            match serde_json::from_str(&body) {
                Ok(artifact) => out.push(artifact),
                Err(_) => unusable += 1,
            }
        }
        Ok(RegisteredBranches {
            rows: out,
            unusable,
        })
    }

    /// A missing checkout can still belong to a current workspace, or to a
    /// terminal Agent with unsettled activity. An Agent belongs to the
    /// registration only through its execution project: the registration ID,
    /// or, for a legacy label that names no registration, the registration's
    /// exact checkout under the platform's checkout-key rule. Agents of another
    /// registration never count, even when their workspace lies under this
    /// checkout. The Store holds the complete fleet here, including rows
    /// outside an inventory page.
    pub fn project_in_use(&self, id: &str, path: &str) -> Result<bool> {
        let pending = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM commands WHERE principal=?1
             AND state IN ('accepted','queued','dispatched','unknown'))",
                [format!("project:{id}")],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?;
        if pending {
            return Ok(true);
        }
        let checkout = cleanup_path(path);
        let mut query = self
            .connection
            .prepare(
                "SELECT a.project FROM agents a
              WHERE a.state NOT IN ('stopped','failed')
                 OR EXISTS(SELECT 1 FROM source_state s WHERE s.agent=a.id
                            AND s.state='open' AND s.source NOT IN ('daemon','os','git','workspace_process'))
                 OR EXISTS(SELECT 1 FROM commands c WHERE c.target=a.id
                            AND c.state IN ('accepted','queued','dispatched','unknown'))
                 OR EXISTS(SELECT 1 FROM processes p WHERE p.state!='exited'
                            AND p.owner IN ('agent:a'||a.id||'#'||a.generation,
                                            'workspace:a'||a.id||'#'||a.generation))",
            )
            .map_err(sql_error!())?;
        let mut registered = self
            .connection
            .prepare("SELECT EXISTS(SELECT 1 FROM project_registrations WHERE id=?1)")
            .map_err(sql_error!())?;
        let mut rows = query.query([]).map_err(sql_error!())?;
        while let Some(row) = rows.next().map_err(sql_error!())? {
            let project: String = row.get(0).map_err(sql_error!())?;
            if project == id {
                return Ok(true);
            }
            if cleanup_path(&project) != checkout {
                continue;
            }
            let names_registration: bool = registered
                .query_row([&project], |row| row.get(0))
                .map_err(sql_error!())?;
            if !names_registration {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Retirement planning gate for one artifact: quiescence first, then
    /// the bound-worktree blocker. `None` means planning may proceed to
    /// preflight; `Some(reason)` keeps the row with that reason and
    /// reserves no attempt, so a borrowed worktree is never fenced
    /// `unknown` across a restart. Retirement planning must consult this
    /// before any preflight; the apply-time recheck stays as the second
    /// gate.
    pub fn retirement_plan_gate(&self, artifact: &ArtifactView) -> Result<Option<ErrorCode>> {
        if artifact.state == "unknown" {
            return Ok(Some(ErrorCode::OwnerReviewRequired));
        }
        if !self.cleanup_agent_quiescent(artifact)? {
            return Ok(Some(ErrorCode::AgentNotQuiescent));
        }
        self.cleanup_worktree_blocker(artifact)
    }

    fn cleanup_worktree_blocker(&self, artifact: &ArtifactView) -> Result<Option<ErrorCode>> {
        self.ensure_committed_reads()?;
        if artifact.kind != ArtifactKind::Worktree {
            return Ok(None);
        }
        if project_assignment::workspace_path_bound(&self.connection, &artifact.path)? {
            return Ok(Some(ErrorCode::AssignmentBound));
        }
        if workspace::workspace_has_borrowers(
            &self.connection,
            Some(&artifact.agent),
            &artifact.path,
        )? {
            return Ok(Some(ErrorCode::WorkspaceBorrowed));
        }
        Ok(None)
    }

    /// Scratch lives inside the generation root. Reader files live inside the
    /// plugin instance. Neither directory follows a resumed chat or workspace.
    pub fn generation_directory(artifact: &ArtifactView) -> bool {
        match artifact.kind {
            ArtifactKind::Build | ArtifactKind::Temp => true,
            ArtifactKind::Other => matches!(
                artifact.purpose.as_str(),
                "Swarm plugin instance directory" | "Swarm artifact root"
            ),
            _ => false,
        }
    }

    fn retired_generation_artifact(agent: &Agent, artifact: &ArtifactView) -> bool {
        artifact.generation < agent.generation && Self::generation_directory(artifact)
    }

    /// Age a retired generation from its own last closure, never from activity
    /// on the successor. Eligibility still requires the separate custody proof.
    pub fn cleanup_retired_generation_at(
        &self,
        agent: &Agent,
        artifact: &ArtifactView,
    ) -> Result<Option<i64>> {
        if !Self::retired_generation_artifact(agent, artifact) {
            return Ok(None);
        }
        let ended_at: Option<i64> = self.connection.query_row(
            "SELECT MAX(ts) FROM (
                SELECT updated_at AS ts FROM source_state WHERE agent=?1 AND generation=?2 AND state='closed'
                UNION ALL SELECT proven_at FROM owned_exits WHERE agent=?1 AND generation=?2
                UNION ALL SELECT ts FROM events WHERE agent=?1 AND generation=?2 AND kind='capacity.released'
             )",
            params![parse_agent_id(&agent.id)?, artifact.generation], |row| row.get(0),
        ).map_err(sql_error!())?;
        ended_at.map(Some).ok_or_else(|| {
            Error::new(
                ErrorCode::CustodyUnproven,
                "generation has no closure record",
            )
        })
    }

    pub fn cleanup_agent_quiescent(&self, artifact: &ArtifactView) -> Result<bool> {
        Ok(self.cleanup_agent_hold(artifact)?.is_none())
    }

    pub fn cleanup_agent_hold(&self, artifact: &ArtifactView) -> Result<Option<String>> {
        if artifact.kind == ArtifactKind::DataDir
            && artifact.purpose == core::api::SWARM_RETIRED_OPENCODE_STORE_PURPOSE
        {
            let agent = match self.retired_native_store_anchor(&artifact.agent) {
                Ok(agent) => agent,
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "agent_not_quiescent" | "native_scope_unverified" | "not_found"
                    ) =>
                {
                    return Ok(Some(error.code.as_str().to_owned()));
                }
                Err(error) => return Err(error),
            };
            return Ok((agent.generation != artifact.generation
                || agent.project != artifact.project
                || artifact.state != "registered"
                || !self.artifact_registered_here(artifact)?)
            .then(|| "native_scope_unverified".to_owned()));
        }
        let agent_num = parse_agent_id(&artifact.agent)?;
        let Some(record) = crate::load_agent_record(&self.connection, agent_num)? else {
            return Ok(Some("agent_missing".to_owned()));
        };
        let capacity_generation = record.capacity_generation;
        let agent = crate::decode_agent(record)?;
        if Self::retired_generation_artifact(&agent, artifact) {
            if !self.has_retired_runtime_custody(&agent.id, artifact.generation)? {
                return Ok(Some("custody_unproven".to_owned()));
            }
            if !self.workspace_start_temp_quiescent(&agent.id, artifact.generation)? {
                return Ok(Some("workspace_process_active".to_owned()));
            }
            return Ok(
                open_task_attempt_holds_path(&self.connection, &artifact.path)?
                    .then(|| "open_task_attempt".to_owned()),
            );
        }
        if (artifact.kind == ArtifactKind::Worktree || artifact.purpose == "Swarm chat directory")
            && workspace_has_unknown_native_session(&self.connection, &agent, &artifact.path)?
        {
            return Ok(Some("native_session_unknown".to_owned()));
        }
        let owned_child = self.contains_owned_cleanup_child(artifact)?;
        let archived_idle_cargo = owned_child
            && agent.archived
            && agent.state == AgentState::Idle
            && artifact.kind == ArtifactKind::Build;
        // Resume and switch rebind the workspace while its artifact keeps
        // the creation generation. The live workspace row owns that path.
        let workspace_bound = artifact.kind == ArtifactKind::Worktree
            && workspace::load_workspace_by_path(&self.connection, &artifact.path)?.is_some_and(
                |workspace| {
                    workspace.agent == artifact.agent
                        && workspace.target_generation == agent.generation
                        && matches!(
                            workspace.phase,
                            core::WorkspacePhase::Ready | core::WorkspacePhase::Failed
                        )
                },
            );
        // Ended trees quiesce for cleanup without archive; the residue rule
        // below replaces unknown/dispatched gating with queued-input, live
        // process, and open-attempt checks. Live agents keep the strict rule.
        let ended_tree = agent.state.is_terminal();
        if artifact.generation > agent.generation
            || (agent.generation != artifact.generation
                && !owned_child
                && !workspace_bound
                && !self.native_history_matches(&agent, artifact)?)
        {
            return Ok(Some("stale_generation".to_owned()));
        }
        if !ended_tree && !archived_idle_cargo {
            return Ok(Some("agent_not_terminal".to_owned()));
        }
        if owned_child {
            let hold: Option<String> = self.connection.query_row(
                "SELECT CASE
                   WHEN ?2 IS NOT NULL THEN 'capacity_held'
                   WHEN EXISTS(SELECT 1 FROM processes INDEXED BY processes_live_owner
                      WHERE state IN ('running','unknown') AND
                      (owner GLOB 'agent:a'||?1||'#*' OR owner GLOB 'workspace:a'||?1||'#*'))
                      THEN 'unproven_process'
                   WHEN EXISTS(SELECT 1 FROM goal_markers WHERE agent=?1 AND state IN ('running','unknown'))
                      THEN 'unsettled_goal' END",
                params![agent_num, capacity_generation], |row| row.get(0),
            ).map_err(sql_error!())?;
            if hold.is_some() {
                return Ok(hold);
            }
            if has_unknown_gate(&self.connection, agent_num)? {
                return Ok(Some("unknown_gate".to_owned()));
            }
        }
        if artifact.purpose == "Swarm chat directory" {
            let Some(workspace) = agent.workspace.as_deref() else {
                return Ok(Some("workspace_missing".to_owned()));
            };
            if !agent.chat || !self.artifact_workspace_exclusive(workspace)? {
                return Ok(Some("workspace_not_exclusive".to_owned()));
            }
        }
        if !ended_tree {
            // Only archived idle Cargo reaches here, after the all-generation process check.
            return self.connection.query_row(
                "SELECT CASE WHEN EXISTS(SELECT 1 FROM source_state WHERE agent=?1 AND state='open'
                     AND source NOT IN ('daemon','os','git','workspace_process')) THEN 'open_source'
                 WHEN EXISTS(SELECT 1 FROM commands WHERE target=?1
                     AND state IN ('accepted','queued','dispatched','unknown')
                     AND NOT (?2 AND state='unknown' AND (verb IN ('launch','stop') OR (verb='send' AND probe=1))))
                     THEN 'unresolved_command' END",
                params![agent_num, agent.is_automatic_provider_probe()], |row| row.get(0),
            ).map_err(sql_error!());
        }
        // Dispatched and unknown residue on an ended tree stays in the ledger for audit.
        let hold: Option<String> = self.connection.query_row(
            "SELECT CASE WHEN EXISTS(SELECT 1 FROM commands WHERE target=?1
                 AND (generation>=?2 OR generation IS NULL) AND state IN ('accepted','queued')) THEN 'queued_input'
             WHEN EXISTS(SELECT 1 FROM processes WHERE owner IN (?3,?4) AND state='running')
                 THEN 'process_custody_live' END",
            params![agent_num, agent.generation, format!("agent:{}#{}", agent.id, agent.generation),
                    format!("workspace:{}#{}", agent.id, agent.generation)], |row| row.get(0),
        ).map_err(sql_error!())?;
        if hold.is_some() {
            return Ok(hold);
        }
        Ok(
            open_task_attempt_holds_path(&self.connection, &artifact.path)?
                .then(|| "open_task_attempt".to_owned()),
        )
    }

    /// An offline writable stand must also have settled its internal custody.
    /// Workspace phases are checked by the caller against stand-owned paths.
    pub fn stand_has_unsettled_cleanup_work(&self) -> Result<bool> {
        let unsettled = self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM processes WHERE state IN ('running','unknown'))
              OR EXISTS(SELECT 1 FROM agents WHERE capacity_generation IS NOT NULL)
              OR EXISTS(SELECT 1 FROM source_state WHERE state='open'
                       AND source NOT IN ('daemon','os','git','workspace_process'))
              OR EXISTS(SELECT 1 FROM commands WHERE state IN ('accepted','queued','dispatched','unknown'))
              OR EXISTS(SELECT 1 FROM turns WHERE state IN ('running','unknown'))
              OR EXISTS(SELECT 1 FROM goal_markers)
              OR EXISTS(SELECT 1 FROM artifacts WHERE json_extract(body,'$.state')='unknown')",
            [], |r|r.get(0),
        ).map_err(sql_error!())?;
        if unsettled {
            return Ok(true);
        }

        // Read Workspace and native custody together. A private stand may
        // be removed only after the Attempt is stopped, its native
        // work has a settled readback, and no Task runtime intent remains in
        // flight. Older Stores without Task execution tables have no such rows.
        let task_tables: Vec<bool> = [
            "task_attempts",
            "task_attempt_custody",
            "task_runtime_intents",
        ]
        .into_iter()
        .map(|table| {
            self.connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                    [table],
                    |row| row.get(0),
                )
                .map_err(sql_error!())
        })
        .collect::<Result<_>>()?;
        if task_tables.iter().any(|exists| *exists) && task_tables.iter().any(|exists| !*exists) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task Attempt custody schema is incomplete",
            ));
        }
        if task_tables.iter().all(|exists| *exists) {
            return self
                .connection
                .query_row(
                    "SELECT EXISTS(
                       SELECT 1 FROM task_attempts a
                       LEFT JOIN task_custody_with_workspace c
                         ON c.task_id=a.task_id AND c.gen=a.gen AND c.attempt_id=a.attempt_id
                       WHERE a.status <> 'stopped'
                          OR a.native_work='unknown'
                          OR (a.native_work='observed' AND c.stop_proof_json IS NULL)
                          OR c.workspace_state IN ('reserved','unknown')
                          OR (c.workspace_state='ready' AND c.workspace_ready=0)
                          OR (c.workspace_process_json IS NOT NULL AND c.workspace_ready=0)
                          OR EXISTS(
                             SELECT 1 FROM task_runtime_intents i
                             WHERE i.task_id=a.task_id AND i.gen=a.gen AND i.attempt_id=a.attempt_id
                               AND i.state IN ('planned','sending','unknown'))
                    )
                      OR EXISTS(SELECT 1 FROM task_runtime_intents
                                WHERE state IN ('planned','sending','unknown'))
                      OR EXISTS(
                         SELECT 1 FROM task_custody_with_workspace c
                         LEFT JOIN task_attempts a
                           ON a.task_id=c.task_id AND a.gen=c.gen AND a.attempt_id=c.attempt_id
                         WHERE a.task_id IS NULL
                            OR c.workspace_state IN ('reserved','unknown')
                            OR (c.workspace_state='ready'
                                AND (c.workspace_ready=0 OR c.workspace_json IS NULL))
                            OR (c.workspace_process_json IS NOT NULL AND c.workspace_ready=0)
                      )",
                    [],
                    |row| row.get(0),
                )
                .map_err(sql_error!());
        }
        Ok(false)
    }
}

pub(super) fn cleanup_root_has_descendants(
    connection: &Connection,
    root: &ArtifactView,
) -> Result<bool> {
    let normalized_root = cleanup_path(&root.path);
    let mut statement = connection
        .prepare(
            "SELECT path FROM artifacts WHERE agent=?1 AND generation=?2 AND id<>?3
               AND json_extract(body,'$.state') IN ('registered','ownership_root','unknown')",
        )
        .map_err(sql_error!())?;
    let mut rows = statement
        .query(params![
            parse_agent_id(&root.agent)?,
            root.generation,
            root.id
        ])
        .map_err(sql_error!())?;
    while let Some(row) = rows.next().map_err(sql_error!())? {
        let path: String = row.get(0).map_err(sql_error!())?;
        if cleanup_path(&path).starts_with(&normalized_root) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn cleanup_path(path: &str) -> std::path::PathBuf {
    #[cfg(windows)]
    {
        let path = path.replace('\\', "/");
        let path = path.strip_prefix("//?/").unwrap_or(&path);
        std::path::PathBuf::from(path.to_ascii_lowercase())
    }
    #[cfg(not(windows))]
    std::path::PathBuf::from(path)
}

pub(super) fn cleanup_terminal(state: AgentState) -> bool {
    matches!(state, AgentState::Stopped | AgentState::Failed)
}

/// True when an open Task Attempt holds workspace custody on `path`. Task
/// attempts never reference Swarm agent rows, so ended-tree cleanup checks
/// the custody registry by path instead of by agent. Stores without Task
/// execution tables hold no such attempt.
fn open_task_attempt_holds_path(connection: &Connection, path: &str) -> Result<bool> {
    let (present, legacy): (bool, bool) = db!(connection.query_row(
        "SELECT count(*)=2,
                EXISTS(SELECT 1 FROM pragma_table_info('task_attempt_custody') WHERE name='workspace_json')
         FROM sqlite_schema WHERE type='table' AND name IN ('task_attempts','task_attempt_custody')",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ));
    if !present {
        return Ok(false);
    }
    // Offline cleanup can still read pre-migration custody. Otherwise scan
    // only the live path index. Probing every custody row or materializing
    // the Workspace JSON view per artifact dominates the writer hold.
    let sql = if legacy {
        "SELECT json_extract(c.workspace_json,'$.worktree_path')
         FROM task_attempts a JOIN task_attempt_custody c USING(task_id,gen,attempt_id)
         WHERE a.status <> 'stopped' AND c.workspace_state NOT IN ('not_reserved','removed')
           AND json_extract(c.workspace_json,'$.worktree_path') IS NOT NULL"
    } else {
        "SELECT worktree_path FROM workspaces INDEXED BY workspaces_live_path WHERE phase<>'removed'"
    };
    let wanted = cleanup_path(path);
    let mut statement = db!(connection.prepare_cached(sql));
    let rows = db!(statement.query_map([], |row| row.get::<_, String>(0)));
    for row in rows {
        let candidate = db!(row);
        // Compare in Rust first: distinct SQLite keys can name the same
        // Windows path. Keep the scan open for the exact custody lookup.
        if cleanup_path(&candidate) != wanted {
            continue;
        }
        if legacy
            || db!(connection.query_row(
                "SELECT EXISTS(
                 SELECT 1 FROM workspaces w
                 JOIN task_attempt_custody c ON c.workspace_id=w.id
                    AND c.attempt_id=substr(w.id,length('task:')+1)
                 JOIN task_attempts a USING(task_id,gen,attempt_id)
                 WHERE w.worktree_path=?1 AND w.phase<>'removed' AND w.agent IS NULL
                   AND a.status<>'stopped')",
                [candidate],
                |row| row.get::<_, bool>(0),
            ))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn require_no_cleanup_attempt(connection: &Connection, agent: &Agent) -> Result<()> {
    let pending: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM artifacts WHERE agent=?1 AND
             ((json_extract(body,'$.state')='unknown' AND (generation=?2
                OR (json_extract(body,'$.kind')='build' AND json_extract(body,'$.purpose')=?3)
                OR (json_extract(body,'$.kind')='data_dir' AND json_extract(body,'$.purpose')=?4)))
               OR (generation=?2 AND json_extract(body,'$.kind')='native_session'
                   AND json_extract(body,'$.state')='removed')))",
            params![
                parse_agent_id(&agent.id)?,
                agent.generation,
                core::api::SWARM_CARGO_TARGET_ARTIFACT_PURPOSE,
                core::api::SWARM_STAND_ARTIFACT_PURPOSE
            ],
            |r| r.get(0),
        )
        .map_err(sql_error!())?;
    if pending {
        return Err(Error::new(
            ErrorCode::BadState,
            "Agent has a cleanup attempt or removed native session",
        ));
    }
    Ok(())
}
