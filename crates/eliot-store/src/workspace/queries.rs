use super::*;

impl TaskWorkspaceCustody {
    /// Project the retained start and phase for Git and offline stand cleanup.
    pub fn git_preparation(&self) -> Result<WorkspacePreparation> {
        let input = self.preparation.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "Task Workspace preparation is missing",
            )
        })?;
        let phase = match (self.state.as_str(), self.ready) {
            ("reserved", false) => WorkspacePhase::Creating,
            ("ready", true) => WorkspacePhase::Ready,
            ("removed", _) => WorkspacePhase::Removed,
            ("unknown", _) | ("reserved", true) | ("ready", false) => WorkspacePhase::Unknown,
            _ => {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task Attempt workspace state is invalid",
                ));
            }
        };
        Ok(input
            .clone()
            .bind(self.scope.execution_scope(), &self.scope.op_id, phase, 0))
    }
}

pub(super) const WORKSPACE_COLUMNS: &str =
    "agent, target_generation, start_command_id, project, repo_path,
    repo_common_dir, requested_branch, base_ref, base_oid, worktree_path, frozen_setup,
    phase, setup_index, outcome, updated_at";

pub(super) fn workspace_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<WorkspacePreparation> {
    let frozen_setup: Vec<core::WorkspaceSetup> = serde_json::from_str(&row.get::<_, String>(10)?)
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                10,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?;
    let phase = parse_enum(&row.get::<_, String>(11)?, "workspace phase").map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(11, rusqlite::types::Type::Text, Box::new(error))
    })?;
    let outcome = row
        .get::<_, Option<String>>(13)?
        .map(|value| serde_json::from_str(&value))
        .transpose()
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                13,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?;
    let setup_index = usize::try_from(row.get::<_, i64>(12)?).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            12,
            rusqlite::types::Type::Integer,
            Box::new(error),
        )
    })?;
    if setup_index > frozen_setup.len() {
        return Err(rusqlite::Error::FromSqlConversionFailure(
            12,
            rusqlite::types::Type::Integer,
            Box::new(Error::new(
                ErrorCode::Invalid,
                "stored setup index exceeds the frozen setup length",
            )),
        ));
    }
    Ok(WorkspacePreparation {
        agent: format_agent_id(row.get(0)?),
        target_generation: row.get(1)?,
        start_command_id: row.get(2)?,
        project: row.get(3)?,
        repo_path: row.get(4)?,
        repo_common_dir: row.get(5)?,
        requested_branch: row.get(6)?,
        base_ref: row.get(7)?,
        base_oid: row.get(8)?,
        worktree_path: row.get(9)?,
        frozen_setup,
        phase,
        setup_index,
        outcome,
        updated_at: row.get(14)?,
    })
}

pub(crate) fn load_workspace(
    connection: &Connection,
    agent: i64,
) -> Result<Option<WorkspacePreparation>> {
    connection
        .prepare_cached(&format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspaces WHERE agent = ?1"
        ))
        .map_err(sql_error!())?
        .query_row([agent], workspace_from_row)
        .optional()
        .map_err(sql_error!())
}

pub(crate) fn load_workspace_by_path(
    connection: &Connection,
    path: &str,
) -> Result<Option<WorkspacePreparation>> {
    connection
        .prepare_cached(&format!(
            "SELECT {WORKSPACE_COLUMNS} FROM workspaces WHERE agent IS NOT NULL AND worktree_path = ?1"
        ))
        .map_err(sql_error!())?
        .query_row([path], workspace_from_row)
        .optional()
        .map_err(sql_error!())
}

pub(crate) fn workspace_cancel_requested(workspace: &WorkspacePreparation) -> bool {
    workspace.marker().cancel_requested == Some(true)
}

impl Store {
    pub fn get_workspace(&self, agent: &str) -> Result<Option<WorkspacePreparation>> {
        load_workspace(&self.connection, parse_agent_id(agent)?)
    }

    pub fn child_worktree_branch(&self, agent: &str, generation: i64) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT w.requested_branch FROM workspaces w JOIN agents a ON a.id = w.agent
                 WHERE w.agent = ?1 AND w.target_generation = ?2 AND a.parent IS NOT NULL
                   AND w.phase IN ('ready', 'removing', 'removed')",
                params![parse_agent_id(agent)?, generation],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
    }

    pub fn get_workspace_by_path(&self, path: &str) -> Result<Option<WorkspacePreparation>> {
        require_nonempty(path, "managed workspace path")?;
        load_workspace_by_path(&self.connection, path)
    }

    /// Physical cleanup must wait for every containing workspace's Git source to drain.
    pub fn has_open_git_sources_within(&self, worktree_path: &str) -> Result<bool> {
        Self::has_open_git_sources_within_on(&self.connection, worktree_path)
    }

    pub(crate) fn has_open_git_sources_within_on(
        conn: &Connection,
        worktree_path: &str,
    ) -> Result<bool> {
        require_absolute_workspace_path(worktree_path)?;
        // Walk the (agent, generation, source) key so non-Git sources
        // are rejected before reading their batch and replay payloads.
        let mut statement = conn
            .prepare(
                "SELECT COALESCE(
                 (SELECT json_extract(e.data, '$.workspace') FROM events e
                  WHERE e.agent = s.agent AND e.generation = s.generation
                    AND e.kind = 'source.opened' AND json_extract(e.data, '$.source') = 'git'
                  ORDER BY e.seq DESC LIMIT 1), a.workspace)
             FROM source_state s LEFT JOIN agents a ON a.id = s.agent
             WHERE s.source = 'git' AND s.state = 'open'
             ORDER BY s.agent, s.generation",
            )
            .map_err(sql_error!())?;
        let paths = statement
            .query_map([], |row| row.get::<_, Option<String>>(0))
            .map_err(sql_error!())?;
        for path in paths {
            let path = path
                .map_err(sql_error!())?
                .filter(|path| !path.trim().is_empty())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "open Git source has no retained workspace identity",
                    )
                })?;
            if managed_path_contains(worktree_path, &path) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// follow the page (`workspace.list`).
    pub fn list_managed_workspaces(
        &self,
        after_agent: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<WorkspacePreparation>, usize, bool)> {
        validate_limit(limit)?;
        let after = after_agent.map(parse_agent_id).transpose()?.unwrap_or(0);
        let total: i64 = self
            .connection
            .query_row(
                "SELECT COUNT(*) FROM workspaces WHERE agent IS NOT NULL AND phase <> 'removed'",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let mut statement = self
            .connection
            .prepare(&format!(
                "SELECT {WORKSPACE_COLUMNS} FROM workspaces
                 WHERE agent > ?1 AND phase <> 'removed' ORDER BY agent LIMIT ?2"
            ))
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after, limit as i64 + 1], workspace_from_row)
            .map_err(sql_error!())?;
        let mut workspaces = rows
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let mut more = workspaces.len() > limit;
        workspaces.truncate(limit);
        let fetched = workspaces.len();
        enforce_page_bytes(&mut workspaces)?;
        more |= workspaces.len() < fetched;
        let total = usize::try_from(total)
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "workspace count is invalid"))?;
        Ok((workspaces, total, more))
    }

    /// Runtime recovery/cleanup candidates only; settled workspace history stays
    /// durable without allocating an operation slot in the daemon.
    pub fn list_pending_workspace_preparations(
        &self,
        after_agent: Option<&str>,
        limit: usize,
    ) -> Result<Vec<WorkspacePreparation>> {
        validate_limit(limit)?;
        let after = after_agent.map(parse_agent_id).transpose()?.unwrap_or(0);
        let mut statement = self
            .connection
            .prepare(&format!(
                "SELECT {WORKSPACE_COLUMNS} FROM workspaces WHERE agent > ?1
             AND phase <> 'removed' AND (
                 phase IN ('unknown', 'removing') OR EXISTS (
                     SELECT 1 FROM processes
                     WHERE owner = 'workspace:a' || workspaces.agent || '#' || workspaces.target_generation
                       AND state = 'unknown'
                 ) OR EXISTS (
                     SELECT 1 FROM commands c WHERE c.id = workspaces.start_command_id
                     AND c.state IN ('accepted', 'queued')
                 )
             ) ORDER BY agent LIMIT ?2"
            ))
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after, limit as i64], workspace_from_row)
            .map_err(sql_error!())?;
        let mut workspaces = rows
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        enforce_page_bytes(&mut workspaces)?;
        Ok(workspaces)
    }
}
