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

/// A Windows ACL undo snapshot includes one path and identity per directory.
/// Leave room for the rest of the workspace row within its 900 KiB readback cap.
pub const MAX_WORKTREE_ACL_JOURNAL_BYTES: usize = 768 * 1024;

/// Find a retained undo journal that the selected rollback release cannot read.
pub fn oversized_worktree_acl_journal(
    store_path: &std::path::Path,
    max_bytes: u32,
) -> Result<Option<(String, i64)>> {
    let connection =
        Connection::open_with_flags(store_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(sql_error!())?;
    // Workspace outcomes are persisted as compact JSON. Measure encoded bytes,
    // as the recovery reader does, including non-ASCII directory paths.
    connection
        .query_row(
            "SELECT agent, journal_bytes FROM (
                 SELECT agent, length(CAST(json_extract(outcome, '$.removal_write_guard') AS BLOB))
                     AS journal_bytes FROM workspaces
             ) WHERE journal_bytes > ?1 ORDER BY agent LIMIT 1",
            [max_bytes],
            |row| Ok((format_agent_id(row.get(0)?), row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())
}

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

    /// Cheap candidates for the recurring scratch sweep. Full preparation and
    /// profile reads are only needed for generations still awaiting cleanup.
    pub fn terminal_scratch_page(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, i64)>> {
        self.ensure_committed_reads()?;
        validate_limit(limit)?;
        let after = after.map(parse_agent_id).transpose()?.unwrap_or(0);
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT w.agent, w.target_generation FROM workspaces w
             JOIN agents a ON a.id = w.agent AND a.generation = w.target_generation
             WHERE w.agent > ?1 AND w.phase = 'ready' AND a.state IN ('stopped','failed','lost')
             ORDER BY w.agent LIMIT ?2",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![after, limit as i64], |row| {
                Ok((format_agent_id(row.get(0)?), row.get(1)?))
            })
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    /// One page of managed worktrees not yet removed, after the Agent cursor,
    /// with the matching total ignoring the cursor and whether more rows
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

    /// List stopped owners of retained managed worktrees for cleanup inventory.
    pub fn stopped_workspaces_page(
        &self,
        after: Option<&str>,
        project: Option<&str>,
        stopped_before: Option<i64>,
        limit: usize,
    ) -> Result<(Vec<WorkspacePreparation>, bool)> {
        self.ensure_committed_reads()?;
        validate_limit(limit)?;
        let after = after.map(parse_agent_id).transpose()?.unwrap_or(0);
        let mut stmt = self
            .connection
            .prepare_cached(&format!(
                "SELECT {WORKSPACE_COLUMNS} FROM workspaces
             WHERE agent > ?1 AND phase <> 'removed' AND EXISTS (
                 SELECT 1 FROM agents a WHERE a.id = workspaces.agent AND a.state = 'stopped'
                   AND (?2 IS NULL OR a.project = ?2)
                   AND (?3 IS NULL OR (a.updated_at < ?3 AND NOT EXISTS (
                       SELECT 1 FROM events e WHERE e.agent=a.id AND e.generation=a.generation
                           AND e.kind IN ('session.ended','agent.stopped','agent.failed','agent.lost')
                           AND e.ts >= ?3
                   )))
             ) ORDER BY agent LIMIT ?4"
            ))
            .map_err(sql_error!())?;
        let mut rows = stmt
            .query_map(
                params![after, project, stopped_before, limit as i64 + 1],
                workspace_from_row,
            )
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let mut more = rows.len() > limit;
        rows.truncate(limit);
        let fetched = rows.len();
        enforce_page_bytes(&mut rows)?;
        more |= rows.len() < fetched;
        Ok((rows, more))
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
                     AND c.state IN ('accepted', 'queued', 'unknown')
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

/// Stand-owned managed workspace record read offline from a private stand's Store.
pub struct StandWorkspaceRecord {
    pub preparation: WorkspacePreparation,
    pub scratch: Vec<String>,
    /// Frozen Task Attempt custody when this worktree belongs to Task execution.
    /// Stand cleanup uses it to prove the Attempt is stopped and to admit only
    /// the exact generated `.swarm/task.md` file as managed scratch.
    pub task_custody: Option<TaskWorkspaceCustody>,
    pub task_history: Option<crate::TaskRequestHistory>,
    pub task_attempt_status: Option<eliot_core::AttemptStatus>,
    pub task_cleanup_pending: bool,
    /// Recorded runtime process of the dispatching start intent, if any.
    /// Stand cleanup uses it to prove no live writer survives the dead daemon.
    pub task_process_identity: Option<core::ProcessIdentity>,
}

fn ensure_stand_workspace_capacity(current: usize) -> Result<()> {
    if current >= 256 {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "stand workspace count exceeds cleanup bound",
        ));
    }
    Ok(())
}

impl Store {
    /// Read owned managed workspace records and count foreign rows without
    /// opening the Store writer. The caller supplies the stand's ownership check.
    pub fn list_stand_workspaces_readonly(
        db_path: &Path,
        mut owns_worktree: impl FnMut(&str) -> bool,
    ) -> Result<(Vec<StandWorkspaceRecord>, usize)> {
        if !db_path.exists() {
            return Ok((Vec::new(), 0));
        }
        let connection = Connection::open_with_flags(
            db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(sql_error!())?;
        connection
            .busy_timeout(std::time::Duration::from_secs(5))
            .map_err(sql_error!())?;
        let table_exists: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='workspaces')",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        let mut records = Vec::new();
        let mut skipped = 0;
        if table_exists {
            let mut statement = connection
                .prepare(&format!(
                    "SELECT {WORKSPACE_COLUMNS},
                        (SELECT a.profile_snapshot FROM agents a WHERE a.id = workspaces.agent)
                 AS profile_snapshot FROM workspaces WHERE agent IS NOT NULL ORDER BY agent"
                ))
                .map_err(sql_error!())?;
            let mut rows = statement.query([]).map_err(sql_error!())?;
            while let Some(row) = rows.next().map_err(sql_error!())? {
                let worktree_path: String = row.get("worktree_path").map_err(sql_error!())?;
                if !owns_worktree(&worktree_path) {
                    skipped += 1;
                    continue;
                }
                ensure_stand_workspace_capacity(records.len())?;
                let preparation = workspace_from_row(row).map_err(sql_error!())?;
                let snapshot_text: Option<String> =
                    row.get("profile_snapshot").map_err(sql_error!())?;
                let scratch = snapshot_text
                    .and_then(|text| serde_json::from_str::<Value>(&text).ok())
                    .and_then(|value| value.get("scratch").cloned())
                    .and_then(|value| serde_json::from_value::<Vec<String>>(value).ok())
                    .unwrap_or_default();
                records.push(StandWorkspaceRecord {
                    preparation,
                    scratch,
                    task_custody: None,
                    task_history: None,
                    task_attempt_status: None,
                    task_cleanup_pending: false,
                    task_process_identity: None,
                });
            }
        }

        // Materialize Task start, stop and WIP evidence for the same Workspace rows.
        prepare_offline_workspace_reader(&connection)?;
        let task_tables_exist = ["task_attempts", "task_attempt_custody"]
            .into_iter()
            .map(|table| {
                connection
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                        [table],
                        |row| row.get::<_, bool>(0),
                    )
                    .map_err(sql_error!())
            })
            .collect::<Result<Vec<_>>>()?;
        if task_tables_exist[0] != task_tables_exist[1] {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Task workspace custody schema is incomplete",
            ));
        }
        if task_tables_exist[0] {
            let has_task_cleanup_journal: bool = db!(connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='integration_steps_workspace_open')",
                [], |row| row.get(0),
            ));
            let export_pending_exists: bool = connection
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='export_pending')",
                    [],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            if !export_pending_exists {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task definition revision schema is missing",
                ));
            }
            let mut after = None;
            loop {
                let page = crate::task_attempts::task_workspace_custody_page_on(
                    &connection,
                    after
                        .as_ref()
                        .map(|(task, generation, attempt): &(String, i64, String)| {
                            (task.as_str(), *generation, attempt.as_str())
                        }),
                    None,
                    100,
                )?;
                let Some(last) = page.last() else {
                    break;
                };
                after = Some((
                    last.scope.task.clone(),
                    last.scope.r#gen,
                    last.scope.attempt_id.clone(),
                ));
                for row in page {
                    if row.project_id != row.custody.project_id || row.scope != row.custody.scope {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Task workspace page identity does not match its custody",
                        ));
                    }
                    let attempt_status = row.attempt_status;
                    let custody = row.custody;
                    let Some(input) = custody.preparation.as_ref() else {
                        // A non-reserved attempt has no workspace to clean.
                        // Retain malformed/partial custody for the daemon's
                        // fail-closed stand-custody check.
                        if custody.state == "not_reserved" {
                            continue;
                        }
                        ensure_stand_workspace_capacity(records.len())?;
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Task Attempt workspace custody has no frozen preparation",
                        ));
                    };
                    if !owns_worktree(&input.worktree_path) {
                        skipped += 1;
                        continue;
                    }
                    let task_cleanup_pending = has_task_cleanup_journal
                        && db!(connection.query_row(
                        "SELECT EXISTS(SELECT 1 FROM integration_steps WHERE task_id=?1 AND gen=?2
                         AND kind='cleanup' AND state IN ('planned','sending','unknown')
                         AND json_extract(input,'$.scope.attempt_id')=?3)",
                        params![custody.scope.task,custody.scope.r#gen,custody.scope.attempt_id],
                        |row| row.get::<_, bool>(0),
                    ));
                    ensure_stand_workspace_capacity(records.len())?;
                    if custody.project_id != input.project
                        || custody
                            .task_definition
                            .as_ref()
                            .is_none_or(|definition| definition.project_id != custody.project_id)
                    {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "Task Attempt workspace definition does not match its custody",
                        ));
                    }
                    let preparation = custody.git_preparation()?;
                    records.push(StandWorkspaceRecord {
                        preparation,
                        scratch: vec![".swarm".to_owned()],
                        task_history: crate::tasks::task_request_history_on(
                            &connection,
                            &custody.scope.task,
                            custody.attempt.authorized_rev,
                        )?,
                        task_custody: Some(custody),
                        task_attempt_status: Some(attempt_status),
                        task_cleanup_pending,
                        task_process_identity: row.process_identity.clone(),
                    });
                }
            }
        }
        Ok((records, skipped))
    }
}
