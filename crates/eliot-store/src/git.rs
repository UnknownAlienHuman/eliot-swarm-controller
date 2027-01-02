use super::*;
use eliot_core::ErrorCode;
use std::collections::BTreeSet;

pub struct GitBase {
    pub oid: String,
    pub reference: Option<String>,
    pub common_dir: String,
    pub task_main: Option<String>,
}

pub(super) fn recover_ended_git_sources_tx(
    tx: &Transaction<'_>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let mut statement = tx
        .prepare(
            "SELECT s.agent, s.generation FROM source_state s JOIN agents a ON a.id=s.agent
             WHERE s.source='git' AND s.state='open' AND a.observe_only=0 AND s.generation>0
               AND (s.generation<a.generation OR
                    (s.generation=a.generation AND a.state IN ('stopped','lost','failed')))
               AND (s.agent,s.generation)>(?1,?2)
             ORDER BY s.agent,s.generation LIMIT ?3",
        )
        .map_err(sql_error!())?;
    let mut after = (0, 0);
    loop {
        let page = statement
            .query_map(params![after.0, after.1, MAX_PAGE_ENTRIES as i64], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<(i64, i64)>>>()
            .map_err(sql_error!())?;
        let Some(last) = page.last() else {
            return Ok(());
        };
        after = *last;
        for (agent, generation) in page {
            if capacity::has_owned_exit_and_reader_drain_tx(tx, agent, generation)? {
                close_ended_git_source_tx(tx, agent, generation, now, events)?;
            }
        }
    }
}

/// Call during restart recovery, once exact exit evidence proves the
/// generation ended. Its generation-bound final Git read cannot be recovered.
pub(super) fn close_ended_git_source_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let Some(source) = load_source_state(tx, agent, generation, GIT_SOURCE)? else {
        return Ok(());
    };
    if source.state != "open" {
        return Ok(());
    }
    events.extend(write_git_source_status_tx(
        tx, agent, generation, &source, "stale", true, now,
    )?);
    Ok(())
}

fn write_git_source_status_tx(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    source: &SourceStateRecord,
    health: &str,
    closed: bool,
    now: i64,
) -> Result<Option<Event>> {
    let state = if closed { "closed" } else { &source.state };
    if state == source.state && health == source.health {
        return Ok(None);
    }
    db!(source_state::set_source_status(
        tx, state, health, now, agent, generation, GIT_SOURCE
    ));
    insert_daemon_event(
        tx,
        now,
        if state != source.state {
            "source.closed"
        } else {
            "source.health"
        },
        "source",
        Some(agent),
        Some(generation),
        json!({"source": GIT_SOURCE, "state": state, "health": health}),
    )
    .map(Some)
}

impl Store {
    /// Before reconstructing an event-derived mail request, prove that the
    /// source is still retained and distinguish committed and unbound IDs.
    pub fn git_base_notice_admitted(
        &self,
        after: i64,
        seq: i64,
        id: &str,
        agent: &str,
        generation: i64,
    ) -> Result<bool> {
        self.ensure_committed_reads()?;
        self.require_retained(after)?;
        if !db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE seq=?1 AND kind='git.upstream_moved'
             AND source='git' AND agent=?2 AND generation=?3)",
            params![seq, parse_agent_id(agent)?, generation],
            |row| row.get::<_, bool>(0),
        )) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Git notice source no longer matches",
            ));
        }
        Ok(db!(self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE delivery_id=?1||'/'||?2
             AND sender='swarm' AND thread GLOB 'git-base:*' AND recipient_generation=?3)",
            params![id, agent, generation],
            |row| row.get(0)
        )))
    }

    pub fn require_git_base_notice_id(&self, id: &str, now: i64) -> Result<()> {
        validate_external_call_id(&self.connection, id, now)
    }

    pub fn git_base_notice_sent(&self, thread: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM messages WHERE thread=?1 AND sender='swarm')",
                [thread],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    /// Require a retained branch observation preceding the queued input's
    /// admission. A later branch switch alone does not bind earlier work.
    pub fn git_base_has_queued_input(
        &self,
        agent: &str,
        generation: i64,
        workspace: &str,
        branch: &str,
    ) -> Result<bool> {
        self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM commands c INDEXED BY commands_target
             WHERE c.target=?1 AND c.generation=?2 AND c.state='queued' AND c.verb='send'
             AND COALESCE(json_extract(c.args,'$.notice_kind'),'')<>'mail'
             AND ?4 = (SELECT json_extract(g.data,'$.branch') FROM events g INDEXED BY events_agent
               WHERE g.agent=c.target AND g.generation=c.generation AND g.kind='git.changed'
                 AND g.source='git' AND json_extract(g.data,'$.workspace')=?3
                 AND g.seq < (SELECT e.seq FROM events e INDEXED BY events_agent
                   WHERE e.agent=c.target AND e.generation=c.generation AND e.source='daemon'
                     AND e.kind='command.accepted' AND json_extract(e.data,'$.command_id')=
                         CASE WHEN c.link_kind='send' THEN COALESCE(c.parent_command,c.id) ELSE c.id END
                   ORDER BY e.seq DESC LIMIT 1)
               ORDER BY g.seq DESC LIMIT 1))",
            params![parse_agent_id(agent)?, generation, workspace, branch], |row| row.get(0),
        ).map_err(sql_error!())
    }

    /// The latest visible completed turn and the same native edit-path facts
    /// carried by its tool rows. Tool output and input content are never read.
    pub fn latest_diff_turn(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<(String, Vec<String>, bool)>> {
        const MAX_TOOL_ROWS: usize = 512;
        let num = parse_agent_id(agent)?;
        let turn: Option<String> = self
            .connection
            .query_row(
                "SELECT turn_id FROM turns WHERE agent=?1 AND generation=?2
                 AND state='completed' AND (final_text IS NOT NULL OR outcome='failure')
             ORDER BY COALESCE(started_at, completed_at, 0) DESC, turn_id DESC LIMIT 1",
                params![num, generation],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some(turn) = turn else { return Ok(None) };
        let mut statement = self
            .connection
            .prepare(
                "SELECT json_extract(data,'$.tool'),
                    CASE WHEN json_type(data,'$.changed_paths')='array'
                         THEN json_extract(data,'$.changed_paths') END,
                    COALESCE(json_extract(data,'$.changed_paths_truncated')=1,0)
             FROM events WHERE agent=?1 AND generation=?2 AND family='tool'
                 AND kind IN ('tool.started','tool.completed')
                 AND json_extract(data,'$.turn_id')=?3
             ORDER BY seq LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![num, generation, &turn, MAX_TOOL_ROWS as i64 + 1],
                |r| {
                    Ok((
                        r.get::<_, Option<String>>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, bool>(2)?,
                    ))
                },
            )
            .map_err(sql_error!())?;
        let mut paths = BTreeSet::new();
        let mut partial = false;
        for (index, row) in rows.enumerate() {
            if index == MAX_TOOL_ROWS {
                partial = true;
                break;
            }
            let (tool, entries, truncated) = row.map_err(sql_error!())?;
            if !tool.as_deref().is_some_and(|tool| {
                matches!(
                    tool.to_ascii_lowercase().as_str(),
                    "filechange"
                        | "edit"
                        | "write"
                        | "multiedit"
                        | "notebookedit"
                        | "apply_patch"
                        | "patch"
                        | "replace"
                        | "write_file"
                        | "edit_file"
                        | "str_replace_editor"
                )
            }) {
                continue;
            }
            if let Some(entries) = entries {
                let entries: Vec<Value> = serde_json::from_str(&entries).map_err(|_| {
                    Error::new(ErrorCode::SourceIntegrity, "tool edit paths are invalid")
                })?;
                partial |= truncated || entries.len() > 20;
                for path in entries.iter().take(20).filter_map(Value::as_str) {
                    if paths.len() == core::api::MAX_DIFF_TEXT_FILES {
                        partial |= !paths.contains(path);
                    } else {
                        paths.insert(path.to_owned());
                    }
                }
            }
        }
        Ok(Some((turn, paths.into_iter().collect(), partial)))
    }

    /// Integration fetches main by OID without updating origin/main. Exclude
    /// that history too when an executor merges or rebases during rework.
    pub fn git_base(&self, path: &str) -> Result<Option<GitBase>> {
        Ok(db!(self
            .connection
            .query_row(
                "WITH w AS (SELECT coalesce(json_extract(outcome,'$.handoff.comparison_base'),base_oid) AS oid,
                                  base_ref,repo_common_dir,agent,id
                           FROM workspaces WHERE worktree_path=?1 AND phase='ready')
                 SELECT oid,base_ref,repo_common_dir,CASE WHEN agent IS NULL THEN coalesce((
                     SELECT s.observed_oid FROM agents g JOIN integration_steps s ON s.task_id=g.task_id
                     WHERE g.workspace=?1 AND 'task:'||g.attempt_id=w.id AND g.task_role='executor'
                       AND s.kind='merge_test' AND s.state='failed' AND s.observed_oid IS NOT NULL
                     ORDER BY s.updated_at DESC,s.id DESC LIMIT 1),oid) END FROM w",
                [path],
                |r| Ok(GitBase {
                    oid: r.get(0)?,
                    reference: r.get(1)?,
                    common_dir: r.get(2)?,
                    task_main: r.get(3)?,
                })
            )
            .optional()))
    }

    /// None means no observation; Some(None) means Git reported an unborn HEAD.
    pub fn previous_git_head(
        &self,
        workspace: &str,
        bindings: &[(String, i64)],
    ) -> Result<Option<Option<String>>> {
        let mut query = db!(self.connection.prepare_cached(
            "SELECT json_extract(e.data,'$.head') FROM events e
             JOIN agents a ON a.id=e.agent AND a.generation=e.generation
             WHERE e.agent=?1 AND e.generation=?2 AND e.source='git' AND e.kind='git.changed'
               AND json_extract(e.data,'$.workspace')=?3 ORDER BY e.seq DESC LIMIT 1"
        ));
        for (agent, generation) in bindings {
            if let Some(head) = db!(query
                .query_row(
                    params![parse_agent_id(agent)?, generation, workspace],
                    |row| row.get(0)
                )
                .optional())
            {
                return Ok(Some(head));
            }
        }
        Ok(None)
    }

    /// Each observation may cover several commits made by this generation.
    pub fn observed_git_commits(&self, agent: &str, generation: i64) -> Result<Vec<String>> {
        let mut statement = db!(self.connection.prepare_cached(
            "SELECT DISTINCT c.value FROM events e,
                    json_each(coalesce(json_extract(e.data,'$.new_commits'),
                                       json_array(json_extract(e.data,'$.oid')))) c
             WHERE e.agent=?1 AND e.generation=?2 AND e.source='git'
               AND e.kind IN ('git.changed','git.committed') AND c.value IS NOT NULL
             ORDER BY c.value LIMIT ?3"
        ));
        let rows = db!(statement.query_map(
            params![
                parse_agent_id(agent)?,
                generation,
                core::api::MAX_WAIT_COMMITS as i64 + 1
            ],
            |row| row.get(0)
        ));
        Ok(db!(rows.collect::<rusqlite::Result<_>>()))
    }

    pub fn record_git_observation(
        &mut self,
        bindings: &[(String, i64)],
        snapshot: &GitSnapshot,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = db!(self.connection.transaction());
            let mut events = Vec::new();
            for (agent, generation) in bindings {
                let agent = parse_agent_id(agent)?;
                let previous = db!(tx
                    .query_row(
                        "SELECT generation, data FROM events WHERE agent=?1 AND generation<=?2
                     AND kind='git.changed' AND source='git' AND json_extract(data,'$.workspace')=?3
                     ORDER BY generation DESC, seq DESC LIMIT 1",
                        params![agent, generation, snapshot.workspace],
                        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                    )
                    .optional());
                let same_generation = previous.as_ref().is_some_and(|(g, _)| g == generation);
                let mut old: Value = match previous {
                    Some((_, data)) => decode_json(&data)?,
                    None => Value::Null,
                };
                // New commits describe the transition, not the current view.
                if let Some(fields) = old.as_object_mut() {
                    fields.remove("new_commits");
                }
                let mut added = Vec::new();
                if same_generation
                    && old["head"].as_str() != snapshot.head.as_deref()
                    && !snapshot.new_commits.is_empty()
                {
                    let mut unseen = db!(tx.prepare_cached(
                        "SELECT value FROM json_each(?3) WHERE value NOT IN (
                            SELECT c.value FROM events e, json_each(e.data, '$.new_commits') c
                            WHERE e.agent=?1 AND e.generation=?2 AND e.source='git' AND e.kind='git.changed'
                         )"
                    ));
                    let rows = db!(unseen.query_map(
                        params![agent, generation, encode_json(&snapshot.new_commits)?],
                        |row| row.get(0)
                    ));
                    added = db!(rows.collect::<rusqlite::Result<Vec<String>>>());
                }
                let (data, moved) = git_change(snapshot, &old, &added)?;
                if same_generation && data == old {
                    continue;
                }
                if events.is_empty() {
                    update_git_work_state(&tx, snapshot, &old, !added.is_empty())?;
                }
                let event = insert_git_event(
                    &tx,
                    agent,
                    *generation,
                    snapshot.observed_at,
                    "git.changed",
                    data,
                )?;
                db!(source_state::advance_source_seq(
                    &tx,
                    Some(event.seq),
                    event.ts,
                    agent,
                    *generation,
                    GIT_SOURCE
                ));
                events.push(event);
                if let Some(moved) = moved
                    && load_agent_by_num(&tx, agent)?.is_some_and(|a| {
                        a.generation == *generation && a.receives_git_base_notices()
                    })
                {
                    events.push(insert_git_event(
                        &tx,
                        agent,
                        *generation,
                        snapshot.observed_at,
                        "git.upstream_moved",
                        json!(moved),
                    )?);
                }
            }
            if snapshot.complete && snapshot.base_complete {
                let paths: Vec<_> = snapshot
                    .dirty
                    .iter()
                    .flat_map(|entry| std::iter::once(&entry.path).chain(&entry.original_path))
                    .chain(&snapshot.committed_paths)
                    .collect();
                db!(agent_edits::retain_changed_paths_tx(
                    &tx,
                    &snapshot.workspace,
                    &encode_json(&paths)?,
                    snapshot.observed_at
                ));
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn list_agent_edits(
        &self,
        agent: &str,
        generation: i64,
        after_path: Option<&str>,
        limit: usize,
    ) -> Result<Vec<AgentEdit>> {
        let agent_num = parse_agent_id(agent)?;
        validate_limit(limit)?;

        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT workspace, path, updated_at FROM agent_edits
             WHERE agent = ?1 AND generation = ?2 AND (?3 IS NULL OR path > ?3)
             ORDER BY path LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![agent_num, generation, after_path, limit as i64],
                |row| {
                    Ok(AgentEdit {
                        agent: agent.to_owned(),
                        generation,
                        workspace: row.get(0)?,
                        path: row.get(1)?,
                        updated_at: row.get(2)?,
                    })
                },
            )
            .map_err(sql_error!())?;
        let mut edits = rows
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        enforce_page_bytes(&mut edits)?;
        Ok(edits)
    }

    pub fn set_git_source_status(
        &mut self,
        agent: &str,
        generation: i64,
        health: &str,
        closed: bool,
        now: i64,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let agent = parse_agent_id(agent)?;
            let tx = db!(self.connection.transaction());
            let source =
                load_source_state(&tx, agent, generation, GIT_SOURCE)?.ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "Git source state is missing")
                })?;
            let event =
                write_git_source_status_tx(&tx, agent, generation, &source, health, closed, now)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(event.into_iter().collect())
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

fn update_git_work_state(
    tx: &Transaction<'_>,
    snapshot: &GitSnapshot,
    old: &Value,
    committed: bool,
) -> Result<()> {
    let work = &snapshot.work;
    let wrote =
        !snapshot.dirty.is_empty() && old["dirty_digest"].as_str() != work.dirty_digest.as_deref();
    let now = snapshot.observed_at;
    db!(tx.execute(
        "INSERT INTO git_work_state(workspace,commits_ahead,files_changed,insertions,deletions,
            dirty_digest,work_available,work_error,last_write_at,last_commit_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
         ON CONFLICT(workspace) DO UPDATE SET
            commits_ahead=excluded.commits_ahead,
            files_changed=excluded.files_changed,insertions=excluded.insertions,deletions=excluded.deletions,
            dirty_digest=excluded.dirty_digest,work_available=excluded.work_available,work_error=excluded.work_error,
            last_write_at=coalesce(excluded.last_write_at,last_write_at),
            last_commit_at=coalesce(excluded.last_commit_at,last_commit_at)",
        params![snapshot.workspace,
            work.commits_ahead.map(|n| n as i64), work.files_changed.map(|n| n as i64),
            work.insertions.map(|n| n as i64), work.deletions.map(|n| n as i64),
            work.dirty_digest,work.available,work.error,(wrote || committed).then_some(now),committed.then_some(now)]
    ));
    Ok(())
}

fn git_change(
    snapshot: &GitSnapshot,
    old: &Value,
    added: &[String],
) -> Result<(Value, Option<core::GitUpstreamMoved>)> {
    let prior_upstream =
        serde_json::from_value::<core::GitUpstreamTip>(old["upstream"].clone()).ok();
    let prior_dependency =
        serde_json::from_value::<core::GitBaseDependency>(old["upstream_dependency"].clone()).ok();
    let mut dependency = snapshot.upstream_dependency.clone();
    let base_deleted = if let (Some(old), Some(new)) = (&prior_dependency, &mut dependency)
        && old.reference == new.reference
        && old.base_oid == new.base_oid
    {
        new.verified |= old.verified;
        old.verified && old.tip.is_some() && new.tip.is_none()
    } else {
        false
    };
    let upstream = snapshot.upstream.as_ref().or(prior_upstream.as_ref());
    let dependency = dependency.or(prior_dependency);
    let mut data = json!({
        "workspace":snapshot.workspace,"branch":snapshot.branch,"head":snapshot.head,
        "base_oid":snapshot.base_oid,"base_complete":snapshot.base_complete,
        "dirty":snapshot.dirty,"complete":snapshot.complete,"committed_paths":snapshot.committed_paths,
        "dirty_digest":snapshot.work.dirty_digest,
        "work":snapshot.work, "upstream":upstream, "upstream_dependency":dependency,
    });
    if !added.is_empty() {
        data["new_commits"] = json!(added);
    }
    // Only the event is bounded. Never present a shortened path list as complete.
    if encode_json(&data)?.len() > MAX_EVENT_BYTES {
        data["committed_paths"] = json!([]);
        data["base_complete"] = json!(false);
        if encode_json(&data)?.len() > MAX_EVENT_BYTES {
            data["dirty"] = json!([]);
            data["complete"] = json!(false);
        }
    }
    let upstream_moved = prior_upstream.as_ref().and_then(|old| {
        let upstream = snapshot.upstream.as_ref()?;
        let branch = snapshot.branch.as_ref()?;
        let head = snapshot.head.as_ref()?;
        if old.reference != upstream.reference
            || (old.oid == upstream.oid && !base_deleted)
            || head == &upstream.oid
        {
            return None;
        }
        Some(core::GitUpstreamMoved {
            workspace: snapshot.workspace.clone(),
            branch: branch.clone(),
            upstream: upstream.clone(),
            previous_oid: old.oid.clone(),
            head: head.clone(),
            base_deleted: dependency.filter(|_| base_deleted),
        })
    });
    Ok((data, upstream_moved))
}
fn insert_git_event(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    ts: i64,
    kind: &str,
    data: Value,
) -> Result<Event> {
    insert_event(
        tx,
        EventInsert {
            ts,
            kind,
            family: Some("git"),
            agent: Some(agent),
            generation: Some(generation),
            source: GIT_SOURCE,
            native_id: None,
            cursor: None,
            subject: event_subject_for_generation(tx, agent, generation)?,
            cause: None,
            data,
        },
    )
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct GitWorkStateRow {
    commits_ahead: Option<i64>,
    files_changed: Option<i64>,
    insertions: Option<i64>,
    deletions: Option<i64>,
    work_available: bool,
    work_error: Option<String>,
    last_write_at: Option<i64>,
    last_commit_at: Option<i64>,
}

fn load_git_work_state(
    connection: &Connection,
    workspace: &str,
) -> Result<Option<GitWorkStateRow>> {
    connection
        .query_row(
            "SELECT commits_ahead, files_changed, insertions, deletions,
                    work_available, work_error,
                    last_write_at, last_commit_at
             FROM git_work_state WHERE workspace = ?1",
            [workspace],
            git_work_state_from_row,
        )
        .optional()
        .map_err(sql_error!())
}

pub(super) fn git_work_state_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<GitWorkStateRow> {
    Ok(GitWorkStateRow {
        commits_ahead: row.get("commits_ahead")?,
        files_changed: row.get("files_changed")?,
        insertions: row.get("insertions")?,
        deletions: row.get("deletions")?,
        work_available: row.get::<_, i64>("work_available")? != 0,
        work_error: row.get("work_error")?,
        last_write_at: row.get("last_write_at")?,
        last_commit_at: row.get("last_commit_at")?,
    })
}

fn to_u64_counter(value: Option<i64>) -> Option<u64> {
    value.and_then(|count| u64::try_from(count).ok())
}

fn turn_activity_counts(
    connection: &Connection,
    agent_num: i64,
    generation: i64,
    active_turn: Option<&str>,
) -> Result<Option<(u64, u64)>> {
    let Some(turn_id) = active_turn else {
        return Ok(None);
    };
    let counts = load_turn_record(connection, agent_num, generation, turn_id)?
        .map(|turn| (turn.tool_calls, turn.messages));
    Ok(counts.map(normalized_turn_counts))
}

pub(super) fn normalized_turn_counts((tools, messages): (i64, i64)) -> (u64, u64) {
    (
        u64::try_from(tools.max(0)).unwrap_or(0),
        u64::try_from(messages.max(0)).unwrap_or(0),
    )
}

impl Store {
    pub fn work_summary(
        &self,
        agent: &str,
        generation: i64,
        workspace: Option<&str>,
        active_turn: Option<&str>,
    ) -> Result<core::api::WorkSummaryView> {
        let agent_num = parse_agent_id(agent)?;
        self.work_summary_by_num(agent_num, generation, workspace, active_turn)
    }

    fn work_summary_by_num(
        &self,
        agent_num: i64,
        generation: i64,
        workspace: Option<&str>,
        active_turn: Option<&str>,
    ) -> Result<core::api::WorkSummaryView> {
        let turn_counts =
            turn_activity_counts(&self.connection, agent_num, generation, active_turn)?;
        let Some(workspace) = workspace else {
            return Ok(core::api::WorkSummaryView::unavailable(
                "no_workspace",
                turn_counts,
            ));
        };
        let source: Option<(String, Option<i64>)> = self
            .connection
            .query_row(
                "SELECT health, last_store_seq FROM source_state
                 WHERE agent = ?1 AND generation = ?2 AND source = 'git'",
                params![agent_num, generation],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let work = match source.as_ref() {
            Some((health, Some(_))) if !matches!(health.as_str(), "error" | "stale") => {
                load_git_work_state(&self.connection, workspace)?
            }
            _ => None,
        };
        Ok(project_work_summary(true, source, work, turn_counts))
    }
}

pub(super) fn project_work_summary(
    has_workspace: bool,
    source: Option<(String, Option<i64>)>,
    work: Option<GitWorkStateRow>,
    turn_counts: Option<(u64, u64)>,
) -> core::api::WorkSummaryView {
    if !has_workspace {
        return core::api::WorkSummaryView::unavailable("no_workspace", turn_counts);
    }
    // No Git source row yet: the daemon opens it while preparing the
    // generation, before the Agent starts, so nothing was read yet. A
    // failed read marks the row's health instead.
    let Some((health, last_store_seq)) = source else {
        return core::api::WorkSummaryView::unavailable("pending", turn_counts);
    };
    if matches!(health.as_str(), "error" | "stale") {
        return core::api::WorkSummaryView::unavailable("git_unavailable", turn_counts);
    }
    if last_store_seq.is_none() {
        return core::api::WorkSummaryView::unavailable("pending", turn_counts);
    }
    let Some(row) = work else {
        return core::api::WorkSummaryView::unavailable("pending", turn_counts);
    };
    if !row.work_available {
        return core::api::WorkSummaryView::unavailable(
            row.work_error.unwrap_or_else(|| "unavailable".to_owned()),
            turn_counts,
        );
    }
    let (Some(commits_ahead), Some(files_changed), Some(insertions), Some(deletions)) = (
        to_u64_counter(row.commits_ahead),
        to_u64_counter(row.files_changed),
        to_u64_counter(row.insertions),
        to_u64_counter(row.deletions),
    ) else {
        return core::api::WorkSummaryView::unavailable("unavailable", turn_counts);
    };
    core::api::WorkSummaryView {
        available: true,
        reason: None,
        commits_ahead: Some(commits_ahead),
        files_changed: Some(files_changed),
        insertions: Some(insertions),
        deletions: Some(deletions),
        last_write_at: row.last_write_at,
        last_commit_at: row.last_commit_at,
        tool_calls: turn_counts.map(|(tools, _)| tools),
        messages: turn_counts.map(|(_, msgs)| msgs),
    }
}
pub(super) fn current_git_agent(
    connection: &Connection,
    agent: &str,
    generation: i64,
    workspace: Option<&str>,
) -> Result<Agent> {
    let current = load_agent_by_num(connection, parse_agent_id(agent)?)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Git observation Agent was not found"))?;
    observer::require_controlled(&current)?;
    if generation <= 0 || generation != current.generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Git observation generation is not current",
        ));
    }
    let admitted = current.workspace.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Git observation requires an admitted workspace",
        )
    })?;
    require_nonempty(admitted, "Git workspace")?;
    if workspace.is_some_and(|value| value != admitted) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Git workspace does not match the Agent",
        ));
    }
    Ok(current)
}
