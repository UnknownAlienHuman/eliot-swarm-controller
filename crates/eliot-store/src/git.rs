use super::*;
use eliot_core::ErrorCode;
use std::collections::BTreeSet;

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
            if capacity::has_exact_restart_custody_tx(tx, agent, generation)?
                || capacity::owned_exit_proof_tx(tx, agent, generation)?.is_complete()
            {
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
    let source = match require_git_source(tx, agent, generation) {
        Ok(source) => source,
        Err(error) if error.code == ErrorCode::SourceIntegrity => return Ok(()),
        Err(error) => return Err(error),
    };
    let Ok(cursor) = git_source_cursor(&source) else {
        return Ok(());
    };
    if let Some(last_hint) = last_pending_git_hint(tx, agent, generation, cursor)? {
        let from = cursor.to_string();
        let to = last_hint.to_string();
        let gap_id = format!("git-restart-final:a{agent}:{generation}:{to}");
        let data = json!({
            "gap_id": gap_id, "agent_id": format!("a{agent}"), "generation": generation,
            "source": GIT_SOURCE, "families": ["git", "file"],
            "reason": "restart_final_git_observation_unavailable", "from": from, "to": to,
        });
        let digest = canonical::digest(&data)?;
        let event = insert_daemon_event(
            tx,
            now,
            "source.gap",
            "source",
            Some(agent),
            Some(generation),
            data,
        )?;
        // The final gap is retained in the event log. Only seed the source
        // projection when there is no earlier gap acknowledgement to keep.
        db!(source_state::record_git_restart_gap(
            tx,
            source_state::GitRestartGap {
                id: &gap_id,
                digest: digest.as_slice(),
                from: &from,
                to: &to,
                seq: event.seq,
                agent,
                generation,
            }
        ));
        events.push(event);
    }
    events.extend(write_git_source_status_tx(
        tx, agent, generation, &source, "stale", true, now,
    )?);
    Ok(())
}

pub(super) fn write_git_source_status_tx(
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
    db!(source_state::set_git_source_status(
        tx, state, health, now, agent, generation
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
        let receipt = self
            .connection
            .query_row(
                "SELECT w.principal='owner' AND w.method='mail.send'
                AND json_array_length(w.result,'$.deliveries')=1 AND EXISTS(
                   SELECT 1 FROM messages m
                   WHERE m.delivery_id=w.id||'/'||?2
                     AND m.delivery_id=json_extract(w.result,'$.deliveries[0].delivery_id')
                     AND m.sender='swarm' AND m.sender_generation IS NULL
                     AND m.mode='queue' AND m.reply_to_delivery IS NULL
                     AND substr(m.thread,1,9)='git-base:' AND length(m.thread)=73
                     AND substr(m.thread,10) NOT GLOB '*[^0-9a-f]*'
                     AND 'a'||m.recipient=?2 AND m.recipient_generation=?3
                     AND ?2=json_extract(w.result,'$.deliveries[0].recipient')
                     AND ?3=json_extract(w.result,'$.deliveries[0].recipient_generation')
                ) FROM writes w WHERE w.id=?1",
                params![id, agent, generation],
                |row| row.get::<_, bool>(0),
            )
            .optional()
            .map_err(sql_error!())?;
        match receipt {
            Some(true) => Ok(true),
            None => Ok(false),
            Some(false) => Err(Error::new(
                ErrorCode::IdConflict,
                "Git notice ID has no matching committed mail",
            )),
        }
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

    /// Commit OIDs already observed and committed for this live Git binding.
    pub fn observed_git_commits(
        &self,
        agent: &str,
        generation: i64,
        limit: usize,
    ) -> Result<Vec<String>> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT oid FROM git_committed_oids
                 WHERE agent = ?1 AND generation = ?2 ORDER BY oid LIMIT ?3",
            )
            .map_err(sql_error!())?;
        statement
            .query_map(
                params![
                    parse_agent_id(agent)?,
                    generation,
                    limit.min(MAX_PAGE_ENTRIES) as i64
                ],
                |row| row.get(0),
            )
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "One Git commit carries the source and workspace checkpoint boundaries"
    )]
    pub(super) fn record_git_observation_inner(
        &mut self,
        agent: &str,
        generation: i64,
        snapshot: &GitSnapshot,
        hints: &[FileChangeHint],
        through: u64,
        now: i64,
        checkpoint: bool,
    ) -> Result<Vec<Event>> {
        validate_git_snapshot(snapshot)?;
        if hints.len() > MAX_PAGE_ENTRIES || encode_json(&hints)?.len() > MAX_PAGE_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Git hint observation exceeds its bound",
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if retained_git_workspace(&tx, agent, generation)? != snapshot.workspace {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Git workspace does not match its retained generation",
            ));
        }
        let agent_num = parse_agent_id(agent)?;
        let source = require_git_source(&tx, agent_num, generation)?;
        if source.state != "open" {
            return Err(Error::new(ErrorCode::BadState, "Git source is closed"));
        }
        let (cursor, boundary) = check_git_cursor(&tx, &source, through)?;
        let scanned = scan_git_hints(&tx, agent, generation, cursor, boundary, MAX_PAGE_ENTRIES)?;
        if scanned.through != through {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Git hint cursor skips beyond a bounded scanned page",
            ));
        }
        let file_gap =
            git_interval_gap_covers(&tx, agent_num, generation, &source, cursor, through, "file")?;
        let (expected, metadata_uncovered) =
            collect_expected_git_paths(&scanned.events, &snapshot.workspace);
        let baseline = load_and_check_git_baseline(&tx, snapshot)?;
        if self
            .git_observed_at
            .get(&snapshot.workspace)
            .is_some_and(|observed_at| *observed_at > snapshot.observed_at)
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "Git snapshot predates the latest accepted observation",
            ));
        }
        let (covered, attributed) =
            validate_git_hint_batch(&tx, agent_num, generation, snapshot, hints, through, cursor)?;
        if (covered != expected || metadata_uncovered) && !file_gap {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Git cursor would skip an unconsumed in-scope native file-change path",
            ));
        }
        let mut events = Vec::new();
        if !git_interval_gap_covers(&tx, agent_num, generation, &source, cursor, through, "git")?
            && let Some(event) = git_history_gap(
                &tx,
                agent_num,
                generation,
                snapshot,
                baseline.as_ref(),
                &source,
            )?
        {
            events.push(event);
        }
        let view = compute_git_view(&tx, agent_num, generation, snapshot)?;
        let work_changed = update_git_work_state(
            &tx,
            snapshot,
            baseline.as_ref(),
            view.head_already_seen,
            &view.undelivered,
            &attributed,
        )?;
        persist_git_observation_events(
            &tx,
            agent_num,
            generation,
            snapshot,
            view,
            attributed,
            &mut events,
        )?;
        if snapshot.complete {
            // Only explicit clean proofs clear attribution, including older generations.
            if !snapshot.clean_paths.is_empty() {
                let clean_paths = encode_json(&snapshot.clean_paths)?;
                let stale: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM agent_edits WHERE workspace = ?1
                         AND path IN (SELECT value FROM json_each(?2)) AND updated_at <= ?3)",
                        params![snapshot.workspace, clean_paths, snapshot.observed_at],
                        |row| row.get(0),
                    )
                    .map_err(sql_error!())?;
                if stale {
                    db!(agent_edits::delete_clean_edit_paths_tx(
                        &tx,
                        agent_edits::CleanEditPaths {
                            workspace: &snapshot.workspace,
                            paths_json: &clean_paths,
                            observed_at: snapshot.observed_at,
                        },
                    ));
                }
            }
            // Fast-forward pages may be retried (including after a daemon
            // restart). Keep the old HEAD until all bindings have the range.
            if checkpoint
                && (snapshot.history_complete || snapshot.history_gap)
                && baseline
                    .as_ref()
                    .is_none_or(|old| old.head != snapshot.head)
            {
                db!(tx.execute(
                    "INSERT INTO git_workspaces(workspace, head, updated_at) VALUES (?1, ?2, ?3)
                     ON CONFLICT(workspace) DO UPDATE SET head = excluded.head, updated_at = excluded.updated_at",
                    params![snapshot.workspace, snapshot.head, snapshot.observed_at],
                ));
            }
        }
        // Irrelevant global events advance `through` but need no durable cursor write.
        if !scanned.events.is_empty() || !events.is_empty() || work_changed {
            db!(source_state::advance_git_cursor(
                &tx,
                &through.to_string(),
                events.last().map(|event| event.seq),
                now,
                agent_num,
                generation
            ));
        }
        commit_transaction(tx, &self.write_faulted)?;
        self.git_observed_at
            .insert(snapshot.workspace.clone(), snapshot.observed_at);
        Ok(events)
    }
}

fn check_git_cursor(
    tx: &Transaction<'_>,
    source: &SourceStateRecord,
    through: u64,
) -> Result<(u64, i64)> {
    let cursor = git_source_cursor(source)?;
    let boundary = git_sequence(through)?;
    let high_water = event_high_water(tx)?;
    if through < cursor || boundary > high_water {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Git hint cursor is outside the committed interval",
        ));
    }
    Ok((cursor, boundary))
}

fn load_and_check_git_baseline(
    tx: &Transaction<'_>,
    snapshot: &GitSnapshot,
) -> Result<Option<GitBaseline>> {
    let baseline = load_git_baseline(tx, &snapshot.workspace)?;
    if let Some(base) = &snapshot.base_oid {
        let prepared = workspace::load_workspace_by_path(tx, &snapshot.workspace)?;
        if prepared
            .as_ref()
            .is_none_or(|workspace| workspace.base_oid != *base)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Git base is not the workspace's frozen base OID",
            ));
        }
    }
    if baseline
        .as_ref()
        .is_some_and(|old| old.updated_at > snapshot.observed_at)
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "Git snapshot predates the stored HEAD baseline",
        ));
    }
    Ok(baseline)
}

fn collect_expected_git_paths(events: &[Event], workspace: &str) -> (HashSet<(u64, String)>, bool) {
    let mut metadata_uncovered = false;
    let mut expected = HashSet::new();
    for event in events {
        metadata_uncovered |= event
            .data
            .get("changed_paths_truncated")
            .and_then(Value::as_bool)
            == Some(true)
            || event.data.get("redacted").and_then(Value::as_bool) == Some(true);
        let Some(paths) = event.data.get("changed_paths").and_then(Value::as_array) else {
            metadata_uncovered = true;
            continue;
        };
        for path in paths {
            let Some(path) = path.as_str() else {
                metadata_uncovered = true;
                continue;
            };
            if let Ok(path) = normalized_native_git_path(workspace, path) {
                expected.insert((event.seq as u64, git_path_key(workspace, &path)));
            } else {
                metadata_uncovered = true;
            }
        }
    }
    (expected, metadata_uncovered)
}

type GitHintBatch<'a> = (HashSet<(u64, String)>, Vec<&'a FileChangeHint>);

fn validate_git_hint_batch<'a>(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    snapshot: &GitSnapshot,
    hints: &'a [FileChangeHint],
    through: u64,
    cursor: u64,
) -> Result<GitHintBatch<'a>> {
    let mut seen = HashSet::with_capacity(hints.len());
    let mut covered = HashSet::with_capacity(hints.len());
    let mut attributed = Vec::new();
    for hint in hints {
        validate_git_path(&hint.path)?;
        if hint.event_seq == 0
            || hint.event_seq > through
            || !seen.insert((
                hint.event_seq,
                git_path_key(&snapshot.workspace, &hint.path),
            ))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Git hint has an invalid or repeated cause",
            ));
        }
        let event = load_native_git_hint(tx, agent_num, generation, hint.event_seq)?;
        if hint.ts != event.ts {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Git hint timestamp does not match its native cause",
            ));
        }
        let paths = event
            .data
            .get("changed_paths")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "native file change has no paths",
                )
            })?;
        let mut belongs = false;
        for path in paths {
            let path = path.as_str().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "native changed path is not text",
                )
            })?;
            if let Ok(path) = normalized_native_git_path(&snapshot.workspace, path) {
                belongs |= git_path_key(&snapshot.workspace, &path)
                    == git_path_key(&snapshot.workspace, &hint.path);
            }
        }
        if !belongs {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "claimed path is absent from its native file change",
            ));
        }
        // Lost-ack retry: old causes stay historical and never recreate a cleaned row.
        if hint.event_seq <= cursor {
            continue;
        }
        covered.insert((
            hint.event_seq,
            git_path_key(&snapshot.workspace, &hint.path),
        ));
        attributed.push(hint);
    }
    Ok((covered, attributed))
}

struct GitView {
    data: Value,
    changed: bool,
    head_already_seen: bool,
    undelivered: Vec<GitCommit>,
    upstream_moved: Option<core::GitUpstreamMoved>,
}

struct ObservedGitRefs {
    upstream: Option<core::GitUpstreamTip>,
    dependency: Option<core::GitBaseDependency>,
}

/// Code-progress snapshot read by automatic attention without launching Git.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodeProgressState {
    pub available: bool,
    pub last_code_progress_at: Option<i64>,
    pub tool_calls: u64,
    pub messages: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct GitWorkStateRow {
    base_oid: Option<String>,
    commits_ahead: Option<i64>,
    files_changed: Option<i64>,
    insertions: Option<i64>,
    deletions: Option<i64>,
    diff_digest: Option<String>,
    dirty_digest: Option<String>,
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
            "SELECT base_oid, commits_ahead, files_changed, insertions, deletions,
                    diff_digest, dirty_digest, work_available, work_error,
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
        base_oid: row.get("base_oid")?,
        commits_ahead: row.get("commits_ahead")?,
        files_changed: row.get("files_changed")?,
        insertions: row.get("insertions")?,
        deletions: row.get("deletions")?,
        diff_digest: row.get("diff_digest")?,
        dirty_digest: row.get("dirty_digest")?,
        work_available: row.get::<_, i64>("work_available")? != 0,
        work_error: row.get("work_error")?,
        last_write_at: row.get("last_write_at")?,
        last_commit_at: row.get("last_commit_at")?,
    })
}

/// One short Store fact about a workspace's committed Git work, for a
/// handoff brief: counts when the latest observation is available, the
/// recorded reason otherwise.
pub(super) fn work_fact(connection: &Connection, workspace: &str) -> Result<String> {
    let count = |value: Option<i64>| value.map_or_else(|| "?".to_owned(), |n| n.to_string());
    Ok(match load_git_work_state(connection, workspace)? {
        None => "not observed yet".to_owned(),
        Some(row) if !row.work_available => format!(
            "unavailable ({})",
            row.work_error.as_deref().unwrap_or("unavailable")
        ),
        Some(row) => format!(
            "{} files changed, +{}/-{}, {} commits ahead of the base",
            count(row.files_changed),
            count(row.insertions),
            count(row.deletions),
            count(row.commits_ahead),
        ),
    })
}

fn to_i64_counter(value: Option<u64>) -> Result<Option<i64>> {
    value
        .map(|count| {
            i64::try_from(count)
                .map_err(|_| Error::new(ErrorCode::Invalid, "Git work counter overflows"))
        })
        .transpose()
}

fn to_u64_counter(value: Option<i64>) -> Option<u64> {
    value.and_then(|count| u64::try_from(count).ok())
}

fn update_git_work_state(
    tx: &Transaction<'_>,
    snapshot: &GitSnapshot,
    baseline: Option<&GitBaseline>,
    head_already_seen: bool,
    undelivered: &[GitCommit],
    attributed: &[&FileChangeHint],
) -> Result<bool> {
    let prior = load_git_work_state(tx, &snapshot.workspace)?;
    let work = snapshot.work.as_ref();
    let work_available = work.is_some_and(|w| w.available);
    let work_error = if work_available {
        None
    } else {
        Some(
            work.and_then(|w| w.error.as_deref())
                .unwrap_or("unavailable")
                .to_owned(),
        )
    };
    let commits_ahead = work.filter(|w| w.available).and_then(|w| w.commits_ahead);
    let files_changed = work.filter(|w| w.available).and_then(|w| w.files_changed);
    let insertions = work.filter(|w| w.available).and_then(|w| w.insertions);
    let deletions = work.filter(|w| w.available).and_then(|w| w.deletions);
    let diff_digest = work.and_then(|w| w.diff_digest.clone());
    let dirty_digest = work.and_then(|w| w.dirty_digest.clone());
    let has_changes = work.is_some_and(|w| w.has_changes);

    let hint_write_ts = attributed.iter().map(|hint| hint.ts).max();
    let dirty_write = !snapshot.dirty.is_empty()
        && work.is_some()
        && dirty_digest.is_some()
        && prior.as_ref().and_then(|row| row.dirty_digest.as_ref()) != dirty_digest.as_ref();
    let diff_write = has_changes
        && work.is_some()
        && diff_digest.is_some()
        && prior.as_ref().and_then(|row| row.diff_digest.as_ref()) != diff_digest.as_ref();
    let observed_write_ts = if let Some(hint_ts) = hint_write_ts {
        Some(hint_ts)
    } else if dirty_write || diff_write {
        Some(snapshot.observed_at)
    } else {
        None
    };
    let last_write_at = match (
        prior.as_ref().and_then(|row| row.last_write_at),
        observed_write_ts,
    ) {
        (Some(prev), Some(curr)) => Some(prev.max(curr)),
        (prev, curr) => curr.or(prev),
    };

    let head_moved = !head_already_seen && baseline.is_some_and(|old| old.head != snapshot.head);
    let commit_landed = !undelivered.is_empty()
        || (head_moved && commits_ahead.is_some_and(|count| count > 0))
        || (baseline.is_none() && commits_ahead.is_some_and(|count| count > 0))
        || (head_moved && snapshot.base_oid.is_none());
    let last_commit_at = if commits_ahead == Some(0) {
        None
    } else if commit_landed {
        Some(
            prior
                .as_ref()
                .and_then(|row| row.last_commit_at)
                .map_or(snapshot.observed_at, |prev| prev.max(snapshot.observed_at)),
        )
    } else {
        prior.as_ref().and_then(|row| row.last_commit_at)
    };

    let next = GitWorkStateRow {
        base_oid: snapshot.base_oid.clone(),
        commits_ahead: to_i64_counter(commits_ahead)?,
        files_changed: to_i64_counter(files_changed)?,
        insertions: to_i64_counter(insertions)?,
        deletions: to_i64_counter(deletions)?,
        diff_digest,
        dirty_digest,
        work_available,
        work_error,
        last_write_at,
        last_commit_at,
    };
    if prior.as_ref() == Some(&next) {
        return Ok(false);
    }
    db!(tx.execute(
        "INSERT INTO git_work_state(
             workspace, base_oid, commits_ahead, files_changed, insertions, deletions,
             diff_digest, dirty_digest, work_available, work_error,
             last_write_at, last_commit_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT(workspace) DO UPDATE SET
             base_oid = excluded.base_oid,
             commits_ahead = excluded.commits_ahead,
             files_changed = excluded.files_changed,
             insertions = excluded.insertions,
             deletions = excluded.deletions,
             diff_digest = excluded.diff_digest,
             dirty_digest = excluded.dirty_digest,
             work_available = excluded.work_available,
             work_error = excluded.work_error,
             last_write_at = excluded.last_write_at,
             last_commit_at = excluded.last_commit_at,
             updated_at = excluded.updated_at",
        params![
            snapshot.workspace,
            next.base_oid,
            next.commits_ahead,
            next.files_changed,
            next.insertions,
            next.deletions,
            next.diff_digest,
            next.dirty_digest,
            i64::from(next.work_available),
            next.work_error,
            next.last_write_at,
            next.last_commit_at,
            snapshot.observed_at,
        ],
    ));
    Ok(true)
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
    let counts: Option<(i64, i64)> = connection
        .query_row(
            "SELECT tool_calls, messages FROM turns
             WHERE agent = ?1 AND generation = ?2 AND turn_id = ?3",
            params![agent_num, generation, turn_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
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

impl Store {
    pub fn code_progress_state(
        &self,
        agent: &str,
        generation: i64,
        workspace: Option<&str>,
        active_turn: Option<&str>,
    ) -> Result<CodeProgressState> {
        let agent_num = parse_agent_id(agent)?;
        let (tool_calls, messages) =
            turn_activity_counts(&self.connection, agent_num, generation, active_turn)?
                .unwrap_or((0, 0));
        let Some(workspace) = workspace else {
            return Ok(CodeProgressState {
                available: false,
                last_code_progress_at: None,
                tool_calls,
                messages,
            });
        };
        let source: Option<(String, String, Option<i64>)> = self
            .connection
            .query_row(
                "SELECT state, health, last_store_seq FROM source_state
                 WHERE agent = ?1 AND generation = ?2 AND source = 'git'",
                params![agent_num, generation],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((state, health, last_store_seq)) = source else {
            return Ok(CodeProgressState {
                available: false,
                last_code_progress_at: None,
                tool_calls,
                messages,
            });
        };
        if state != "open" || !matches!(health.as_str(), "ok" | "slow") || last_store_seq.is_none()
        {
            return Ok(CodeProgressState {
                available: false,
                last_code_progress_at: None,
                tool_calls,
                messages,
            });
        }
        let Some(row) = load_git_work_state(&self.connection, workspace)? else {
            return Ok(CodeProgressState {
                available: false,
                last_code_progress_at: None,
                tool_calls,
                messages,
            });
        };
        let available = row.work_available
            || (row.work_error.as_deref() == Some("no_base_oid") && row.dirty_digest.is_some());
        let last_code_progress_at = row
            .last_write_at
            .into_iter()
            .chain(row.last_commit_at)
            .max();
        Ok(CodeProgressState {
            available,
            last_code_progress_at,
            tool_calls,
            messages,
        })
    }
}

const MAX_PERSISTED_GIT_PATH_PREVIEW: usize = 16;

/// The canonical persisted `git.changed` representation: the full snapshot
/// identity plus the dirty content digest, path coverage and completion
/// flags. Including the content digest makes a new write to an already
/// dirty path observable even if status and the path list stay the same.
/// Built in one place so the Store budget and the persisted bytes share
/// exact serialization rules. `view_digest` is the digest of the full
/// canonical view (untruncated coverage, observed flags), so a change wholly
/// outside the retained prefix still compares different instead of hiding
/// behind an equal truncation.
fn git_changed_data(
    snapshot: &GitSnapshot,
    dirty: &[GitPathStatus],
    committed_paths: &[String],
    complete: bool,
    base_complete: bool,
    view_digest: &str,
    refs: &ObservedGitRefs,
) -> Value {
    let mut data = json!({
        "workspace": snapshot.workspace, "head": snapshot.head, "branch": snapshot.branch,
        "dirty": dirty, "complete": complete,
        "dirty_digest": snapshot.work.as_ref().and_then(|work| work.dirty_digest.as_deref()),
        "history_complete": snapshot.history_complete, "history_gap": snapshot.history_gap,
        "base_oid": snapshot.base_oid, "committed_paths": committed_paths, "base_complete": base_complete,
        "view_digest": view_digest,
    });
    if let Some(upstream) = &refs.upstream {
        data["upstream"] = json!(upstream);
    }
    if let Some(dependency) = &refs.dependency {
        data["upstream_dependency"] = json!(dependency);
    }
    data
}

/// Bound one commit's persisted representation before commit: truncate its
/// paths to fit, marked, so a giant single commit cannot roll back the whole
/// observation. Mirrors the file-change `changed_paths_truncated` marker.
fn bound_git_committed_data(snapshot: &GitSnapshot, commit: &GitCommit) -> Result<Value> {
    let mut paths: Vec<_> = commit
        .paths
        .iter()
        .take(MAX_PERSISTED_GIT_PATH_PREVIEW)
        .cloned()
        .collect();
    let mut data = git_committed_data(
        snapshot,
        &commit.oid,
        &paths,
        commit.paths.len() > paths.len(),
    );
    while encode_json(&data)?.len() > MAX_EVENT_BYTES {
        if paths.len() > 1 {
            paths.truncate(paths.len() / 2);
        } else if !paths.is_empty() {
            paths.clear();
        } else {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Git commit identity exceeds its bound",
            ));
        }
        data = git_committed_data(snapshot, &commit.oid, &paths, true);
    }
    Ok(data)
}

fn git_committed_data(
    snapshot: &GitSnapshot,
    oid: &str,
    paths: &[String],
    paths_truncated: bool,
) -> Value {
    let mut data = json!({"workspace": snapshot.workspace, "oid": oid, "paths": paths});
    if paths_truncated {
        data["paths_truncated"] = json!(true);
    }
    data
}

fn compute_git_view(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    snapshot: &GitSnapshot,
) -> Result<GitView> {
    let previous: Option<(String, i64)> = tx
        .query_row(
            "SELECT data,ts FROM events WHERE agent = ?1 AND generation = ?2
         AND source = 'git' AND kind = 'git.changed' ORDER BY seq DESC LIMIT 1",
            params![agent_num, generation],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    if previous
        .as_ref()
        .is_some_and(|(_, at)| *at > snapshot.observed_at)
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "Git snapshot predates the committed Git view",
        ));
    }
    let previous: Option<Value> = previous
        .as_ref()
        .map(|(data, _)| decode_json(data))
        .transpose()?;
    let previous = previous.filter(|data| data["workspace"] == snapshot.workspace);
    let historical = if snapshot.upstream.is_some()
        && previous
            .as_ref()
            .is_none_or(|data| data["upstream"].is_null())
    {
        tx.query_row(
            "SELECT data FROM events INDEXED BY events_agent WHERE agent=?1 AND generation<?2
             AND source='git' AND kind='git.changed' AND json_extract(data,'$.workspace')=?3
             AND json_type(data,'$.upstream')='object' ORDER BY seq DESC LIMIT 1",
            params![agent_num, generation, snapshot.workspace],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(sql_error!())?
        .as_deref()
        .map(decode_json)
        .transpose()?
    } else {
        None
    };
    let earlier = historical.as_ref().or(previous.as_ref());
    let prior_upstream = earlier
        .and_then(|data| {
            serde_json::from_value::<core::GitUpstreamTip>(data["upstream"].clone()).ok()
        })
        .filter(|tip| tip.branch().is_some());
    let prior_dependency = earlier
        .and_then(|data| {
            serde_json::from_value::<core::GitBaseDependency>(data["upstream_dependency"].clone())
                .ok()
        })
        .filter(core::GitBaseDependency::valid);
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
    // Off, final and failed reads do not overwrite positive ref observations.
    let refs = ObservedGitRefs {
        upstream: snapshot.upstream.clone().or_else(|| prior_upstream.clone()),
        dependency: dependency.or(prior_dependency),
    };
    let mut dirty = snapshot.dirty.clone();
    dirty.sort_by(|a, b| {
        (&a.path, &a.status, &a.original_path).cmp(&(&b.path, &b.status, &b.original_path))
    });
    let mut committed_paths = snapshot.committed_paths.clone();
    committed_paths.sort();
    committed_paths.dedup();
    // Budget the canonical persisted representation before commit: the
    // accepted snapshot may be up to 900 KiB while one persisted event caps
    // at 64 KiB. Truncate the deterministically sorted dirty list (then
    // committed paths) to fit, and force the persisted view incomplete so a
    // truncated dirty set is never reported as complete. The same snapshot
    // always truncates to the same bytes, so a repeat poll compares equal
    // and writes nothing instead of failing again. Only an identity that
    // alone exceeds the bound still refuses, honestly, as frame_too_large.
    // Digest the full canonical coverage before budgeting: the persisted
    // prefix can drop any suffix, but the digest still witnesses it.
    let view_digest: String = canonical::digest(&git_changed_data(
        snapshot,
        &dirty,
        &committed_paths,
        snapshot.complete,
        snapshot.base_complete,
        "",
        &refs,
    ))?
    .iter()
    .map(|byte| format!("{byte:02x}"))
    .collect();
    let mut complete = snapshot.complete;
    let mut base_complete = snapshot.base_complete;
    // The live Git view still carries full base coverage. The event is a
    // bounded preview: in-tree event readers only test whether any base
    // path changed, while view_digest commits to the complete sorted set.
    if committed_paths.len() > MAX_PERSISTED_GIT_PATH_PREVIEW {
        committed_paths.truncate(MAX_PERSISTED_GIT_PATH_PREVIEW);
        base_complete = false;
    }
    let mut data = git_changed_data(
        snapshot,
        &dirty,
        &committed_paths,
        complete,
        base_complete,
        &view_digest,
        &refs,
    );
    while encode_json(&data)?.len() > MAX_EVENT_BYTES {
        if !dirty.is_empty() {
            dirty.truncate(dirty.len() / 2);
        } else if !committed_paths.is_empty() {
            committed_paths.truncate(committed_paths.len() / 2);
            base_complete = false;
        } else {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Git observation identity exceeds its bound",
            ));
        }
        complete = false;
        data = git_changed_data(
            snapshot,
            &dirty,
            &committed_paths,
            complete,
            base_complete,
            &view_digest,
            &refs,
        );
    }
    // Keep the exact committed OID in a generation-scoped ledger before
    // emitting its event. Event retention cannot erase this suppression, and
    // rewinding within the same generation does not redeliver an OID.
    let mut undelivered = Vec::new();
    if snapshot.complete {
        for commit in &snapshot.commits {
            let inserted = tx
                .execute(
                    "INSERT OR IGNORE INTO git_committed_oids(agent, generation, oid)
                     VALUES (?1, ?2, ?3)",
                    params![agent_num, generation, commit.oid],
                )
                .map_err(sql_error!())?;
            if inserted == 1 {
                undelivered.push(commit.clone());
            }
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
            base_deleted: refs.dependency.clone().filter(|_| base_deleted),
        })
    });
    let head_already_seen = previous
        .as_ref()
        .is_some_and(|previous| previous["head"].as_str() == snapshot.head.as_deref());
    let changed = match previous {
        Some(previous) => canonical::digest(&previous)? != canonical::digest(&data)?,
        None => true,
    };
    Ok(GitView {
        data,
        changed,
        head_already_seen,
        undelivered,
        upstream_moved,
    })
}

fn persist_git_observation_events(
    tx: &Transaction<'_>,
    agent_num: i64,
    generation: i64,
    snapshot: &GitSnapshot,
    view: GitView,
    attributed: Vec<&FileChangeHint>,
    events: &mut Vec<Event>,
) -> Result<()> {
    if view.changed {
        events.push(insert_git_event(
            tx,
            agent_num,
            generation,
            snapshot.observed_at,
            "git.changed",
            "git",
            view.data,
        )?);
    }
    if let Some(moved) = view.upstream_moved
        && load_agent_by_num(tx, agent_num)?.is_some_and(|agent| {
            agent.generation == generation && agent.receives_git_base_notices()
        })
    {
        events.push(insert_git_event(
            tx,
            agent_num,
            generation,
            snapshot.observed_at,
            "git.upstream_moved",
            "git",
            json!(moved),
        )?);
    }
    if snapshot.complete {
        for commit in &view.undelivered {
            events.push(insert_git_event(
                tx,
                agent_num,
                generation,
                snapshot.observed_at,
                "git.committed",
                "git",
                bound_git_committed_data(snapshot, commit)?,
            )?);
        }
    }
    for hint in attributed {
        db!(agent_edits::upsert_attributed_edit_tx(
            tx,
            agent_edits::AttributedEdit {
                agent: agent_num,
                generation,
                workspace: &snapshot.workspace,
                path: &hint.path,
                updated_at: hint.ts,
            },
        ));
        events.push(insert_git_event(tx, agent_num, generation, hint.ts, "file.changed", "file",
            json!({"workspace": snapshot.workspace, "path": hint.path, "cause_seq": hint.event_seq}))?);
    }
    Ok(())
}

// Lexical only: filesystem containment and symlink checks belong to the daemon.
fn normalized_native_git_path(workspace: &str, path: &str) -> Result<String> {
    fn portable(value: &str) -> String {
        let value = value.replace('\\', "/");
        if let Some(rest) = value.strip_prefix("//?/UNC/") {
            format!("//{rest}")
        } else {
            value.strip_prefix("//?/").unwrap_or(&value).to_owned()
        }
    }
    fn parts(value: &str) -> Result<Vec<&str>> {
        let mut parts = Vec::new();
        for part in value
            .split('/')
            .filter(|part| !part.is_empty() && *part != ".")
        {
            if part == ".." {
                if parts.pop().is_none() {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "file hint escapes its workspace",
                    ));
                }
            } else {
                parts.push(part);
            }
        }
        Ok(parts)
    }
    let workspace = portable(workspace);
    let path = portable(path);
    let windows = workspace.starts_with("//") || workspace.as_bytes().get(1) == Some(&b':');
    let absolute = path.starts_with('/') || path.as_bytes().get(1) == Some(&b':');
    let base = parts(&workspace)?;
    let candidate = parts(&path)?;
    let relative = if absolute {
        if candidate.len() <= base.len()
            || !base.iter().zip(&candidate).all(|(base, candidate)| {
                if windows {
                    base.eq_ignore_ascii_case(candidate)
                } else {
                    base == candidate
                }
            })
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "native file hint is outside its workspace",
            ));
        }
        candidate[base.len()..].join("/")
    } else {
        candidate.join("/")
    };
    validate_git_path(&relative)?;
    Ok(relative)
}

fn git_path_key(workspace: &str, path: &str) -> String {
    if workspace.starts_with("\\\\")
        || workspace.starts_with("//")
        || workspace.as_bytes().get(1) == Some(&b':')
    {
        path.to_ascii_lowercase()
    } else {
        path.to_owned()
    }
}

fn validate_git_snapshot(snapshot: &GitSnapshot) -> Result<()> {
    require_nonempty(&snapshot.workspace, "Git workspace")?;
    if snapshot
        .upstream_dependency
        .as_ref()
        .is_some_and(|dependency| {
            !dependency.valid()
                || dependency.verified != (dependency.tip.as_ref() == Some(&dependency.base_oid))
        })
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid Git base branch observation",
        ));
    }
    if let Some(upstream) = &snapshot.upstream
        && (upstream.branch().is_none()
            || snapshot.branch.as_deref().is_none_or(|branch| {
                branch.len() > 256
                    || !core::api::valid_diff_path(branch)
                    || upstream.branch() == Some(branch)
            }))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Git upstream observation has an invalid branch or tip",
        ));
    }
    if snapshot.dirty.len() > MAX_PAGE_ENTRIES
        || snapshot.commits.len() > MAX_PAGE_ENTRIES
        || snapshot.clean_paths.len() > MAX_PAGE_ENTRIES
        || snapshot.committed_paths.len() > MAX_PAGE_ENTRIES
        || encode_json(snapshot)?.len() > MAX_PAGE_BYTES
    {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "Git snapshot exceeds its bound",
        ));
    }
    if let Some(head) = &snapshot.head {
        validate_git_oid(head)?;
    }
    if let Some(base) = &snapshot.base_oid {
        validate_git_oid(base)?;
    } else if snapshot.base_complete || !snapshot.committed_paths.is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "unfrozen Git base cannot report complete base coverage or committed paths",
        ));
    }
    for path in &snapshot.committed_paths {
        validate_git_path(path)?;
    }
    if let Some(branch) = &snapshot.branch {
        require_nonempty(branch, "Git branch")?;
    }
    let mut dirty = HashSet::new();
    for status in &snapshot.dirty {
        validate_git_path(&status.path)?;
        require_nonempty(&status.status, "Git path status")?;
        dirty.insert(git_path_key(&snapshot.workspace, &status.path));
        if let Some(path) = &status.original_path {
            validate_git_path(path)?;
            dirty.insert(git_path_key(&snapshot.workspace, path));
        }
    }
    for commit in &snapshot.commits {
        validate_git_oid(&commit.oid)?;
        for path in &commit.paths {
            validate_git_path(path)?;
        }
    }
    for path in &snapshot.clean_paths {
        validate_git_path(path)?;
        if snapshot.complete && dirty.contains(&git_path_key(&snapshot.workspace, path)) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Git path is reported both dirty and clean",
            ));
        }
    }
    Ok(())
}

fn git_history_gap(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    snapshot: &GitSnapshot,
    baseline: Option<&GitBaseline>,
    source: &SourceStateRecord,
) -> Result<Option<Event>> {
    let moved = baseline.is_none_or(|old| old.head != snapshot.head);
    if baseline.is_some()
        && (snapshot.history_complete && !snapshot.history_gap || !moved && source.gap_id.is_some())
    {
        return Ok(None);
    }
    let from = baseline.and_then(|old| old.head.as_deref());
    let anchor = baseline
        .map(|old| old.updated_at.to_string())
        .unwrap_or_else(|| "missing".to_owned());
    let gap_id = format!(
        "git-history:a{agent}#{generation}:{anchor}:{}:{}",
        from.unwrap_or("unborn"),
        snapshot.head.as_deref().unwrap_or("unborn")
    );
    if source.gap_id.as_deref() == Some(gap_id.as_str()) {
        return Ok(None);
    }
    let data = json!({
        "gap_id": gap_id, "agent_id": format_agent_id(agent), "generation": generation,
        "source": GIT_SOURCE, "families": ["git"],
        "reason": if baseline.is_none() { "initial_baseline" } else { "history_gap" },
        "from": from, "to": snapshot.head,
    });
    let digest = canonical::digest(&data)?;
    let event = insert_git_event(
        tx,
        agent,
        generation,
        snapshot.observed_at,
        "source.gap",
        "git",
        data,
    )?;
    db!(source_state::record_git_observation_gap(
        tx,
        source_state::GitObservationGap {
            id: &gap_id,
            digest: digest.as_slice(),
            from,
            to: snapshot.head.as_deref(),
            seq: event.seq,
            agent,
            generation,
        }
    ));
    Ok(Some(event))
}

fn insert_git_event(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
    ts: i64,
    kind: &str,
    family: &str,
    data: Value,
) -> Result<Event> {
    insert_event(
        tx,
        EventInsert {
            ts,
            kind,
            family: Some(family),
            agent: Some(agent),
            generation: Some(generation),
            source: GIT_SOURCE,
            native_id: None,
            cursor: None,
            payload_digest: None,
            subject: event_subject_for_generation(tx, agent, generation)?,
            cause: None,
            data,
        },
    )
}

impl Store {
    #[expect(
        clippy::too_many_arguments,
        reason = "One Git commit carries the source and workspace checkpoint boundaries"
    )]
    pub fn record_git_observation(
        &mut self,
        agent: &str,
        generation: i64,
        snapshot: &GitSnapshot,
        hints: &[FileChangeHint],
        through: u64,
        now: i64,
        checkpoint: bool,
    ) -> Result<Vec<Event>> {
        self.ensure_writer_healthy()?;
        let result = self.record_git_observation_inner(
            agent, generation, snapshot, hints, through, now, checkpoint,
        );
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn git_baseline(&self, workspace: &str) -> Result<Option<GitBaseline>> {
        require_nonempty(workspace, "Git workspace")?;
        load_git_baseline(&self.connection, workspace)
    }

    pub fn git_cursor(&self, agent: &str, generation: i64) -> Result<u64> {
        retained_git_workspace(&self.connection, agent, generation)?;
        let source = require_git_source(&self.connection, parse_agent_id(agent)?, generation)?;
        git_source_cursor(&source)
    }

    pub fn git_hint_page(
        &self,
        agent: &str,
        generation: i64,
        after: u64,
        limit: usize,
    ) -> Result<GitHintPage> {
        retained_git_workspace(&self.connection, agent, generation)?;
        require_git_source(&self.connection, parse_agent_id(agent)?, generation)?;
        validate_limit(limit)?;
        scan_git_hints(
            &self.connection,
            agent,
            generation,
            after,
            self.high_water()?,
            limit,
        )
    }

    /// Cleanup candidates include retained provenance from every Agent generation.
    pub fn git_edit_paths(&self, workspace: &str, limit: usize) -> Result<(Vec<String>, bool)> {
        require_nonempty(workspace, "Git workspace")?;
        validate_limit(limit)?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT DISTINCT path FROM agent_edits WHERE workspace = ?1
             ORDER BY path LIMIT ?2",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![workspace, limit as i64 + 1], |row| row.get(0))
            .map_err(sql_error!())?;
        let mut paths = rows
            .collect::<rusqlite::Result<Vec<String>>>()
            .map_err(sql_error!())?;
        let complete = paths.len() <= limit;
        paths.truncate(limit);
        Ok((paths, complete))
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
        if let Some(path) = after_path {
            validate_git_path(path)?;
        }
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
            if !matches!(health, "ok" | "slow" | "stale" | "error") {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "Git source health must be ok, slow, stale, or error",
                ));
            }
            let agent_num = parse_agent_id(agent)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let current = load_agent_by_num(&tx, agent_num)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Git source Agent was not found"))?;
            if generation <= 0 || generation > current.generation {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "Git source generation is not committed",
                ));
            }
            let source = require_git_source(&tx, agent_num, generation)?;
            if closed
                && last_pending_git_hint(&tx, agent_num, generation, git_source_cursor(&source)?)?
                    .is_some()
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Git source still has unconsumed native file-change hints",
                ));
            }
            let closing_workspace = closed
                .then(|| retained_git_workspace(&tx, agent, generation))
                .transpose()?;
            let events = write_git_source_status_tx(
                &tx, agent_num, generation, &source, health, closed, now,
            )?
            .into_iter()
            .collect();
            let retire_workspace = if let Some(workspace) = closing_workspace {
                let shared: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM source_state s JOIN agents a ON a.id=s.agent
                     WHERE s.source='git' AND s.state='open' AND COALESCE(
                       (SELECT json_extract(e.data,'$.workspace') FROM events e
                        WHERE e.agent=s.agent AND e.generation=s.generation AND e.kind='source.opened'
                          AND json_extract(e.data,'$.source')='git' ORDER BY e.seq DESC LIMIT 1),
                       CASE WHEN s.generation=a.generation THEN a.workspace END)=?1)",
                    [&workspace], |row| row.get(0),
                ).map_err(sql_error!())?;
                (!shared).then_some(workspace)
            } else {
                None
            };
            commit_transaction(tx, &self.write_faulted)?;
            if let Some(workspace) = retire_workspace {
                self.git_observed_at.remove(&workspace);
            }
            Ok(events)
        })();
        self.fault_on_persistence_error(&result);
        result
    }
}

fn retained_git_workspace(connection: &Connection, agent: &str, generation: i64) -> Result<String> {
    let agent_num = parse_agent_id(agent)?;
    let current = load_agent_by_num(connection, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Git observation Agent was not found"))?;
    if generation <= 0 || generation > current.generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "Git generation is not committed",
        ));
    }
    let opened: Option<String> = connection.query_row(
        "SELECT data FROM events WHERE agent = ?1 AND generation = ?2 AND kind = 'source.opened'
         AND json_extract(data, '$.source') = 'git' ORDER BY seq DESC LIMIT 1",
        params![agent_num, generation], |row| row.get(0),
    ).optional().map_err(sql_error!())?;
    if let Some(opened) = opened {
        return decode_json(&opened)?
            .get("workspace")
            .and_then(Value::as_str)
            .filter(|workspace| !workspace.trim().is_empty())
            .map(ToOwned::to_owned)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Git source has no retained workspace",
                )
            });
    }
    if generation == current.generation {
        return current
            .workspace
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Git workspace is missing"));
    }
    Err(Error::new(
        ErrorCode::SourceIntegrity,
        "historical Git workspace evidence is unavailable",
    ))
}

fn git_interval_gap_covers(
    connection: &Connection,
    agent: i64,
    generation: i64,
    source: &SourceStateRecord,
    cursor: u64,
    through: u64,
    family: &str,
) -> Result<bool> {
    if source.gap_from.as_deref() != Some(cursor.to_string().as_str())
        || source.gap_to.as_deref() != Some(through.to_string().as_str())
    {
        return Ok(false);
    }
    let Some(seq) = source.gap_seq else {
        return Ok(false);
    };
    let data: Option<String> = connection.query_row(
        "SELECT data FROM events WHERE seq = ?1 AND agent = ?2 AND generation = ?3 AND kind = 'source.gap'",
        params![seq, agent, generation], |row| row.get(0),
    ).optional().map_err(sql_error!())?;
    let Some(data) = data else {
        return Ok(false);
    };
    let data = decode_json(&data)?;
    Ok(
        data.get("source").and_then(Value::as_str) == Some(GIT_SOURCE)
            && data.get("gap_id").and_then(Value::as_str) == source.gap_id.as_deref()
            && data
                .get("families")
                .and_then(Value::as_array)
                .is_some_and(|families| {
                    families.iter().any(|value| value.as_str() == Some(family))
                })
            && source.gap_digest.as_deref() == Some(canonical::digest(&data)?.as_slice()),
    )
}

fn last_pending_git_hint(
    connection: &Connection,
    agent: i64,
    generation: i64,
    cursor: u64,
) -> Result<Option<i64>> {
    // Persisted native hints remain authoritative after their family changes owner.
    connection
        .query_row(
            "SELECT MAX(e.seq) FROM events e
            WHERE e.agent = ?1 AND e.generation = ?2 AND e.seq > ?3 AND e.family = 'tool'
              AND e.kind = 'tool.completed' AND e.native_id IS NOT NULL
              AND e.source NOT IN ('git', 'os', 'daemon')
              AND json_extract(e.data, '$.tool') = 'fileChange'
              AND json_extract(e.data, '$.status') = 'completed'
              AND (CASE WHEN json_type(e.data, '$.changed_paths') = 'array'
                        THEN json_array_length(e.data, '$.changed_paths') > 0 ELSE 0 END
                   OR json_type(e.data, '$.changed_paths_truncated') = 'true'
                   OR json_type(e.data, '$.redacted') = 'true')",
            params![agent, generation, git_sequence(cursor)?],
            |row| row.get(0),
        )
        .map_err(sql_error!())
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

fn require_git_source(
    connection: &Connection,
    agent: i64,
    generation: i64,
) -> Result<SourceStateRecord> {
    let count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM source_owners WHERE agent = ?1 AND generation = ?2
         AND family IN ('git', 'file') AND source = 'git' AND mechanism = 'git'",
            params![agent, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if count != 2 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Git/file ownership was not committed before observation",
        ));
    }
    load_source_state(connection, agent, generation, GIT_SOURCE)?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Git source state is missing"))
}

fn git_source_cursor(source: &SourceStateRecord) -> Result<u64> {
    source
        .cursor
        .as_deref()
        .unwrap_or("0")
        .parse::<u64>()
        .map_err(|_| Error::new(ErrorCode::Internal, "invalid stored Git hint cursor"))
}

fn load_git_baseline(connection: &Connection, workspace: &str) -> Result<Option<GitBaseline>> {
    connection
        .prepare_cached("SELECT head, updated_at FROM git_workspaces WHERE workspace = ?1")
        .map_err(sql_error!())?
        .query_row([workspace], |row| {
            Ok(GitBaseline {
                head: row.get(0)?,
                updated_at: row.get(1)?,
            })
        })
        .optional()
        .map_err(sql_error!())
}

fn git_sequence(seq: u64) -> Result<i64> {
    i64::try_from(seq).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "Git cursor exceeds signed 64-bit event sequence",
        )
    })
}

fn is_native_file_hint(event: &Event) -> bool {
    event.kind == "tool.completed"
        && event.native_id.is_some()
        && event.data.get("tool").and_then(Value::as_str) == Some("fileChange")
        && event.data.get("status").and_then(Value::as_str) == Some("completed")
        && (event
            .data
            .get("changed_paths")
            .and_then(Value::as_array)
            .is_some_and(|paths| !paths.is_empty())
            || event
                .data
                .get("changed_paths_truncated")
                .and_then(Value::as_bool)
                == Some(true)
            || event.data.get("redacted").and_then(Value::as_bool) == Some(true))
}

fn scan_git_hints(
    connection: &Connection,
    agent: &str,
    generation: i64,
    after: u64,
    through: i64,
    limit: usize,
) -> Result<GitHintPage> {
    let after = git_sequence(after)?;
    if after > through {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Git cursor exceeds committed high-water",
        ));
    }
    let mut statement = connection
        .prepare(
            "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
         FROM events INDEXED BY events_git_hints WHERE seq > ?1 AND seq <= ?2
           AND agent = ?4 AND generation = ?5 AND kind = 'tool.completed'
           AND native_id IS NOT NULL AND source NOT IN ('git', 'os', 'daemon')
           AND json_extract(data, '$.tool') = 'fileChange'
           AND json_extract(data, '$.status') = 'completed'
           AND (CASE WHEN json_type(data, '$.changed_paths') = 'array'
                     THEN json_array_length(data, '$.changed_paths') > 0 ELSE 0 END
                OR json_type(data, '$.changed_paths_truncated') = 'true'
                OR json_type(data, '$.redacted') = 'true')
         ORDER BY seq LIMIT ?3",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(
            params![
                after,
                through,
                limit as i64,
                parse_agent_id(agent)?,
                generation
            ],
            event_record_from_row,
        )
        .map_err(sql_error!())?;
    let mut scanned = Vec::new();
    for row in rows {
        scanned.push(event_from_record(row.map_err(sql_error!())?)?);
    }
    let rows_read = scanned.len();
    enforce_page_bytes(&mut scanned)?;
    // A short, untrimmed matching page proves the rest of this interval has
    // no hints. A full or byte-trimmed page advances only through its tail.
    let boundary = if rows_read < limit && scanned.len() == rows_read {
        through
    } else {
        scanned.last().map_or(after, |event| event.seq)
    };
    scanned.retain(|event| {
        event.agent.as_deref() == Some(agent)
            && event.generation == Some(generation)
            && event.source != GIT_SOURCE
            && event.source != PROCESS_SOURCE
            && event.source != "daemon"
            && is_native_file_hint(event)
    });
    Ok(GitHintPage {
        events: scanned,
        through: boundary as u64,
    })
}

fn load_native_git_hint(
    connection: &Connection,
    agent: i64,
    generation: i64,
    seq: u64,
) -> Result<Event> {
    let record = connection
        .query_row(
            "SELECT e.seq, e.ts, e.kind, e.agent, e.generation, e.source, e.native_id, e.data, e.subject, e.cause
         FROM events e
         WHERE e.seq = ?1 AND e.agent = ?2 AND e.generation = ?3 AND e.family = 'tool'
           AND e.source NOT IN ('git', 'os', 'daemon') AND e.native_id IS NOT NULL",
            params![git_sequence(seq)?, agent, generation],
            event_record_from_row,
        )
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "file hint has no exact authoritative native event",
            )
        })?;
    let event = event_from_record(record)?;
    if !is_native_file_hint(&event)
        || event.data.get("redacted").and_then(Value::as_bool) == Some(true)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "file hint is not a completed native file change",
        ));
    }
    Ok(event)
}

fn validate_git_path(path: &str) -> Result<()> {
    if path.is_empty()
        || path.starts_with('/')
        || path.contains('\\')
        || path.contains('\0')
        || path.contains(':')
        || path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Git path must be normalized and workspace-relative",
        ));
    }
    Ok(())
}
