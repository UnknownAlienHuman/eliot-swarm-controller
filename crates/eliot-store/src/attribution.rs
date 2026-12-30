//! Generation-scoped advisory path claims and worker discovery.

use super::coordination::{Sender, parse_sender};
use super::{
    Change, Error, Result, Store, decode_json, enforce_page_bytes, insert_daemon_event,
    load_agent_by_num, parse_enum,
};
use eliot_core::ErrorCode;
use eliot_core::{
    AgentState,
    api::{
        ClaimConflict, ClaimListRequest, ClaimListResponse, ClaimReleaseRequest,
        ClaimReleaseResponse, ClaimSetRequest, ClaimSetResponse, ClaimView, MAX_CLAIMS_PER_AGENT,
        MAX_WHO_TASKS, MAX_WHO_WORKERS, WhoTaskCommit, claim_globs_overlap_normalized,
        normalize_claim_glob,
    },
    parse_agent_id,
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::json;
use std::collections::HashMap;

/// Conflict and list scans stop here; responses truncate honestly above it.
const CLAIM_SCAN_ROWS: i64 = 1_001;
const CLAIM_EXPIRY_PURGE_ROWS: i64 = 1_000;

pub(super) fn delete_agent_tree_claims_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM claims WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

/// One current non-terminal Agent in `who` scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WhoWorkerRow {
    pub id: String,
    pub num: i64,
    pub generation: i64,
    pub state: AgentState,
    pub project: String,
    pub workspace: Option<String>,
    pub chat: bool,
}

pub struct WhoAttemptRow {
    pub attempt: eliot_core::api::WhoAttempt,
    pub workspace: Option<String>,
    pub base_oid: Option<String>,
}

/// Registered Git binding and retained Task scope for one bounded `who` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WhoTaskAttributionRow {
    pub attribution: WhoTaskCommit,
    pub checkout: String,
    pub repo_common_dir: String,
    pub candidates: Vec<WhoTaskCommitCandidate>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WhoTaskCommitCandidate {
    pub generation: i64,
    pub oid: String,
}

impl Store {
    /// List live claims in scope: current generation, non-terminal holder,
    /// unexpired. Read-only.
    pub fn claim_list(
        &self,
        principal: &str,
        request: &ClaimListRequest,
        now: i64,
    ) -> Result<ClaimListResponse> {
        request.validate()?;
        let (project, agent) = self.resolve_claim_scope(principal, request)?;
        let mut claims = Self::live_claims(
            &self.connection,
            project.as_deref(),
            agent,
            now,
            CLAIM_SCAN_ROWS,
            false,
            principal == "owner",
        )?;
        let scan_capped = claims.len() >= CLAIM_SCAN_ROWS as usize;
        claims.truncate((CLAIM_SCAN_ROWS - 1) as usize);
        let before_bytes = claims.len();
        enforce_page_bytes(&mut claims)?;
        let truncated = scan_capped || claims.len() != before_bytes;
        let response = ClaimListResponse { claims, truncated };
        Ok(response)
    }

    /// Resolve the Attempt before using the registered-project roster and
    /// claim reads. The caller cannot widen the project filter.
    pub fn attempt_who_project(
        &self,
        scope: &eliot_core::CommandScope,
        project: Option<&str>,
    ) -> Result<String> {
        super::task_attempts::require_current_task_scope_on(&self.connection, scope)?;
        let actual: String = self
            .connection
            .query_row(
                "SELECT project_id FROM tasks WHERE id=?1",
                [&scope.task],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if project.is_some_and(|p| p != actual) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Attempt can only list its own project",
            ));
        }
        Ok(actual)
    }

    pub fn who_attempts(
        &self,
        principal: &str,
        project: Option<&str>,
    ) -> Result<(Vec<WhoAttemptRow>, bool)> {
        let project = self.resolve_who_scope(principal, project)?;
        let mut query = self.connection.prepare(&format!(
            "SELECT t.id,t.project_id,t.rev,t.gen,a.attempt_id,json_extract(a.route_binding_json,'$.route_id'),
                    CASE WHEN c.workspace_state='ready' THEN json_extract(c.workspace_json,'$.worktree_path') END,
                    json_extract(c.workspace_json,'$.base_oid'),a.role,t.status,t.held_reason
             {}
             LEFT JOIN task_custody_with_workspace c ON c.attempt_id=a.attempt_id
             WHERE (?1 IS NULL OR t.project_id=?1)
             ORDER BY t.id LIMIT ?2", super::coordination::TASK_PEERS
        )).map_err(sql_error!())?;
        let limit = i64::try_from(MAX_WHO_TASKS + 1).unwrap_or(i64::MAX);
        let mut peers = query.query(params![project, limit]).map_err(sql_error!())?;
        let mut rows = Vec::new();
        while let Some(r) = peers.next().map_err(sql_error!())? {
            if !super::coordination::peer_role_matches(r)? {
                continue;
            }
            rows.push(WhoAttemptRow {
                attempt: eliot_core::api::WhoAttempt {
                    task: db!(r.get(0)),
                    project: db!(r.get(1)),
                    rev: db!(r.get(2)),
                    r#gen: db!(r.get(3)),
                    attempt_id: db!(r.get(4)),
                    route: db!(r.get(5)),
                    changed_paths: Vec::new(),
                    paths_complete: false,
                },
                workspace: db!(r.get(6)),
                base_oid: db!(r.get(7)),
            });
        }
        let truncated = rows.len() > MAX_WHO_TASKS;
        rows.truncate(MAX_WHO_TASKS);
        Ok((rows, truncated))
    }

    /// Current non-terminal Agents in `who` scope, oldest first, with a
    /// truncation flag instead of a cursor: the owner narrows by project.
    pub fn who_workers(
        &self,
        principal: &str,
        project: Option<&str>,
    ) -> Result<(Vec<WhoWorkerRow>, bool)> {
        let scope = self.resolve_who_scope(principal, project)?;
        // Registered Agents retain both the Project ID and the checkout scope.
        // An Owner selecting a Project by ID must see that Project's roster.
        let mut statement = self
            .connection
            .prepare(
                "SELECT id, generation, state, COALESCE(?1, project_scope, project), workspace, chat FROM agents
                 WHERE state NOT IN ('stopped','failed','lost')
                   AND (?1 IS NULL OR COALESCE(project_scope, project) = ?1
                        OR (?3 AND project = ?1 AND EXISTS (
                            SELECT 1 FROM project_registrations r WHERE r.id = ?1)))
                 ORDER BY id ASC LIMIT ?2",
            )
            .map_err(sql_error!())?;
        let limit = i64::try_from(MAX_WHO_WORKERS + 1).unwrap_or(i64::MAX);
        let rows = statement
            .query_map(params![scope, limit, principal == "owner"], |row| {
                let num: i64 = row.get(0)?;
                let state: String = row.get(2)?;
                Ok((
                    num,
                    row.get(1)?,
                    state,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<(i64, i64, String, String, Option<String>, bool)>>>()
            .map_err(sql_error!())?;
        let truncated = rows.len() > MAX_WHO_WORKERS;
        let mut workers = Vec::with_capacity(rows.len().min(MAX_WHO_WORKERS));
        for (num, generation, state, project, workspace, chat) in
            rows.into_iter().take(MAX_WHO_WORKERS)
        {
            workers.push(WhoWorkerRow {
                id: format!("a{num}"),
                num,
                generation,
                state: parse_enum(&state, "Agent state")?,
                project,
                workspace,
                chat,
            });
        }
        Ok((workers, truncated))
    }

    /// Read bounded Task scopes and exact retained commit candidates for
    /// attribution. Git trailers are verified by the Router against these
    /// object IDs before they are returned to the caller.
    pub fn who_task_attributions(
        &self,
        principal: &str,
        project: Option<&str>,
    ) -> Result<(Vec<WhoTaskAttributionRow>, bool)> {
        let project = self.resolve_who_scope(principal, project)?;
        let limit = i64::try_from(MAX_WHO_TASKS + 1).unwrap_or(i64::MAX);
        let mut statement = self
            .connection
            .prepare(
                "SELECT t.id,t.project_id,t.scope,r.checkout,r.repo_common_dir
             FROM tasks t JOIN project_registrations r ON r.id=t.project_id
             WHERE (?1 IS NULL OR t.project_id=?1)
             ORDER BY t.updated_at DESC,t.id ASC LIMIT ?2",
            )
            .map_err(sql_error!())?;
        let tasks = statement
            .query_map(params![project, limit], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let truncated = tasks.len() > MAX_WHO_TASKS;
        let mut rows = Vec::with_capacity(tasks.len().min(MAX_WHO_TASKS));
        for (task, task_project, scope, checkout, repo_common_dir) in
            tasks.into_iter().take(MAX_WHO_TASKS)
        {
            rows.push(WhoTaskAttributionRow {
                attribution: WhoTaskCommit {
                    task,
                    project: task_project,
                    scope: serde_json::from_value(decode_json(&scope)?).map_err(|_| {
                        Error::new(ErrorCode::Internal, "invalid retained Task scope")
                    })?,
                    commits: Vec::new(),
                },
                checkout,
                repo_common_dir,
                candidates: Vec::new(),
            });
        }
        let mut wip = self
            .connection
            .prepare_cached(
                "SELECT i.gen,json_extract(i.wip_json,'$.commit'),
                            json_extract(c.workspace_json,'$.repo_common_dir')
                 FROM task_runtime_intents i
                 JOIN task_custody_with_workspace c USING (task_id, gen, attempt_id)
                 WHERE i.task_id=?1 AND i.kind='stop' AND i.state='confirmed_absent'
                   AND i.wip_json IS NOT NULL AND c.workspace_json IS NOT NULL
                 ORDER BY i.gen DESC,i.updated_at DESC,i.op_id DESC LIMIT 1",
            )
            .map_err(sql_error!())?;
        let mut merged = self
            .connection
            .prepare_cached(
                "SELECT s.gen,t.merged_oid,s.common_dir FROM tasks t
                 JOIN integration_steps s ON s.task_id=t.id AND s.new_oid=t.merged_oid
                   AND s.kind='push_main' AND s.state='done' AND s.outcome='published'
                 WHERE t.id=?1 AND t.merged_oid IS NOT NULL
                 ORDER BY s.gen DESC,s.updated_at DESC,s.id DESC LIMIT 1",
            )
            .map_err(sql_error!())?;
        for row in &mut rows {
            let registered = eliot_core::workspace_path_key(&row.repo_common_dir);
            for query in [&mut wip, &mut merged] {
                let candidate = query
                    .query_row([&row.attribution.task], |result| {
                        Ok((
                            result.get::<_, i64>(0)?,
                            result.get::<_, String>(1)?,
                            result.get::<_, String>(2)?,
                        ))
                    })
                    .optional()
                    .map_err(sql_error!())?;
                if let Some((generation, oid, common_dir)) = candidate
                    && eliot_core::workspace_path_key(&common_dir) == registered
                {
                    row.candidates
                        .push(WhoTaskCommitCandidate { generation, oid });
                }
            }
        }
        Ok((rows, truncated))
    }

    /// Non-terminal Agent counts per admitted workspace, across all
    /// projects: a worktree is singly owned only when exactly one
    /// non-terminal Agent admits it.
    pub fn workspace_owner_counts(&self) -> Result<HashMap<String, i64>> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT workspace, COUNT(*) FROM agents
                 WHERE workspace IS NOT NULL
                   AND state NOT IN ('stopped','failed','lost')
                 GROUP BY workspace",
            )
            .map_err(sql_error!())?;
        statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<HashMap<_, _>>>()
            .map_err(sql_error!())
    }

    /// The digest compares a single exact admitted path while holding the
    /// Store lock. Stop at the second live owner, which proves it is shared.
    pub fn workspace_singly_owned(&self, workspace: &str) -> Result<bool> {
        self.connection
            .query_row(
                "SELECT COUNT(*) = 1 FROM (
                 SELECT 1 FROM agents WHERE workspace = ?1
                   AND state NOT IN ('stopped','failed','lost') LIMIT 2
             )",
                [workspace],
                |row| row.get(0),
            )
            .map_err(sql_error!())
    }

    pub(super) fn coordination_agent(
        &self,
        principal: &str,
        agent: Option<&str>,
    ) -> Result<eliot_core::Agent> {
        match parse_sender(principal, "coordination")? {
            Sender::Owner => {
                let Some(agent) = agent else {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "Owner must name the Agent explicitly",
                    ));
                };
                let num = parse_agent_id(agent)?;
                load_agent_by_num(&self.connection, num)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, format!("Agent {agent} was not found"))
                })
            }
            Sender::Agent {
                num,
                id,
                generation,
            } => {
                if agent.is_some_and(|target| target != id) {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "Agents may only target themselves",
                    ));
                }
                load_current_claim_agent(&self.connection, num, generation)
            }
        }
    }

    fn resolve_claim_scope(
        &self,
        principal: &str,
        request: &ClaimListRequest,
    ) -> Result<(Option<String>, Option<i64>)> {
        let project = self.resolve_who_scope(principal, request.project.as_deref())?;
        let Some(name) = request.agent.as_deref() else {
            return Ok((project, None));
        };
        let num = parse_agent_id(name)?;
        let agent = load_agent_by_num(&self.connection, num)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, format!("Agent {name} was not found"))
        })?;
        if project
            .as_deref()
            .is_some_and(|p| p != agent.project_scope())
        {
            return Err(Error::new(
                if principal == "owner" {
                    ErrorCode::Invalid
                } else {
                    ErrorCode::NotAllowed
                },
                "Agent is outside the selected project",
            ));
        }
        Ok((project, Some(num)))
    }

    fn resolve_who_scope(&self, principal: &str, project: Option<&str>) -> Result<Option<String>> {
        if project.is_some_and(|project| project.trim().is_empty()) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "who project filter is invalid",
            ));
        }
        match parse_sender(principal, "coordination")? {
            Sender::Owner => Ok(project.map(str::to_owned)),
            Sender::Agent {
                num, generation, ..
            } => {
                let current = load_current_claim_agent(&self.connection, num, generation)?;
                if project.is_some_and(|project| project != current.project_scope()) {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "Agents read only their own project workers",
                    ));
                }
                Ok(Some(current.project_scope().to_owned()))
            }
        }
    }

    fn live_claims(
        connection: &rusqlite::Connection,
        project: Option<&str>,
        agent: Option<i64>,
        now: i64,
        limit: i64,
        include_terminal: bool,
        include_registered_project: bool,
    ) -> Result<Vec<ClaimView>> {
        let mut statement = connection
            .prepare(
                "SELECT c.agent, c.generation, c.glob, c.note, c.expires_at, c.created_at
                 FROM claims c JOIN agents a ON a.id = c.agent
                 WHERE c.expires_at > ?1
                   AND c.generation = a.generation
                   AND (?5 OR a.state NOT IN ('stopped','failed','lost'))
                   AND (?2 IS NULL OR COALESCE(a.project_scope, a.project) = ?2
                        OR (?6 AND a.project = ?2 AND EXISTS (
                            SELECT 1 FROM project_registrations r WHERE r.id = ?2)))
                   AND (?3 IS NULL OR c.agent = ?3)
                 ORDER BY c.agent ASC, c.glob ASC LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![
                    now,
                    project,
                    agent,
                    limit,
                    include_terminal,
                    include_registered_project
                ],
                |row| {
                    let num: i64 = row.get(0)?;
                    Ok(ClaimView {
                        agent: format!("a{num}"),
                        generation: row.get(1)?,
                        glob: row.get(2)?,
                        note: row.get(3)?,
                        expires_at: row.get(4)?,
                        created_at: row.get(5)?,
                    })
                },
            )
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<ClaimView>>>()
            .map_err(sql_error!())?;
        Ok(rows)
    }

    pub fn claim_set(
        &mut self,
        principal: &str,
        request: &ClaimSetRequest,
        now: i64,
    ) -> Result<Change<ClaimSetResponse>> {
        request.validate()?;
        let glob = normalize_claim_glob(&request.glob)?;
        let target = self.coordination_agent(principal, request.agent.as_deref())?;
        if target.state.is_terminal() {
            return Err(Error::new(
                ErrorCode::BadState,
                "claims release on terminal state and cannot start there",
            ));
        }
        let ttl_secs = request.effective_ttl_secs();
        self.task_write(|tx| {
            super::project_assignment::authorize_coordination(
                tx,
                principal,
                Some(parse_agent_id(&target.id)?),
            )?;
            let (target_num, expires_at) =
                Self::admit_claim_row(tx, &target, &glob, request.note.as_deref(), ttl_secs, now)?;
            let (conflicts, truncated) =
                Self::scan_claim_conflicts(tx, target.project_scope(), &target.id, &glob, now)?;
            let event = insert_daemon_event(
                tx,
                now,
                "claim.changed",
                "coordination",
                Some(target_num),
                Some(target.generation),
                json!({
                    "agent": target.id,
                    "generation": target.generation,
                    "glob": glob,
                    "live": true,
                }),
            )?;
            let value = ClaimSetResponse {
                agent: target.id.clone(),
                generation: target.generation,
                glob,
                note: request.note.clone(),
                expires_at,
                admitted_at: now,
                conflicts,
                truncated,
            };
            Ok(Change {
                value,
                events: vec![event],
            })
        })
    }

    /// Insert or refresh one live claim row after purging expired rows,
    /// dropping the holder's prior-generation rows and enforcing the
    /// per-generation cap. Returns the holder number and the new expiry.
    fn admit_claim_row(
        tx: &Transaction<'_>,
        target: &eliot_core::Agent,
        glob: &str,
        note: Option<&str>,
        ttl_secs: u64,
        now: i64,
    ) -> Result<(i64, i64)> {
        let target_num = parse_agent_id(&target.id)?;
        purge_expired_claims_tx(tx, now)?;
        db!(tx.execute(
            "DELETE FROM claims WHERE agent = ?1 AND generation != ?2",
            params![target_num, target.generation],
        ));
        let live: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM claims
                 WHERE agent = ?1 AND generation = ?2 AND expires_at > ?3 AND glob != ?4",
                params![target_num, target.generation, now, glob],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if live >= i64::try_from(MAX_CLAIMS_PER_AGENT).unwrap_or(i64::MAX) {
            return Err(Error::new(
                ErrorCode::ClaimLimit,
                format!(
                    "Agent {} already holds {MAX_CLAIMS_PER_AGENT} live claims",
                    target.id
                ),
            ));
        }
        let ttl_ms = i64::try_from(ttl_secs)
            .unwrap_or(i64::MAX)
            .saturating_mul(1_000);
        let expires_at = now.saturating_add(ttl_ms);
        db!(tx.execute(
            "INSERT INTO claims(agent, generation, glob, note, expires_at, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(agent, generation, glob) DO UPDATE SET
                 note = excluded.note, expires_at = excluded.expires_at",
            params![target_num, target.generation, glob, note, expires_at, now],
        ));
        Ok((target_num, expires_at))
    }

    /// Live claims of other Agents in the project that overlap `glob`. The
    /// scan stops at `CLAIM_SCAN_ROWS` rows and the report at
    /// `MAX_WHO_WORKERS` entries; `truncated` tells the caller a cap
    /// engaged instead of silently dropping holders. Both sides are already
    /// normalized — `glob` at admission, candidates at their admission —
    /// so the overlap check skips re-normalization per candidate.
    fn scan_claim_conflicts(
        tx: &Transaction<'_>,
        project: &str,
        holder: &str,
        glob: &str,
        now: i64,
    ) -> Result<(Vec<ClaimConflict>, bool)> {
        let candidates =
            Self::live_claims(tx, Some(project), None, now, CLAIM_SCAN_ROWS, false, false)?;
        let mut truncated = candidates.len() >= CLAIM_SCAN_ROWS as usize;
        let mut conflicts = Vec::new();
        for candidate in candidates {
            if candidate.agent == holder {
                continue;
            }
            if !claim_globs_overlap_normalized(glob, &candidate.glob) {
                continue;
            }
            if conflicts.len() >= MAX_WHO_WORKERS {
                truncated = true;
                break;
            }
            conflicts.push(ClaimConflict {
                agent: candidate.agent,
                generation: candidate.generation,
                glob: candidate.glob,
            });
        }
        Ok((conflicts, truncated))
    }

    pub fn claim_release(
        &mut self,
        principal: &str,
        request: &ClaimReleaseRequest,
        now: i64,
    ) -> Result<Change<ClaimReleaseResponse>> {
        request.validate()?;
        let glob = normalize_claim_glob(&request.glob)?;
        let target = self.coordination_agent(principal, request.agent.as_deref())?;
        let target_num = parse_agent_id(&target.id)?;
        self.task_write(|tx| {
            super::project_assignment::authorize_coordination(tx, principal, Some(target_num))?;
            purge_expired_claims_tx(tx, now)?;
            db!(tx.execute(
                "DELETE FROM claims WHERE agent = ?1 AND generation != ?2",
                params![target_num, target.generation],
            ));
            let removed = db!(tx.execute(
                "DELETE FROM claims WHERE agent = ?1 AND generation = ?2 AND glob = ?3",
                params![target_num, target.generation, glob],
            ));
            let events = if removed == 0 {
                Vec::new()
            } else {
                vec![insert_daemon_event(
                    tx,
                    now,
                    "claim.changed",
                    "coordination",
                    Some(target_num),
                    Some(target.generation),
                    json!({
                        "agent": target.id,
                        "generation": target.generation,
                        "glob": glob,
                        "live": false,
                    }),
                )?]
            };
            let value = ClaimReleaseResponse {
                agent: target.id.clone(),
                generation: target.generation,
                glob,
                released: removed,
            };
            Ok(Change { value, events })
        })
    }
}

/// Move all live exact-generation claims without renewing TTL or overwriting B.
pub(super) fn transfer_claims_tx(
    tx: &Transaction<'_>,
    from: &eliot_core::Agent,
    to: &eliot_core::Agent,
    policy: &eliot_core::SecretPolicy,
    now: i64,
    events: &mut Vec<eliot_core::Event>,
) -> Result<(Vec<String>, Vec<ClaimConflict>, bool)> {
    purge_expired_claims_tx(tx, now)?;
    let from_num = parse_agent_id(&from.id)?;
    let to_num = parse_agent_id(&to.id)?;
    let claims = Store::live_claims(
        tx,
        Some(from.project_scope()),
        Some(from_num),
        now,
        MAX_CLAIMS_PER_AGENT as i64 + 1,
        true,
        false,
    )?;
    let destination = Store::live_claims(
        tx,
        Some(to.project_scope()),
        Some(to_num),
        now,
        MAX_CLAIMS_PER_AGENT as i64 + 1,
        false,
        false,
    )?;
    if claims.len() + destination.len() > MAX_CLAIMS_PER_AGENT {
        return Err(Error::new(
            ErrorCode::ClaimLimit,
            "handoff exceeds destination claim limit",
        ));
    }
    let mut moved = Vec::new();
    for claim in claims {
        if destination
            .iter()
            .any(|existing| existing.glob == claim.glob)
        {
            return Err(Error::new(
                ErrorCode::BadState,
                "destination already holds this exact claim",
            ));
        }
        if policy.contains_text(&claim.glob) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "claim identity contains a known secret",
            ));
        }
        tx.execute(
            "DELETE FROM claims WHERE agent=?1 AND generation=?2 AND glob=?3",
            params![from_num, from.generation, claim.glob],
        )
        .map_err(sql_error!())?;
        // Expired destination rows with this primary key do not own a live claim.
        tx.execute(
            "DELETE FROM claims WHERE agent=?1 AND generation=?2 AND glob=?3 AND expires_at<=?4",
            params![to_num, to.generation, claim.glob, now],
        )
        .map_err(sql_error!())?;
        tx.execute("INSERT INTO claims(agent,generation,glob,note,expires_at,created_at) VALUES (?1,?2,?3,?4,?5,?6)",
            params![to_num,to.generation,claim.glob,claim.note.as_deref().map(|s|policy.redact_text(s)),claim.expires_at,claim.created_at]).map_err(sql_error!())?;
        for (num, generation, live) in [
            (from_num, from.generation, false),
            (to_num, to.generation, true),
        ] {
            events.push(insert_daemon_event(
                tx,
                now,
                "claim.changed",
                "coordination",
                Some(num),
                Some(generation),
                json!({"glob":claim.glob,"live":live,"handoff_from":from.id,"handoff_to":to.id}),
            )?);
        }
        moved.push(claim.glob);
    }
    let mut conflicts = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut truncated = false;
    for glob in &moved {
        let (found, capped) =
            Store::scan_claim_conflicts(tx, to.project_scope(), &to.id, glob, now)?;
        truncated |= capped;
        for conflict in found {
            if seen.insert((
                conflict.agent.clone(),
                conflict.generation,
                conflict.glob.clone(),
            )) {
                if conflicts.len() < MAX_WHO_WORKERS {
                    conflicts.push(conflict);
                } else {
                    truncated = true;
                }
            }
        }
    }
    Ok((moved, conflicts, truncated))
}

/// Load one Agent row and prove the caller's generation is still
/// current; a missing row or a moved generation reads stale.
fn load_current_claim_agent(
    connection: &rusqlite::Connection,
    num: i64,
    generation: i64,
) -> Result<eliot_core::Agent> {
    load_agent_by_num(connection, num)?
        .filter(|agent| agent.generation == generation)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::StaleGeneration,
                "Agent generation is no longer current",
            )
        })
}

fn purge_expired_claims_tx(tx: &Transaction<'_>, now: i64) -> Result<()> {
    db!(tx.execute(
        "DELETE FROM claims WHERE rowid IN (
             SELECT rowid FROM claims WHERE expires_at <= ?1 LIMIT ?2
         )",
        params![now, CLAIM_EXPIRY_PURGE_ROWS],
    ));
    Ok(())
}
