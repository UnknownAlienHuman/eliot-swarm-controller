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
        ClaimReleaseResponse, ClaimSetRequest, ClaimSetResponse, ClaimSource, ClaimView,
        MAX_CLAIMS_PER_AGENT, MAX_WHO_TASKS, MAX_WHO_WORKERS, WhoTaskCommit,
        claim_globs_overlap_normalized, normalize_claim_glob,
    },
    parse_agent_id,
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::json;
use std::collections::HashMap;

/// Conflict and list scans stop here; responses truncate honestly above it.
const CLAIM_SCAN_ROWS: i64 = 1_001;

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
    pub fn claim_list(
        &self,
        principal: &str,
        request: &ClaimListRequest,
        include_files: bool,
    ) -> Result<ClaimListResponse> {
        request.validate()?;
        let (project, agent) = self.resolve_claim_scope(principal, request)?;
        let mut query = db!(self.connection.prepare_cached(
            "WITH paths(id,glob,source) AS (
                SELECT DISTINCT id,path,0 FROM working_files WHERE ?4
                UNION ALL SELECT a.id,s.value,1 FROM working_agents a,json_each(a.scope) s
                UNION ALL SELECT a.id,c.glob,2 FROM working_agents a JOIN claims c
                  ON c.agent=a.id AND c.generation=a.generation
             )
             SELECT a.id,a.generation,a.task_id,p.glob,p.source
             FROM working_agents a JOIN paths p ON p.id=a.id
             WHERE (?1 IS NULL OR coalesce(a.project_scope,a.project)=?1
                    OR (?3 AND a.project=?1 AND EXISTS(SELECT 1 FROM project_registrations WHERE id=?1)))
               AND (?2 IS NULL OR a.id=?2)
             ORDER BY p.source,a.id,p.glob LIMIT ?5"
        ));
        let rows = db!(query.query_map(
            params![
                project,
                agent,
                principal == "owner",
                include_files,
                CLAIM_SCAN_ROWS
            ],
            |r| {
                Ok(ClaimView {
                    agent: format!("a{}", r.get::<_, i64>(0)?),
                    generation: r.get(1)?,
                    task: r.get(2)?,
                    glob: r.get(3)?,
                    source: match r.get::<_, i64>(4)? {
                        0 => ClaimSource::Changed,
                        1 => ClaimSource::Scope,
                        _ => ClaimSource::Manual,
                    },
                })
            }
        ));
        let mut claims = db!(rows.collect::<rusqlite::Result<Vec<_>>>());
        let before = claims.len();
        claims.truncate(CLAIM_SCAN_ROWS as usize - 1);
        enforce_page_bytes(&mut claims)?;
        Ok(ClaimListResponse {
            truncated: claims.len() != before,
            claims,
        })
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
    ) -> Result<(Vec<eliot_core::api::WhoAttempt>, bool)> {
        let project = self.resolve_who_scope(principal, project)?;
        let mut query = self.connection.prepare(&format!(
            "SELECT t.id,t.project_id,t.rev,t.gen,a.attempt_id,json_extract(a.route_binding_json,'$.route_id'),
                    g.id,a.role,t.status,t.held_reason
             {}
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
            rows.push(eliot_core::api::WhoAttempt {
                agent: format!("a{}", db!(r.get::<_, i64>(6))),
                task: db!(r.get(0)),
                project: db!(r.get(1)),
                rev: db!(r.get(2)),
                r#gen: db!(r.get(3)),
                attempt_id: db!(r.get(4)),
                route: db!(r.get(5)),
                changed_paths: Vec::new(),
                paths_complete: false,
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
                "SELECT a.gen,json_extract(a.wip_json,'$.commit'),
                            json_extract(c.workspace_json,'$.repo_common_dir')
                 FROM task_attempts a
                 JOIN task_custody_with_workspace c USING (task_id, gen, attempt_id)
                 WHERE a.task_id=?1 AND a.status IN ('stopped','failed','lost')
                   AND a.wip_json IS NOT NULL AND c.workspace_json IS NOT NULL
                 ORDER BY a.gen DESC,a.updated_at DESC LIMIT 1",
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
        if principal.starts_with("attempt:") {
            let current = self.attempt_agent(principal)?;
            if agent.is_some_and(|target| target != current.id) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Attempts may only target themselves",
                ));
            }
            return Ok(current);
        }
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
        let project = if principal.starts_with("attempt:") {
            let current = self.attempt_agent(principal)?;
            if request
                .project
                .as_ref()
                .is_some_and(|p| p != &current.project)
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "Attempt can only list its own project",
                ));
            }
            Some(current.project_scope().to_owned())
        } else {
            self.resolve_who_scope(principal, request.project.as_deref())?
        };
        let Some(name) = request.agent.as_deref() else {
            return Ok((project, None));
        };
        let num = parse_agent_id(name)?;
        let agent = load_agent_by_num(&self.connection, num)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, format!("Agent {name} was not found"))
        })?;
        if project.as_deref().is_some_and(|p| {
            p != agent.project_scope() && !(principal == "owner" && p == agent.project)
        }) {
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

    fn manual_claims(tx: &Transaction<'_>, holder: &eliot_core::Agent) -> Result<Vec<String>> {
        let mut q = db!(tx.prepare_cached(
            "SELECT glob FROM claims WHERE agent=?1 AND generation=?2 ORDER BY glob"
        ));
        let rows = db!(q.query_map(
            params![parse_agent_id(&holder.id)?, holder.generation],
            |r| r.get(0)
        ));
        Ok(db!(rows.collect::<rusqlite::Result<_>>()))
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
        let target_num = parse_agent_id(&target.id)?;
        self.task_write(|tx| {
            super::project_assignment::authorize_coordination(tx, principal, Some(target_num))?;
            let held = Self::manual_claims(tx, &target)?;
            if held.len() >= MAX_CLAIMS_PER_AGENT && !held.contains(&glob) {
                return Err(Error::new(
                    ErrorCode::ClaimLimit,
                    "Agent claim limit reached",
                ));
            }
            db!(tx.execute(
                "INSERT OR IGNORE INTO claims(agent,generation,glob) VALUES(?1,?2,?3)",
                params![target_num, target.generation, glob]
            ));
            let (conflicts, truncated) =
                Self::scan_claim_conflicts(tx, &target, std::slice::from_ref(&glob))?;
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

    fn scan_claim_conflicts(
        tx: &Transaction<'_>,
        holder: &eliot_core::Agent,
        globs: &[String],
    ) -> Result<(Vec<ClaimConflict>, bool)> {
        if globs.is_empty() {
            return Ok((vec![], false));
        }
        let mut q = db!(tx.prepare_cached(
            "SELECT c.agent,c.generation,c.glob FROM claims c JOIN working_agents a
             ON a.id=c.agent AND a.generation=c.generation
             WHERE coalesce(a.project_scope,a.project)=?1 AND a.id<>?2 LIMIT ?3"
        ));
        let mut rows = db!(q.query(params![
            holder.project_scope(),
            parse_agent_id(&holder.id)?,
            CLAIM_SCAN_ROWS
        ]));
        let mut conflicts = Vec::new();
        let mut count = 0;
        while let Some(row) = db!(rows.next()) {
            count += 1;
            let glob: String = db!(row.get(2));
            if globs
                .iter()
                .any(|own| claim_globs_overlap_normalized(own, &glob))
            {
                if conflicts.len() == MAX_WHO_WORKERS {
                    return Ok((conflicts, true));
                }
                conflicts.push(ClaimConflict {
                    agent: format!("a{}", db!(row.get::<_, i64>(0))),
                    generation: db!(row.get(1)),
                    glob,
                });
            }
        }
        Ok((conflicts, count == CLAIM_SCAN_ROWS))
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

/// Move only explicit claims, never files or Task scopes.
pub(super) fn transfer_claims_tx(
    tx: &Transaction<'_>,
    from: &eliot_core::Agent,
    to: &eliot_core::Agent,
    policy: &eliot_core::SecretPolicy,
    now: i64,
    events: &mut Vec<eliot_core::Event>,
) -> Result<(Vec<String>, Vec<ClaimConflict>, bool)> {
    let from_num = parse_agent_id(&from.id)?;
    let to_num = parse_agent_id(&to.id)?;
    let claims = Store::manual_claims(tx, from)?;
    let destination = Store::manual_claims(tx, to)?;
    if claims.len() + destination.len() > MAX_CLAIMS_PER_AGENT {
        return Err(Error::new(
            ErrorCode::ClaimLimit,
            "handoff exceeds destination claim limit",
        ));
    }
    for glob in &claims {
        if destination.contains(glob) {
            return Err(Error::new(
                ErrorCode::BadState,
                "destination already holds this exact claim",
            ));
        }
        if policy.contains_text(glob) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "claim identity contains a known secret",
            ));
        }
        db!(tx.execute(
            "UPDATE claims SET agent=?1,generation=?2 WHERE agent=?3 AND generation=?4 AND glob=?5",
            params![to_num, to.generation, from_num, from.generation, glob]
        ));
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
                json!({"glob":glob,"live":live,"handoff_from":from.id,"handoff_to":to.id}),
            )?);
        }
    }
    let (conflicts, truncated) = Store::scan_claim_conflicts(tx, to, &claims)?;
    Ok((claims, conflicts, truncated))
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
