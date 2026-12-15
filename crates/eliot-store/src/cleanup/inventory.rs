//! Discovery snapshots, visibility checks and paged cleanup listings.
use super::*;
use crate::coordination::{Sender, parse_sender};
use std::time::Instant;

/// Ledger rows inspected by one cleanup inventory page, including rows that
/// are settled or filtered out.
const CLEANUP_INVENTORY_SCAN: usize = 256;

// Store receipts encode the outcome as a literal JSON string. Normalize
// whitespace and keep escaped ASCII or malformed input for the exact JSON
// check below. SQLite maintains this subset even for older writers.
macro_rules! pending_cleanup_filter {
    () => {
        r#"method='cleanup.apply' AND CASE WHEN json_valid(result)
            THEN instr(json_extract(result,'$.items'),'"outcome":"unknown"')>0
              OR instr(result,'\u00')>0
            ELSE 1 END"#
    };
}

pub(crate) const PENDING_CLEANUP_INDEX: &str = concat!(
    "CREATE INDEX IF NOT EXISTS pending_cleanup_applies ON writes(method,id) WHERE ",
    pending_cleanup_filter!()
);

// Start with unresolved receipts, then seek the consumed plan by apply_id.
pub(super) const PENDING_CLEANUP_ITEMS: &str = concat!(
    "FROM writes w INDEXED BY pending_cleanup_applies
     CROSS JOIN cleanup_plans p ON p.apply_id=w.id
     CROSS JOIN json_each(w.result,'$.items') r WHERE ",
    pending_cleanup_filter!(),
    " AND json_extract(r.value,'$.outcome')='unknown'"
);

// Registered descendants have their own unknown rows. For a native-only
// descendant, the still-open receipt is the only durable source of work once
// the root is removed. Seek these roots by ID, never scan all tombstones.
pub(super) const PENDING_NATIVE_ONLY: &str = concat!(
    "SELECT a.id FROM writes w
    CROSS JOIN cleanup_plans p ON p.apply_id=w.id
    CROSS JOIN json_each(w.result,'$.items') r
    CROSS JOIN artifacts a ON a.id=json_extract(r.value,'$.artifact_id')
    WHERE ",
    pending_cleanup_filter!(),
    " AND json_extract(r.value,'$.outcome')='unknown'
      AND a.cleanup_state='removed' AND json_extract(a.body,'$.kind')='native_session'
      AND EXISTS (
        SELECT 1 FROM json_each(r.value,'$.native_cascade') c
        WHERE json_extract(c.value,'$.artifact') IS NULL
          AND NOT EXISTS (SELECT 1 FROM json_each(r.value,'$.native_effects') e
                          WHERE e.value=json_extract(c.value,'$.native_ref'))
      )"
);

pub(crate) fn pending_native_only_agents(connection: &Connection) -> Result<HashSet<i64>> {
    connection
        .prepare_cached(&format!(
            "SELECT agent FROM artifacts WHERE id IN ({PENDING_NATIVE_ONLY})"
        ))
        .map_err(sql_error!())?
        .query_map([], |row| row.get(0))
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<_>>()
        .map_err(sql_error!())
}

pub struct CleanupInventoryPage {
    pub artifacts: Vec<CleanupInventoryItem>,
    pub inventory_issues: Vec<CleanupInventoryIssue>,
    pub truncated: bool,
    pub snapshot_seq: i64,
    pub next: CleanupInventoryKey,
}

pub struct CleanupInventoryItem {
    pub artifact: ArtifactView,
    pub key: CleanupInventoryKey,
}

/// Coverage of startup discovery for the current Store open.
#[derive(Default)]
pub(crate) struct InitialCleanupDiscovery {
    complete_through: Option<i64>,
    unresolved: usize,
    timed_out: usize,
    issues: Vec<CleanupInventoryIssue>,
}

fn manual_inventory_sql(project: bool, cutoff: bool) -> String {
    let index = match (project, cutoff) {
        (false, false) => "artifacts_cleanup_listing",
        (true, false) => "artifacts_cleanup_project",
        (false, true) => "artifacts_cleanup_older",
        (true, true) => "artifacts_cleanup_project_older",
    };
    let project_filter = if project {
        "AND cleanup_project = :project"
    } else {
        ""
    };
    let (range, order) = if cutoff {
        (
            "AND cleanup_created < :cutoff AND (cleanup_created, seq) > (:created, :after)",
            "cleanup_created, seq",
        )
    } else {
        ("AND seq > :after", "seq")
    };
    format!(
        "SELECT body, seq, agent, generation, cleanup_created FROM artifacts INDEXED BY {index}
         WHERE cleanup_rank = :rank AND seq <= :snapshot
           AND agent IS NOT NULL
           AND cleanup_state IN ('registered','unknown')
           AND (:owner OR cleanup_state = 'registered' OR json_extract(body,'$.kind')='native_session')
           {project_filter} {range}
         UNION ALL
         SELECT body, seq, agent, generation, cleanup_created FROM artifacts
         WHERE :rank=2 AND seq <= :snapshot AND id IN ({PENDING_NATIVE_ONLY})
           {project_filter} {range}
         ORDER BY {order} LIMIT :limit"
    )
}

impl Store {
    pub fn record_cleanup_discovery_slice(
        &mut self,
        issues: Vec<CleanupInventoryIssue>,
        complete: bool,
    ) -> Result<()> {
        if self.initial_cleanup_discovery.complete_through.is_some() {
            return Ok(());
        }
        let complete_through = complete
            .then(|| self.cleanup_inventory_watermark())
            .transpose()?;
        for issue in issues.into_iter().filter(|issue| {
            !matches!(
                issue.reason.as_str(),
                "owned_root_scan_restarted" | "owned_root_scan_incomplete"
            )
        }) {
            self.record_inventory_issue(issue);
        }
        self.initial_cleanup_discovery.complete_through = complete_through;
        Ok(())
    }

    fn record_inventory_issue(&mut self, issue: CleanupInventoryIssue) {
        let discovery = &mut self.initial_cleanup_discovery;
        discovery.unresolved += 1;
        discovery.timed_out += usize::from(issue.reason == ErrorCode::InventoryTimeout.as_str());
        if discovery.issues.len() < MAX_CLEANUP_ITEMS - 1 {
            discovery.issues.push(issue);
        }
    }

    /// Reader retirement can fail after the initial inventory has closed.
    /// Publish an Owner observation only, never a selectable cleanup item.
    pub fn report_model_catalogue(&mut self, path: &str, reason: &str) {
        if self
            .initial_cleanup_discovery
            .issues
            .iter()
            .any(|issue| issue.reason == reason && issue.path.as_deref() == Some(path))
        {
            return;
        }
        self.record_inventory_issue(CleanupInventoryIssue {
            agent: "owner".to_owned(),
            generation: 0,
            path: Some(path.to_owned()),
            reason: reason.to_owned(),
            detail: "Model catalogue cleanup was not confirmed. Inspect the retained path."
                .to_owned(),
        });
    }

    pub(super) fn resolve_model_catalogue(&mut self, path: &str) {
        let discovery = &mut self.initial_cleanup_discovery;
        let before = discovery.issues.len();
        discovery.issues.retain(|issue| {
            issue.reason != "model_catalogue_retained" || issue.path.as_deref() != Some(path)
        });
        discovery.unresolved -= before - discovery.issues.len();
    }

    /// Read discovery coverage and pin a new listing under the same Store lock.
    pub fn cleanup_listing_snapshot(
        &self,
        saved_snapshot: Option<i64>,
        include_owner_issues: bool,
    ) -> Result<(i64, Vec<CleanupInventoryIssue>)> {
        self.ensure_committed_reads()?;
        let snapshot = match saved_snapshot {
            Some(snapshot) => snapshot,
            None => {
                let snapshot = self.cleanup_inventory_watermark()?;
                self.ensure_cleanup_inventory_integrity(snapshot)?;
                snapshot
            }
        };
        let discovery = &self.initial_cleanup_discovery;
        // A continuation still excludes discoveries newer than its snapshot.
        if discovery
            .complete_through
            .is_none_or(|complete| snapshot < complete)
        {
            return Ok((snapshot, vec![CleanupInventoryIssue {
                agent: "owner".to_owned(),
                generation: 0,
                path: None,
                reason: CLEANUP_DISCOVERY_PENDING.to_owned(),
                detail: "This preview may omit artifacts still being discovered. Start a new preview to see later discoveries.".to_owned(),
            }]));
        }
        if !include_owner_issues || saved_snapshot.is_some() {
            return Ok((snapshot, Vec::new()));
        }
        let mut issues = discovery.issues.clone();
        if discovery.unresolved > 0 {
            issues.push(CleanupInventoryIssue {
                agent: "owner".to_owned(),
                generation: 0,
                path: None,
                reason: "inventory_discovery_unresolved".to_owned(),
                detail: format!(
                    "{} discovery issues, including {} timed-out probes. {} individual issues shown.",
                    discovery.unresolved, discovery.timed_out, discovery.issues.len()
                ),
            });
        }
        Ok((snapshot, issues))
    }

    fn cleanup_inventory_watermark(&self) -> Result<i64> {
        self.connection
            .query_row("SELECT COALESCE(MAX(seq), 0) FROM artifacts", [], |r| {
                r.get(0)
            })
            .map_err(sql_error!())
    }

    /// The listing indexes omit malformed bodies. Probe their sparse index
    /// inside the same watermark before reporting a successful page.
    fn ensure_cleanup_inventory_integrity(&self, snapshot: i64) -> Result<()> {
        let corrupt = self
            .connection
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM artifacts INDEXED BY artifacts_cleanup_corrupt
                    WHERE NOT json_valid(body) AND seq <= ?1
                )",
            )
            .map_err(sql_error!())?
            .query_row([snapshot], |row| row.get::<_, bool>(0))
            .map_err(sql_error!())?;
        if corrupt {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "invalid artifact ledger row",
            ));
        }
        Ok(())
    }

    pub fn cleanup_visible_agent(&self, principal: &str, agent: &Agent) -> Result<bool> {
        match parse_sender(principal, "cleanup")? {
            Sender::Owner => Ok(true),
            Sender::Agent { id, generation, .. } => {
                let manager = self
                    .get_agent(&id)?
                    .ok_or_else(|| Error::new(ErrorCode::NotFound, "cleanup manager absent"))?;
                if manager.generation != generation {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "cleanup manager generation changed",
                    ));
                }
                let mut current = Some(agent.clone());
                for _ in 0..64 {
                    let Some(row) = current else {
                        return Ok(false);
                    };
                    if row.id == id {
                        return Ok(true);
                    }
                    current = row
                        .parent
                        .as_deref()
                        .map(|p| self.get_agent(p))
                        .transpose()?
                        .flatten();
                }
                Ok(false)
            }
        }
    }

    /// Frozen and live subtree membership without consulting the project
    /// assignment gate. Mirrors the membership half of
    /// `cleanup_authorized` so the inventory scan can skip unrelated rows
    /// before their gate is allowed to fail the whole page.
    fn cleanup_subtree_member(&self, caller: &Sender, artifact: &ArtifactView) -> Result<bool> {
        let Sender::Agent { id, generation, .. } = caller else {
            return Ok(true);
        };
        if artifact
            .tree
            .iter()
            .any(|entry| entry == &format!("{id}:{generation}"))
        {
            return Ok(true);
        }
        let mut current = self.get_agent(&artifact.agent)?;
        for _ in 0..64 {
            let Some(row) = current else {
                return Ok(false);
            };
            if row.id == *id {
                return Ok(true);
            }
            current = row
                .parent
                .as_deref()
                .map(|p| self.get_agent(p))
                .transpose()?
                .flatten();
        }
        Ok(false)
    }

    pub fn cleanup_authorized(&self, principal: &str, artifact: &ArtifactView) -> Result<bool> {
        Self::cleanup_authorized_at(&self.connection, principal, artifact)
    }

    pub(super) fn cleanup_authorized_at(
        connection: &Connection,
        principal: &str,
        artifact: &ArtifactView,
    ) -> Result<bool> {
        match parse_sender(principal, "cleanup")? {
            Sender::Owner => Ok(true),
            Sender::Agent { id, generation, .. } => {
                let manager = load_agent_by_num(connection, parse_agent_id(&id)?)?
                    .ok_or_else(|| Error::new(ErrorCode::NotFound, "cleanup manager absent"))?;
                if manager.generation != generation || cleanup_terminal(manager.state) {
                    return Err(Error::new(
                        ErrorCode::StaleGeneration,
                        "cleanup manager is not current",
                    ));
                }
                project_assignment::authorize_coordination(
                    connection,
                    principal,
                    Some(parse_agent_id(&artifact.agent)?),
                )?;
                if !artifact.tree.contains(&format!("{id}:{generation}")) {
                    return Ok(false);
                }
                let mut current = load_agent_by_num(connection, parse_agent_id(&artifact.agent)?)?;
                for _ in 0..64 {
                    let Some(row) = current else {
                        return Ok(false);
                    };
                    if row.id == id {
                        return Ok(true);
                    }
                    current = row
                        .parent
                        .as_deref()
                        .map(|p| load_agent_by_num(connection, parse_agent_id(p)?))
                        .transpose()?
                        .flatten();
                }
                Ok(false)
            }
        }
    }

    /// Limit SQLite work as well as the number of returned rows. One deadline
    /// covers every slice the router needs for the same manual page.
    pub(crate) fn cleanup_manual_inventory(
        &mut self,
        principal: &str,
        request: &CleanupPlanRequest,
        page: &PlanContinuation,
        limit: usize,
        deadline: Instant,
    ) -> Result<CleanupInventoryPage> {
        let expired = || {
            Error::new(
                ErrorCode::InventoryTimeout,
                "cleanup inventory exceeded its lookup budget",
            )
        };
        if Instant::now() >= deadline {
            return Err(expired());
        }
        self.connection
            .progress_handler(1_024, Some(move || Instant::now() >= deadline))
            .map_err(sql_error!())?;
        let result = self.cleanup_inventory(principal, request, page, limit, false, false);
        self.connection
            .progress_handler(0, None::<fn() -> bool>)
            .map_err(sql_error!())?;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        result
    }

    /// Eligible cleanup candidates in final candidate order: ordinary rows
    /// first, then worktrees, then branches and native sessions. Within each
    /// rank age-filtered manual pages seek by creation time, then sequence.
    /// Other pages seek by sequence. A bounded raw-row scan advances by rank,
    /// including through settled/filtered rows, so an empty page still makes
    /// progress. The page is pinned to a ledger snapshot: later registrations
    /// appear only in a fresh listing. Returns the candidates, whether more
    /// inventory remains, the snapshot, and the next raw-row cursor.
    pub fn cleanup_inventory(
        &self,
        principal: &str,
        request: &CleanupPlanRequest,
        page: &PlanContinuation,
        limit: usize,
        include_ownership_roots: bool,
        bulk: bool,
    ) -> Result<CleanupInventoryPage> {
        request.validate()?;
        if limit > MAX_CLEANUP_ITEMS {
            return Err(Error::new(
                ErrorCode::Invalid,
                "cleanup inventory page exceeds bound",
            ));
        }
        let caller = parse_sender(principal, "cleanup")?;
        if !matches!(caller, Sender::Owner) && request.scope != CleanupScope::SelfTree {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Agents may clean only their own subtree",
            ));
        }
        if matches!(caller, Sender::Owner)
            && !matches!(request.scope, CleanupScope::Project | CleanupScope::All)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Owner must select project or all",
            ));
        }
        let manual = !include_ownership_roots && !bulk;
        let owner_review = manual && matches!(caller, Sender::Owner);
        let project = request.project.as_deref().filter(|_| manual);
        let cutoff = request.older_than.filter(|_| manual);
        let snapshot = match page.snapshot_seq {
            Some(snapshot) => snapshot,
            None => self.cleanup_inventory_watermark()?,
        };
        if manual {
            self.ensure_cleanup_inventory_integrity(snapshot)?;
        }
        let rank_of = |kind: ArtifactKind, purpose: &str| {
            match (bulk, kind, purpose) {
                (true, ArtifactKind::NativeSession, _) => 0,
                // Other directory preflights still need the Agent's chat
                // workspace for their Git ownership checks.
                (true, ArtifactKind::Other, "Swarm chat directory") => 1,
                _ => kind.cleanup_rank(),
            }
        };
        let (legacy_rank, legacy_seq) = if page.inventory_key.is_some() {
            (0, None)
        } else {
            match page.inventory_rank {
                Some(rank) => (rank, page.inventory_seq_after),
                None => match page.artifact_after.as_deref() {
                    None => (0, None),
                    Some(id) => {
                        let (kind, purpose, seq): (String, String, i64) = self
                        .connection
                        .query_row(
                            "SELECT json_extract(body, '$.kind'), json_extract(body, '$.purpose'), seq
                             FROM artifacts WHERE id = ?1",
                            [id],
                            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                        )
                        .map_err(|error| match error {
                            rusqlite::Error::QueryReturnedNoRows => {
                                Error::new(ErrorCode::Invalid, "cleanup continuation is stale")
                            }
                            other => sql_error!(other),
                        })?;
                        let kind: ArtifactKind = serde_json::from_value(Value::String(kind))
                            .map_err(|_| {
                                Error::new(
                                    ErrorCode::SourceIntegrity,
                                    "invalid artifact ledger row",
                                )
                            })?;
                        if seq > snapshot {
                            return Err(Error::new(
                                ErrorCode::Invalid,
                                "cleanup continuation is stale",
                            ));
                        }
                        (rank_of(kind, &purpose), Some(seq))
                    }
                },
            }
        };
        let mut key = match page.inventory_key {
            Some(key) => key,
            None => CleanupInventoryKey {
                rank: legacy_rank,
                seq: legacy_seq,
                created_at: match legacy_seq.filter(|_| cutoff.is_some()) {
                    Some(seq) => Some(
                        self.connection
                            .query_row(
                                "SELECT cleanup_created FROM artifacts WHERE seq=?1",
                                [seq],
                                |row| row.get::<_, Option<i64>>(0),
                            )
                            .optional()
                            .map_err(sql_error!())?
                            .flatten()
                            .ok_or_else(|| {
                                Error::new(ErrorCode::Invalid, "cleanup continuation is stale")
                            })?,
                    ),
                    None => None,
                },
            },
        };
        if key.seq.is_some_and(|seq| seq > snapshot)
            || (key.seq.is_some() && (cutoff.is_some() != key.created_at.is_some()))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "cleanup continuation is stale",
            ));
        }
        let mut scanned = 0_usize;
        let mut eligible = Vec::with_capacity(limit);
        let mut inventory_issues = Vec::new();
        let mut truncated = false;
        let manual_sql = manual.then(|| manual_inventory_sql(project.is_some(), cutoff.is_some()));
        'scan: while key.rank < 3 && scanned < CLEANUP_INVENTORY_SCAN {
            let rank = key.rank;
            let remaining = CLEANUP_INVENTORY_SCAN - scanned;
            let sql = manual_sql.as_deref().unwrap_or(
                "SELECT body, seq, agent, generation, NULL FROM artifacts
                     WHERE agent IS NOT NULL AND scratch IS NULL AND seq > ?1 AND seq <= ?2
                       AND CASE
                         WHEN NOT json_valid(body) THEN 0
                         WHEN ?4 AND json_extract(body,'$.kind')='native_session' THEN 0
                         WHEN ?4 AND json_extract(body,'$.kind')='other'
                           AND json_extract(body,'$.purpose')='Swarm chat directory' THEN 1
                         WHEN json_extract(body,'$.kind')='worktree' THEN 1
                         WHEN json_extract(body,'$.kind') IN ('branch','native_session') THEN 2
                         ELSE 0
                       END=?5
                     ORDER BY seq ASC LIMIT ?3",
            );
            let mut statement = self.connection.prepare_cached(sql).map_err(sql_error!())?;
            let read_row = |row: &rusqlite::Row<'_>| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<i64>>(4)?,
                ))
            };
            let after = key.seq.unwrap_or(0);
            // Every matching Owner row is eligible. Fetch only enough to fill
            // the rest of this page plus one lookahead. Other callers still
            // need to check live and frozen subtree membership.
            let fetch_limit = if owner_review {
                remaining.min(limit - eligible.len()) + 1
            } else {
                remaining + 1
            } as i64;
            let rows = if manual {
                let created = key.created_at.unwrap_or(i64::MIN);
                let mut bindings: Vec<(&str, &dyn rusqlite::ToSql)> = vec![
                    (":after", &after),
                    (":snapshot", &snapshot),
                    (":limit", &fetch_limit),
                    (":owner", &owner_review),
                    (":rank", &rank),
                ];
                if project.is_some() {
                    bindings.push((":project", &project));
                }
                if cutoff.is_some() {
                    bindings.extend([
                        (":cutoff", &cutoff as &dyn rusqlite::ToSql),
                        (":created", &created),
                    ]);
                }
                statement.query_map(bindings.as_slice(), read_row)
            } else {
                statement.query_map(params![after, snapshot, fetch_limit, bulk, rank], read_row)
            }
            .map_err(sql_error!())?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(sql_error!())?;
            let fetched = rows.len();
            for (body, seq, agent, generation, created) in rows.into_iter().take(remaining) {
                let previous_key = key;
                key.seq = Some(seq);
                key.created_at = created.filter(|_| cutoff.is_some());
                scanned += 1;
                let artifact: ArtifactView = match serde_json::from_str(&body) {
                    Ok(artifact) => artifact,
                    Err(_) if bulk => {
                        if rank == 0 {
                            inventory_issues.push(CleanupInventoryIssue {
                                agent: format!("a{agent}"),
                                generation,
                                path: None,
                                reason: "source_integrity".to_owned(),
                                detail: "invalid artifact ledger row".to_owned(),
                            });
                        }
                        continue;
                    }
                    Err(_) => {
                        return Err(Error::new(
                            ErrorCode::SourceIntegrity,
                            "invalid artifact ledger row",
                        ));
                    }
                };
                let owned_root = include_ownership_roots
                    && matches!(caller, Sender::Owner)
                    && artifact.state == "ownership_root";
                // Only the receipt-backed arm of the manual query returns
                // removed roots. They describe pending children, never a new effect.
                let pending_children =
                    manual && artifact.state == "removed" && artifact.workspace_native_session();
                if rank_of(artifact.kind, &artifact.purpose) != rank
                    || (artifact.state != "registered"
                        && !owned_root
                        && !pending_children
                        && !(artifact.state == "unknown"
                            && (owner_review
                                || artifact.kind == ArtifactKind::NativeSession
                                || (include_ownership_roots
                                    && Self::generation_directory(&artifact)))))
                {
                    continue;
                }
                if request
                    .project
                    .as_ref()
                    .is_some_and(|project| project != &artifact.project)
                    || request
                        .older_than
                        .is_some_and(|cutoff| artifact.created_at >= cutoff)
                {
                    continue;
                }
                // Frozen and live subtree membership is checked before the
                // target's assignment gate: unrelated rows skip, while a
                // real assignment refusal still aborts the page.
                if !self.cleanup_subtree_member(&caller, &artifact)? {
                    continue;
                }
                if !self.cleanup_authorized(principal, &artifact)? {
                    continue;
                }
                if eligible.len() == limit {
                    // Do not consume the first candidate that does not fit.
                    key = previous_key;
                    truncated = true;
                    break 'scan;
                }
                eligible.push(CleanupInventoryItem { artifact, key });
            }
            if fetched > remaining {
                truncated = true;
                break;
            }
            // Fewer than remaining + 1 rows means this rank's raw tail is
            // exhausted. Continue at the next final-order rank.
            key = CleanupInventoryKey {
                rank: rank + 1,
                ..CleanupInventoryKey::default()
            };
        }
        Ok(CleanupInventoryPage {
            artifacts: eligible,
            inventory_issues,
            truncated: truncated || key.rank < 3,
            snapshot_seq: snapshot,
            next: key,
        })
    }

    /// Retirement candidates for one exact Agent generation. The Agent,
    /// generation, settled-state and kind filters all apply before the page
    /// cap, so a retired Agent's own rows cannot be starved by the
    /// project-wide prefix the way the shared inventory page could be.
    /// Unknown attempt fences are untouched: this only selects rows.
    pub fn cleanup_retirement_inventory(&self, agent: &Agent) -> Result<(Vec<ArtifactView>, bool)> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT body FROM artifacts WHERE agent = ?1 AND generation = ?2
                 AND json_extract(body, '$.state') = 'registered'
                 AND json_extract(body, '$.kind') IN ('build', 'temp', 'worktree')
                 ORDER BY seq ASC LIMIT 65",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![parse_agent_id(&agent.id)?, agent.generation],
                |row| row.get::<_, String>(0),
            )
            .map_err(sql_error!())?;
        let mut items = Vec::with_capacity(MAX_CLEANUP_ITEMS);
        let mut truncated = false;
        for body in rows {
            let artifact: ArtifactView = serde_json::from_str(&body.map_err(sql_error!())?)
                .map_err(|_| {
                    Error::new(ErrorCode::SourceIntegrity, "invalid artifact ledger row")
                })?;
            if items.len() == MAX_CLEANUP_ITEMS {
                truncated = true;
                break;
            }
            items.push(artifact);
        }
        Ok((items, truncated))
    }
}
