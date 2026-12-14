//! Artifact custody and durable, non-replayed cleanup attempts. SQL lives here.
use super::coordination::{Sender, parse_sender, retain_write_tx};
use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::*;
use rusqlite::named_params;
use std::time::Instant;

mod reconciliation;
mod reservations;
pub(crate) use reservations::{
    CacheWorkspaceSlot, cache_workspace_slot, require_workspace_unreserved,
};

type ReservedCleanup = (CleanupPlan, CleanupApplyResponse, Option<Arc<Vec<String>>>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CleanupAdmission {
    Explicit,
    Job,
    Automatic,
}

/// Retained cleanup plans. A full ledger self-heals on retain (see
/// `prune_reclaimable_cleanup_plans_tx`) before it refuses admission.
const MAX_CLEANUP_PLANS: i64 = 1_024;
/// Reclaimable plans deleted per self-heal batch: fully settled consumed
/// plans and abandoned never-consumed previews, oldest first.
const CLEANUP_PLAN_RECLAIM_BATCH: i64 = 64;
/// Ledger rows inspected by one cleanup inventory page, including rows that
/// are settled or filtered out.
const CLEANUP_INVENTORY_SCAN: usize = 256;
const SWARM_PLUGIN_INSTANCE_PURPOSE: &str = "Swarm plugin instance directory";
const ACTIVE_ARTIFACT_LIMIT: i64 = 4_096;
/// Bound daemon-owned custody metadata within one Agent generation. This is
/// deliberately per generation: user artifact capacity must not stop launches.
const DAEMON_CUSTODY_LIMIT_PER_GENERATION: i64 = 512;
const ARTIFACT_TOMBSTONE_BATCH: i64 = 128;
const CLEANUP_SWEEP_DECISIONS: &str = "cleanup.sweep.decisions";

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
const PENDING_CLEANUP_ITEMS: &str = concat!(
    "FROM writes w INDEXED BY pending_cleanup_applies
     CROSS JOIN cleanup_plans p ON p.apply_id=w.id
     CROSS JOIN json_each(w.result,'$.items') r WHERE ",
    pending_cleanup_filter!(),
    " AND json_extract(r.value,'$.outcome')='unknown'"
);

// Registered descendants have their own unknown rows. For a native-only
// descendant, the still-open receipt is the only durable source of work once
// the root is removed. Seek these roots by ID, never scan all tombstones.
const PENDING_NATIVE_ONLY: &str = concat!(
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

pub(super) fn pending_native_only_agents(connection: &Connection) -> Result<HashSet<i64>> {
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

pub(super) fn delete_agent_tree_artifacts_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM artifacts WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

pub(super) fn start_chat_directory_artifact_tx(
    tx: &Transaction<'_>,
    agent: i64,
) -> rusqlite::Result<usize> {
    tx.execute("UPDATE artifacts SET generation=1,body=json_set(body,'$.generation',1) WHERE agent=?1 AND generation=0 AND json_extract(body,'$.purpose')='Swarm chat directory'",[agent])
}

pub(super) struct ChatDirectoryResume<'a> {
    pub(super) generation: i64,
    pub(super) agent: i64,
    pub(super) old_generation: i64,
    pub(super) workspace: &'a str,
    pub(super) agent_id: &'a str,
}

pub(super) fn resume_chat_directory_artifact_tx(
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

pub(super) struct WorkspaceArtifactTransfer<'a> {
    pub(super) successor_agent: i64,
    pub(super) successor_generation: i64,
    pub(super) successor_id: &'a str,
    pub(super) ancestry_json: &'a str,
    pub(super) predecessor_agent: i64,
    pub(super) path: &'a str,
}

pub(super) fn transfer_workspace_artifacts_tx(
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorktreeScratchBinding {
    Creation(String),
    Registration {
        artifact: Box<ArtifactView>,
        ready_at_ms: i64,
    },
}

pub(super) fn latest_cleanup_sweep_decisions(db: &Connection) -> Result<Option<(i64, i64, Value)>> {
    let latest = db
        .prepare_cached("SELECT seq, ts, data FROM events INDEXED BY events_kind WHERE kind=?1 ORDER BY seq DESC LIMIT 1")
        .map_err(sql_error!())?
        .query_row([CLEANUP_SWEEP_DECISIONS], |row| Ok((row.get(0)?, row.get(1)?, row.get::<_, String>(2)?)))
        .optional()
        .map_err(sql_error!())?;
    latest
        .map(|(seq, ts, data)| Ok((seq, ts, decode_json(&data)?)))
        .transpose()
}

pub(super) const REMOVED_ARTIFACT: &str = "json_extract(a.body, '$.state') = 'removed'";
pub(super) const CLEANUP_PLAN_AGE: &str = "json_extract(p.body, '$.created_at') <= :plan_cutoff";

pub(super) fn artifact_tombstone_select(plans: &str) -> String {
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
const UNBOUND_DELETE_PLAN: &str = "p.id NOT IN (
    SELECT COALESCE(json_extract(result,'$.__eliot_agent_delete.binding.cleanup.request.plan_id'),'')
    FROM writes WHERE method='agent.delete'
      AND json_extract(result,'$.__eliot_agent_delete.state')='pending'
)";

pub(super) fn settled_cleanup_plan_select() -> String {
    format!(
        "SELECT p.id FROM cleanup_plans p JOIN writes w ON w.id = p.apply_id
             WHERE w.method = 'cleanup.apply'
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

pub(super) fn stale_cleanup_plan_select() -> String {
    format!(
        "SELECT p.id FROM cleanup_plans p
        WHERE p.apply_id IS NULL AND {CLEANUP_PLAN_AGE} AND {UNBOUND_DELETE_PLAN}
        ORDER BY p.id LIMIT :plan_limit"
    )
}

pub(super) fn cleanup_metadata_cutoff(now: i64) -> i64 {
    now.saturating_sub(RETRY_WINDOW_MS + RETRY_CLOCK_SKEW_MS + 1)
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
pub(super) struct InitialCleanupDiscovery {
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

/// Registered branch rows that decoded, plus the count fenced out. One
/// corrupt ledger row must not fail the whole branch listing.
#[derive(Clone, Debug)]
pub struct RegisteredBranches {
    pub rows: Vec<ArtifactView>,
    pub unusable: usize,
}

pub enum CleanupJobReceipt {
    Apply(CleanupApplyResponse),
    Bulk(CleanupJobStatus),
}

mod replay;
pub(super) use replay::{AgentDeleteCleanup, unproven_agent_delete};

/// An apply can read back its exact workspace command even after a crash
/// between native removal and cleanup receipt settlement.
pub fn cleanup_worktree_command_id(apply_id: &str, artifact_id: &str) -> Result<String> {
    let apply = validate_ulid(apply_id)?;
    let digest = canonical::digest(&json!(["worktree.remove", apply_id, artifact_id]))?;
    let mut randomness = [0; 16];
    randomness[6..].copy_from_slice(&digest[..10]);
    Ok(Ulid::from_parts(apply.timestamp_ms(), u128::from_be_bytes(randomness)).to_string())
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
        let discovery = &mut self.initial_cleanup_discovery;
        for issue in issues.into_iter().filter(|issue| {
            !matches!(
                issue.reason.as_str(),
                "owned_root_scan_restarted" | "owned_root_scan_incomplete"
            )
        }) {
            discovery.unresolved += 1;
            discovery.timed_out +=
                usize::from(issue.reason == ErrorCode::InventoryTimeout.as_str());
            if discovery.issues.len() < MAX_CLEANUP_ITEMS - 1 {
                discovery.issues.push(issue);
            }
        }
        discovery.complete_through = complete_through;
        Ok(())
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

    pub fn artifact_capacity(&self) -> Result<ArtifactCapacityView> {
        self.ensure_committed_reads()?;
        artifact_capacity(&self.connection)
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
        let Some(agent) = self.get_agent(&preparation.agent)? else {
            return Ok(Some("workspace_binding_unverified".to_owned()));
        };
        if workspace != *preparation
            || workspace.target_generation != agent.generation
            || !matches!(
                workspace.phase,
                core::WorkspacePhase::Ready | core::WorkspacePhase::Failed
            )
            || !matches!(
                agent.state,
                AgentState::Stopped | AgentState::Failed | AgentState::Lost
            )
            || agent.observe_only
        {
            return Ok(Some("workspace_binding_unverified".to_owned()));
        }
        if agent.active_turn.is_some() {
            return Ok(Some("active_turn".to_owned()));
        }
        let agent_num = parse_agent_id(&agent.id)?;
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
                 WHEN capacity_generation IS NOT NULL THEN 'capacity_held' END
             FROM agents WHERE id=?1",
            params![agent_num],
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
            Some(&agent.id),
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

    pub(super) fn prune_cleanup_metadata(&mut self, now: i64) -> Result<(i64, i64)> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let cutoff = cleanup_metadata_cutoff(now);
        let plans = prune_settled_cleanup_plans_tx(&tx, cutoff)?
            + prune_stale_cleanup_plans_tx(&tx, cutoff)?;
        // The maximum sequence anchors later insertion and inventory cursors,
        // and native-session tombstones fence resuming the archived subject.
        let artifacts = tx
            .execute(
                &format!(
                    "DELETE FROM artifacts WHERE id IN ({})",
                    artifact_tombstone_select("cleanup_plans")
                ),
                named_params! { ":tombstone_limit": ARTIFACT_TOMBSTONE_BATCH },
            )
            .map_err(sql_error!())? as i64;
        commit_transaction(tx, &self.write_faulted)?;
        Ok((plans, artifacts))
    }

    pub fn record_automatic_cleanup(&mut self, data: Value, now: i64) -> Result<Event> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let event =
            insert_daemon_event(&tx, now, "cleanup.automatic", "cleanup", None, None, data)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(event)
    }

    pub fn record_automatic_cache_cleanup(
        &mut self,
        items: &[CleanupWorktreeCache],
        now: i64,
    ) -> Result<Event> {
        self.record_automatic_cleanup(
            json!({
                "plan_id": ulid::Ulid::generate().to_string(),
                "worktree_caches": items,
                "items": [],
                "reclaimed_bytes": items.iter().filter_map(|item| item.bytes).sum::<u64>(),
            }),
            now,
        )
    }

    pub fn record_cleanup_sweep_decisions(
        &mut self,
        total: usize,
        entries: &[(String, i64, String)],
        now: i64,
    ) -> Result<Option<Event>> {
        if total == 0
            && latest_cleanup_sweep_decisions(&self.connection)?
                .is_none_or(|(_, _, data)| data["total"].as_u64() == Some(0))
        {
            return Ok(None);
        }
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let event = insert_daemon_event(
            &tx,
            now,
            CLEANUP_SWEEP_DECISIONS,
            "cleanup",
            None,
            None,
            json!({"total": total, "worktrees": entries}),
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(Some(event))
    }

    /// Artifact rows of a stopped daemon's Store, read without a writer.
    pub fn list_artifacts_readonly(db_path: &Path) -> Result<Vec<ArtifactView>> {
        let Some(connection) = open_stopped_store_table(db_path, "artifacts")? else {
            return Ok(Vec::new());
        };
        let mut statement = connection
            .prepare("SELECT body FROM artifacts")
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
            .query_row("SELECT body FROM artifacts WHERE path=?1", [path], |r| {
                r.get(0)
            })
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
    pub fn generation_has_open_stop(&mut self, agent: &str, generation: i64) -> Result<bool> {
        self.ensure_committed_reads()?;
        let agent_num = parse_agent_id(agent)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(sql_error!())?;
        let (dispatched, unknown) = super::open_stops_tx(&tx, agent_num, generation)?;
        tx.commit().map_err(sql_error!(@ "COMMIT"))?;
        Ok(dispatched || unknown)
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

    pub fn known_native_session_artifact(
        &self,
        agent: &str,
        path: &str,
    ) -> Result<Option<ArtifactView>> {
        known_native_session_artifact(&self.connection, parse_agent_id(agent)?, path)
    }

    /// Return the OpenCode Agent whose exact removed legacy-login
    /// session can authorize retirement of its retained store directory.
    /// This is a synchronous read gate so callers can hold the Store lock
    /// across native proof and the subsequent custody write.
    pub fn retired_native_store_anchor(&self, agent_id: &str) -> Result<Agent> {
        self.ensure_committed_reads()?;
        let agent = self
            .get_agent(agent_id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "retired OpenCode Agent is absent"))?;
        let namespace = self.custody_namespace()?;
        validate_retired_opencode_agent(&self.connection, &agent, &namespace)?;

        let scope = agent.native_scope.as_deref().expect("validated scope");
        if scope.starts_with("opencode-login-store:") {
            ensure_shared_login_store_quiescent(&self.connection, &namespace)?;
        }
        Ok(agent)
    }

    /// Record a directory only after the caller has obtained native proof
    /// from the exact removed OpenCode session receipt. The caller holds the
    /// Store lock across the read gate and write. The
    /// ledger write is admitted only from the exact native proof; path
    /// rediscovery by itself does not establish ownership.
    pub fn record_retired_native_store(
        &mut self,
        artifact: ArtifactView,
        expected: &Agent,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let anchor = self.retired_native_store_anchor(&expected.id)?;
        if anchor.id != expected.id
            || anchor.generation != expected.generation
            || anchor.native_scope != expected.native_scope
            || anchor.native_ref != expected.native_ref
            || anchor.harness != expected.harness
            || artifact.agent != expected.id
            || artifact.generation != expected.generation
            || artifact.project != expected.project
            || artifact.kind != ArtifactKind::DataDir
            || artifact.purpose != core::api::SWARM_RETIRED_OPENCODE_STORE_PURPOSE
            || artifact.state != "registered"
            || artifact.path.trim().is_empty()
            || artifact.identity.trim().is_empty()
            || artifact.expires_at.is_some()
            || artifact.reconciliation.is_some()
            || artifact.git.is_some()
        {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "retired OpenCode store proof does not match its archived Agent",
            ));
        }

        if let Some(existing) = self.known_artifact_path(&artifact.path)? {
            if existing.agent != artifact.agent
                || existing.generation != artifact.generation
                || existing.project != artifact.project
                || existing.kind != artifact.kind
                || existing.purpose != artifact.purpose
                || existing.identity != artifact.identity
                || existing.state != "registered"
            {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "retired OpenCode store path has another active custody binding",
                ));
            }
            if self.artifact_registered_here(&existing)? {
                return Ok(());
            }
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "retired OpenCode store path is already registered without local custody",
            ));
        }
        let tombstone: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM artifacts
                   WHERE path='retired:'||id AND json_extract(body,'$.path')=?1)",
                [&artifact.path],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if tombstone {
            return Err(Error::new(
                ErrorCode::Conflict,
                "retired OpenCode store path is already tombstoned",
            ));
        }
        let path = artifact.path.clone();
        self.record_artifact_custody(artifact, true)?;
        let readback = self.known_artifact_path(&path)?.ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "retired OpenCode store custody is absent",
            )
        })?;
        if !self.artifact_registered_here(&readback)? {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "retired OpenCode store was not bound to this Store custody namespace",
            ));
        }
        Ok(())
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
    /// Page exact daemon-owned roots of ended Agents, including past generations.
    pub fn cleanup_owned_roots_page(&self, after: i64) -> Result<Vec<(i64, ArtifactView)>> {
        const PAGE: i64 = 64;
        self.ensure_committed_reads()?;
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT ar.seq,ar.body FROM artifacts ar JOIN agents a ON a.id=ar.agent
             WHERE ar.seq>?1 AND a.capacity_generation IS NULL
               AND (a.state IN ('stopped','failed') OR (a.archived=1 AND a.state IN ('idle','lost')))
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

    fn contains_owned_cleanup_child(&self, artifact: &ArtifactView) -> Result<bool> {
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

    /// Derive ownership from the retained generation's frozen workspace or
    /// profile, or from a recognized child of its exact durable artifact root.
    pub fn record_known_artifact(&mut self, artifact: ArtifactView) -> Result<()> {
        self.record_artifact_custody(artifact, false)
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

    /// Only use after this daemon exclusively created the directory. A read
    /// or rediscovery of an existing path cannot establish this binding.
    pub fn record_created_artifact(&mut self, artifact: ArtifactView) -> Result<()> {
        self.record_artifact_custody(artifact, true)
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

    fn record_artifact_custody(
        &mut self,
        mut artifact: ArtifactView,
        created_here: bool,
    ) -> Result<()> {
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
                if previous.generation != artifact.generation {
                    require_daemon_custody_room(&tx, agent_num, artifact.generation)?;
                }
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
                require_daemon_custody_room(&tx, agent_num, artifact.generation)?;
                artifact.id.clone_from(&existing.id);
                tx.execute(
                    "UPDATE artifacts SET generation=?1,body=?2 WHERE id=?3",
                    params![artifact.generation, encode_json(&artifact)?, artifact.id],
                )
                .map_err(sql_error!())?;
                super::insert_daemon_event(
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
        require_daemon_custody_room(&tx, agent_num, artifact.generation)?;
        let seq: i64 = tx
            .query_row("SELECT COALESCE(MAX(seq), 0) + 1 FROM artifacts", [], |r| {
                r.get(0)
            })
            .map_err(sql_error!())?;
        tx.execute(
            "INSERT INTO artifacts(id,agent,generation,path,body,seq,custody_namespace)
             VALUES (?1,?2,?3,?4,?5,?6,
                     CASE WHEN ?7 THEN (SELECT namespace FROM custody_binding WHERE singleton=1) END)",
            params![
                artifact.id,
                agent_num,
                artifact.generation,
                artifact.path,
                encode_json(&artifact)?,
                seq,
                created_here,
            ],
        )
        .map_err(sql_error!())?;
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

    /// Agent deletion must account for every retained independent session
    /// before it can retire the Agent rows.
    pub fn native_cleanup_history(&self, agent: &Agent) -> Result<Vec<ArtifactView>> {
        let mut rows = self.connection.prepare_cached(
            "SELECT body FROM artifacts WHERE agent=?1 AND json_extract(body,'$.kind')='native_session'
             AND json_extract(body,'$.state') NOT IN ('removed','released') ORDER BY seq LIMIT ?2"
        ).map_err(sql_error!())?;
        let items = rows
            .query_map(
                params![parse_agent_id(&agent.id)?, MAX_CLEANUP_ITEMS as i64 + 1],
                |row| row.get::<_, String>(0),
            )
            .map_err(sql_error!())?
            .map(|body| decode_typed_json::<ArtifactView>(&body.map_err(sql_error!())?))
            .collect::<Result<Vec<_>>>()?;
        if items.len() > MAX_CLEANUP_ITEMS || items.iter().any(|item| item.state != "registered") {
            return Err(native_cascade_custody_changed());
        }
        Ok(items)
    }

    /// Resolve exactly the registered session, never all sessions of its Agent.
    pub fn native_cleanup_owner(&self, principal: &str, artifact: &ArtifactView) -> Result<Agent> {
        let mut agent = self
            .get_agent(&artifact.agent)?
            .ok_or_else(native_cascade_custody_changed)?;
        let reference = artifact
            .path
            .strip_prefix(&format!("native:{}:", artifact.identity))
            .ok_or_else(native_cascade_custody_changed)?;
        if artifact.kind != ArtifactKind::NativeSession
            || !matches!(artifact.state.as_str(), "registered" | "unknown")
            || artifact.project != agent.project
            || artifact.purpose != agent.harness
            || agent.observe_only
            || agent.origin != core::AgentOrigin::Eliot
            || self
                .generation_custody_namespace(&agent.id, artifact.generation)?
                .as_deref()
                != Some(self.custody_namespace()?.as_str())
            || !self.cleanup_authorized(principal, artifact)?
            || !self.cleanup_agent_quiescent(artifact)?
        {
            return Err(native_cascade_custody_changed());
        }
        self.require_native_session_exclusive(&agent, &artifact.identity, reference)?;
        if agent.generation != artifact.generation
            || agent.native_ref.as_deref() != Some(reference)
            || agent.native_scope.as_ref() != Some(&artifact.identity)
        {
            if !self.native_history_matches(&agent, artifact)? {
                return Err(native_cascade_custody_changed());
            }
            agent.generation = artifact.generation;
            agent.native_scope = Some(artifact.identity.clone());
            agent.native_ref = Some(reference.to_owned());
        }
        Ok(agent)
    }

    fn native_history_matches(&self, agent: &Agent, artifact: &ArtifactView) -> Result<bool> {
        if artifact.kind != ArtifactKind::NativeSession
            || artifact.purpose != agent.harness
            || !agent.state.is_terminal()
            || agent.generation < artifact.generation
            || HarnessCapabilities::of(&agent.harness).native_archive
                == Some(core::api::harness::NativeArchiveBinding::FrozenStore)
            || (artifact.workspace_native_session()
                && agent.native_scope.as_ref() != Some(&artifact.identity))
        {
            return Ok(false);
        }
        self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE agent=?1 AND generation=?2 AND kind='session.ready'
                AND source='stream' AND json_extract(data,'$.native_scope')=?3
                AND 'native:'||?3||':'||json_extract(data,'$.native_ref')=?4)",
            params![parse_agent_id(&agent.id)?,artifact.generation,artifact.identity,artifact.path],
            |row| row.get(0)
        ).map_err(sql_error!())
    }

    /// Native-only descendants inherit the producer's custody without a new row.
    pub fn native_cleanup_children(
        &self,
        principal: &str,
        root: &ArtifactView,
        references: &[String],
        confirmed: Option<&[String]>,
    ) -> Result<Vec<CleanupNativeChild>> {
        self.ensure_committed_reads()?;
        let producer = self
            .get_agent(&root.agent)?
            .ok_or_else(native_cascade_custody_changed)?;
        let scope = &root.identity;
        let mut seen = HashSet::new();
        if references.len() >= MAX_CLEANUP_ITEMS {
            return Err(Error::new(
                ErrorCode::NativeDeleteRefused,
                "native subtree exceeds cleanup bound",
            ));
        }
        references.iter().map(|reference| {
            let path = format!("native:{scope}:{reference}");
            if path == root.path || reference.is_empty() || reference.len() > 512
                || reference.chars().any(char::is_control) || !seen.insert(reference)
            {
                return Err(native_cascade_custody_changed());
            }
            let mut artifact = self.known_artifact_path(&path)?;
            if artifact.is_none() && self.connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM artifacts WHERE path='retired:'||id
                 AND json_extract(body,'$.kind')='native_session' AND json_extract(body,'$.path')=?1)",
                [&path], |row| row.get::<_,bool>(0)
            ).map_err(sql_error!())? {
                return Err(native_cascade_custody_changed());
            }
            let owner = if let Some(row) = &artifact {
                let child = self.get_agent(&row.agent)?.ok_or_else(native_cascade_custody_changed)?;
                if child.id != producer.id {
                    let observed: bool = self.connection.query_row(
                        "SELECT EXISTS(SELECT 1 FROM native_child_registrations
                         WHERE child=?1 AND producer=?2 AND producer_generation=?3
                         AND json_extract(request,'$.native_scope')=?4 AND json_extract(request,'$.native_ref')=?5)",
                        params![parse_agent_id(&child.id)?,parse_agent_id(&root.agent)?,root.generation,scope,reference], |r| r.get(0)
                    ).map_err(sql_error!())?;
                    if child.root != producer.root || child.harness != producer.harness
                        || child.project != producer.project || !child.state.is_terminal()
                        || child.native_scope.as_ref() != Some(scope) || child.native_ref.as_ref() != Some(reference)
                        || self.native_child_archive_blocker(&child)?.is_some()
                        || !(observed && child.observe_only && child.origin == core::AgentOrigin::Native
                            || !child.observe_only && child.origin == core::AgentOrigin::Eliot
                            && child.parent.as_ref() == Some(&producer.id))
                        || self.generation_custody_namespace(&child.id, child.generation)?.as_deref()
                            != Some(self.custody_namespace()?.as_str())
                    {
                        return Err(native_cascade_custody_changed());
                    }
                }
                child
            } else {producer.clone()};
            self.require_native_session_exclusive(&owner, scope, reference)?;
            if let Some(row) = &mut artifact {
                let state = match confirmed {
                    Some(ids) if ids.contains(reference) => "removed",
                    Some(_) => "unknown",
                    None => "registered",
                };
                if row.generation != owner.generation || row.kind != ArtifactKind::NativeSession || row.path != path
                    || row.identity != *scope || row.purpose != root.purpose
                    || row.project != root.project || row.state != state
                    || !self.cleanup_authorized(principal,row)? || !self.cleanup_agent_quiescent(row)?
                {
                    return Err(native_cascade_custody_changed());
                }
                row.state = "registered".to_owned();
            }
            Ok(CleanupNativeChild {
                agent: owner.id, generation: owner.generation, native_ref: reference.clone(), artifact,
            })
        }).collect()
    }

    fn require_native_session_exclusive(
        &self,
        agent: &Agent,
        scope: &str,
        reference: &str,
    ) -> Result<()> {
        let conflict: bool = self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM agents WHERE native_scope=?1 AND native_ref=?2 AND id<>?3)
                OR EXISTS(SELECT 1 FROM task_attempt_custody WHERE native_scope=?1 AND native_ref=?2)
                OR EXISTS(SELECT 1 FROM task_adoption_receipts WHERE native_scope=?1 AND native_ref=?2)
                OR EXISTS(SELECT 1 FROM task_adoption_pending WHERE native_scope=?1 AND native_ref=?2)
                OR EXISTS(SELECT 1 FROM processes WHERE state IN ('running','unknown')
                   AND (owner GLOB 'agent:a'||?3||'#*' OR owner GLOB 'workspace:a'||?3||'#*'))",
            params![scope,reference,parse_agent_id(&agent.id)?], |r| r.get(0)
        ).map_err(sql_error!())?;
        if conflict || scope.trim().is_empty() || reference.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::NativeDeleteRefused,
                "native session custody is not exclusive",
            ));
        }
        Ok(())
    }

    pub fn cleanup_authorized(&self, principal: &str, artifact: &ArtifactView) -> Result<bool> {
        Self::cleanup_authorized_at(&self.connection, principal, artifact)
    }

    fn cleanup_authorized_at(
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
    pub fn cleanup_manual_inventory(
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
                     WHERE seq > ?1 AND seq <= ?2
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
                            && (owner_review || artifact.kind == ArtifactKind::NativeSession)))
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

    pub fn cleanup_replay<T: DeserializeOwned>(
        &self,
        principal: &str,
        id: &str,
        method: &str,
        payload: &Value,
    ) -> Result<Option<T>> {
        replay_cleanup_write(
            &self.connection,
            principal,
            id,
            method,
            &canonical::digest(payload)?,
        )
    }

    pub fn cleanup_job_receipt(&self, principal: &str, id: &str) -> Result<CleanupJobReceipt> {
        self.ensure_committed_reads()?;
        let Some((author, method, _, result)) = write_binding(&self.connection, id)? else {
            return Err(Error::new(ErrorCode::NotFound, "cleanup receipt absent"));
        };
        if !matches!(method.as_str(), "cleanup.apply" | "cleanup.apply_all") {
            return Err(Error::new(ErrorCode::NotFound, "cleanup receipt absent"));
        }
        if author != principal {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "cleanup receipt belongs to another principal",
            ));
        }
        if method == "cleanup.apply" {
            read_cleanup_receipt(&result).map(CleanupJobReceipt::Apply)
        } else {
            read_cleanup_receipt(&result).map(CleanupJobReceipt::Bulk)
        }
    }

    /// Use the authority of one reserved cleanup item without changing its
    /// caller identity or enabling direct Agent worktree commands.
    pub fn submit_manager_worktree_cleanup(
        &mut self,
        principal: &str,
        apply_id: &str,
        artifact_id: &str,
        request: &SubmitCommand,
        now: i64,
    ) -> Result<Admission> {
        self.ensure_writer_healthy()?;
        let candidate =
            reserved_manager_worktree(&self.connection, principal, apply_id, artifact_id)?;
        let artifact = &candidate.artifact;
        let planned_args = manager_worktree_args(&candidate)?;
        if request.verb != "worktree.remove"
            || request.id != cleanup_worktree_command_id(apply_id, artifact_id)?
            || request.target.as_deref() != Some(artifact.agent.as_str())
            || request.expected_generation != Some(artifact.generation)
            || request.args != planned_args
            || !self.cleanup_agent_quiescent(artifact)?
        {
            return Err(manager_cleanup_refused());
        }
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let admission = admission::submit_manager_worktree_cleanup_tx(
                &tx,
                principal,
                request,
                (apply_id, artifact_id),
                now,
            )?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(admission)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn update_cleanup_job(
        &mut self,
        principal: &str,
        id: &str,
        method: &str,
        result: &impl serde::Serialize,
        finished_at: Option<i64>,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let mut result = serde_json::to_value(result)
            .map_err(|_| Error::new(ErrorCode::Internal, "cleanup receipt cannot encode"))?;
        if let Some(finished_at) = finished_at {
            result["finished_at"] = Value::from(finished_at);
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        update_cleanup_result(&tx, principal, id, method, &result)?;
        commit_transaction(tx, &self.write_faulted)
    }

    /// An interrupted bulk traversal keeps its last tallies and page receipt.
    /// Daemon startup has exclusive Store custody and never resumes effects.
    pub fn interrupt_bulk_cleanup_jobs(&mut self, now: i64) -> Result<()> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        interrupt_running_bulk_cleanup_writes(&tx, now).map_err(sql_error!())?;
        commit_transaction(tx, &self.write_faulted)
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
        if artifact_capacity(&tx)?.active >= ACTIVE_ARTIFACT_LIMIT {
            return Err(Error::new(
                ErrorCode::Unavailable,
                "active artifact registration limit reached; see Owner artifact capacity status",
            ));
        }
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
        let body = encode_json(&artifact)?;
        let seq: i64 = tx
            .query_row("SELECT COALESCE(MAX(seq), 0) + 1 FROM artifacts", [], |r| {
                r.get(0)
            })
            .map_err(sql_error!())?;
        tx.execute(
            "INSERT INTO artifacts(id,agent,generation,path,body,seq) VALUES (?1,?2,?3,?4,?5,?6)",
            params![artifact.id, num, generation, artifact.path, body, seq],
        )
        .map_err(sql_error!())?;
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

    fn settle_artifact_readback(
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

    /// Retain one cleanup plan preview. A full ledger self-heals before it
    /// refuses admission: the retain reclaims fully settled consumed plans,
    /// receipt-less consumed plans with terminal settlement, and abandoned
    /// never-consumed previews, oldest first, so ordinary preview/apply
    /// cycles can never wedge the ledger. Plans with an outstanding `unknown`
    /// attempt, receipt-less consumed plans with an uncertain outcome, and
    /// fresh previews are never reclaimed. Anything still full afterwards
    /// keeps the `unavailable` refusal, naming stranded receipt-less plans as
    /// the blocker when they are the reason: delete or settle plans through
    /// the ordinary apply/settle paths and preview again.
    pub fn retain_cleanup_plan(
        &mut self,
        principal: &str,
        plan: &CleanupPlan,
        now: i64,
    ) -> Result<()> {
        self.retain_cleanup_plan_page(principal, plan, None, now)
    }

    pub fn retain_cleanup_plan_page(
        &mut self,
        principal: &str,
        plan: &CleanupPlan,
        listing: Option<&str>,
        now: i64,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        Self::retain_cleanup_plan_tx(&tx, principal, plan, listing, now)?;
        commit_transaction(tx, &self.write_faulted)
    }

    pub(super) fn retain_cleanup_plan_tx(
        tx: &Transaction<'_>,
        principal: &str,
        plan: &CleanupPlan,
        listing: Option<&str>,
        now: i64,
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
        let mut count: i64 = tx
            .query_row("SELECT COUNT(*) FROM cleanup_plans", [], |r| r.get(0))
            .map_err(sql_error!())?;
        if count >= MAX_CLEANUP_PLANS {
            count -= prune_reclaimable_cleanup_plans_tx(tx, now)?;
            if count >= MAX_CLEANUP_PLANS {
                let stranded = count_stranded_consumed_plans_tx(tx)?;
                return Err(Error::new(
                    ErrorCode::Unavailable,
                    if stranded > 0 {
                        format!(
                            "cleanup plan ledger is full (1024 entries); {stranded} consumed plans stranded by uncertain settlement (receipt pruned)"
                        )
                    } else {
                        "cleanup plan ledger is full (1024 entries)".to_owned()
                    },
                ));
            }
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

    pub fn cleanup_plan(&self, principal: &str, id: &str) -> Result<CleanupPlan> {
        let row: Option<(String, String)> = self
            .connection
            .query_row(
                "SELECT principal,body FROM cleanup_plans WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let (author, body) =
            row.ok_or_else(|| Error::new(ErrorCode::NotFound, "cleanup plan absent"))?;
        if author != principal {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "cleanup plan belongs to another principal",
            ));
        }
        serde_json::from_str(&body)
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cleanup plan row"))
    }

    // Keep each persisted page bounded and carry over only the explicit
    // selection when the Owner or Agent applies across the same listing.
    fn cleanup_listing_selection(
        &self,
        principal: &str,
        plan: &CleanupPlan,
        selected: &[String],
    ) -> Result<Vec<CleanupCandidate>> {
        let mut candidates: BTreeMap<String, CleanupCandidate> = plan
            .items
            .iter()
            .filter(|item| selected.contains(&item.artifact.id))
            .map(|item| (item.artifact.id.clone(), item.clone()))
            .collect();
        let mut stmt = self.connection.prepare_cached(
            "SELECT item.value FROM cleanup_plans base JOIN cleanup_plans page
              ON page.principal=base.principal AND page.assignment_binding IS base.assignment_binding
              AND json_extract(page.body,'$.listing')=json_extract(base.body,'$.listing')
             CROSS JOIN json_each(page.body,'$.items') item
             WHERE base.id=?1 AND base.principal=?2 AND page.id<>base.id AND page.apply_id IS NULL
               AND json_extract(item.value,'$.artifact.id') IN (SELECT value FROM json_each(?3))
             ORDER BY page.rowid DESC",
        ).map_err(sql_error!())?;
        let mut rows = stmt
            .query(params![plan.plan_id, principal, encode_json(&selected)?])
            .map_err(sql_error!())?;
        while candidates.len() < selected.len() {
            let Some(row) = rows.next().map_err(sql_error!())? else {
                break;
            };
            let raw: String = row.get(0).map_err(sql_error!())?;
            let candidate: CleanupCandidate = serde_json::from_str(&raw)
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cleanup candidate"))?;
            candidates
                .entry(candidate.artifact.id.clone())
                .or_insert(candidate);
        }
        selected.iter().map(|id| {
            candidates.remove(id).filter(|candidate| candidate.verdict == "safe").ok_or_else(|| {
                Error::new(ErrorCode::Invalid, "cleanup selection names an artifact that is not a safe candidate of the plan")
            })
        }).collect()
    }

    /// Persist unknown outcomes before any external effect. A consumed plan cannot
    /// be applied under a different id, even after write-history retention.
    pub fn begin_cleanup_apply(
        &mut self,
        principal: &str,
        request: &CleanupApplyRequest,
        now: i64,
        job: bool,
    ) -> Result<ReservedCleanup> {
        let mode = if job {
            CleanupAdmission::Job
        } else {
            CleanupAdmission::Explicit
        };
        self.reserve_cleanup_apply(principal, request, now, mode)
    }

    pub fn begin_automatic_cleanup_apply(
        &mut self,
        request: &CleanupApplyRequest,
        now: i64,
    ) -> Result<ReservedCleanup> {
        self.reserve_cleanup_apply("owner", request, now, CleanupAdmission::Automatic)
    }

    fn reserve_cleanup_apply(
        &mut self,
        principal: &str,
        request: &CleanupApplyRequest,
        now: i64,
        mode: CleanupAdmission,
    ) -> Result<ReservedCleanup> {
        self.ensure_writer_healthy()?;
        request.validate()?;
        let payload = serde_json::to_value(request)
            .map_err(|_| Error::new(ErrorCode::Invalid, "cleanup request cannot encode"))?;
        // Exact replay precedes plan load: a settled plan may already have
        // been reclaimed from the ledger while its receipt is retained, and
        // the retry must still read back the retained response instead of
        // `not_found` for the missing plan row.
        if let Some(mut response) = self.cleanup_replay::<CleanupApplyResponse>(
            principal,
            &request.id,
            "cleanup.apply",
            &payload,
        )? {
            let plan = match self.cleanup_plan(principal, &request.plan_id) {
                Ok(plan) => plan,
                Err(error) if error.code == ErrorCode::NotFound => CleanupPlan {
                    plan_id: request.plan_id.clone(),
                    created_at: 0,
                    items: Vec::new(),
                    worktree_caches: Vec::new(),
                    held_worktrees: Vec::new(),
                    inventory_issues: Vec::new(),
                    truncated: false,
                    continuation: None,
                },
                Err(error) => return Err(error),
            };
            if response.items.iter().any(|item| item.outcome == "unknown") {
                let tx = self
                    .connection
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(sql_error!())?;
                replay::reconcile_worktrees(&tx, principal, request, &plan, &mut response)?;
                commit_transaction(tx, &self.write_faulted)?;
            }
            return Ok((plan, response, None));
        }
        let mut plan = self.cleanup_plan(principal, &request.plan_id)?;
        validate_external_call_id(&self.connection, &request.id, now)?;
        let mut selected_plan = None;
        if let Some(selected) = &request.artifacts {
            // Nested bindings are explicitly selectable but never a second dispatch.
            let selected: Vec<_> =
                selected
                    .iter()
                    .filter(|id| {
                        !plan.items.iter().any(|root| {
                            root.verdict == "safe"
                                && root.artifact.workspace_native_session()
                                && request.selects(&root.artifact.id)
                                && root.native_cascade.iter().flatten().any(|child| {
                                    child.artifact.as_ref().is_some_and(|a| a.id == **id)
                                })
                        })
                    })
                    .cloned()
                    .collect();
            if selected.iter().any(|id| {
                !plan
                    .items
                    .iter()
                    .any(|item| item.verdict == "safe" && item.artifact.id == *id)
            }) {
                plan.items = self.cleanup_listing_selection(principal, &plan, &selected)?;
                selected_plan = Some(encode_json(&plan)?);
            }
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let response =
            Self::admit_cleanup_apply_tx(&tx, principal, request, &plan, selected_plan, now, mode)?;
        commit_transaction(tx, &self.write_faulted)?;
        let paths = self.track_cleanup_attempt(&plan, &response);
        Ok((plan, response, Some(paths)))
    }

    pub(super) fn admit_cleanup_apply_tx(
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
            let retained: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM agents WHERE id=?1)",
                    [agent],
                    |r| r.get(0),
                )
                .map_err(sql_error!())?;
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

    pub(super) fn track_cleanup_attempt(
        &mut self,
        plan: &CleanupPlan,
        response: &CleanupApplyResponse,
    ) -> Arc<Vec<String>> {
        let paths = Arc::new(
            plan.items
                .iter()
                .zip(&response.items)
                .filter(|(_, outcome)| outcome.outcome == "unknown")
                .flat_map(|(item, _)| {
                    // A root DELETE also owns its registered descendants until settlement.
                    std::iter::once(item.artifact.path.clone()).chain(
                        item.native_cascade
                            .iter()
                            .flatten()
                            .filter_map(|child| child.artifact.as_ref())
                            .map(|artifact| artifact.path.clone()),
                    )
                })
                .collect(),
        );
        self.cleanup_attempts
            .retain(|attempt| attempt.strong_count() != 0);
        self.cleanup_attempts.push(Arc::downgrade(&paths));
        paths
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

    pub fn cleanup_agent_quiescent(&self, artifact: &ArtifactView) -> Result<bool> {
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
                    return Ok(false);
                }
                Err(error) => return Err(error),
            };
            return Ok(agent.generation == artifact.generation
                && agent.project == artifact.project
                && artifact.state == "registered"
                && self.artifact_registered_here(artifact)?);
        }
        let Some(agent) = self.get_agent(&artifact.agent)? else {
            return Ok(false);
        };
        if (artifact.kind == ArtifactKind::Worktree || artifact.purpose == "Swarm chat directory")
            && workspace_has_unknown_native_session(&self.connection, &agent, &artifact.path)?
        {
            return Ok(false);
        }
        let probe = agent.is_automatic_provider_probe();
        let owned_child = self.contains_owned_cleanup_child(artifact)?;
        let archived_idle_cargo = owned_child
            && agent.archived
            && agent.state == AgentState::Idle
            && artifact.kind == ArtifactKind::Build;
        // The workspace row is the live custody binding for a managed
        // worktree: resume, restart-resume and switch advance the agent
        // generation (and re-bind the workspace) without rolling the
        // creation-time artifact fence forward. A fence from an older
        // generation of the same agent and path is stale metadata, not a
        // live generation the owner must still resolve.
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
        let ended_tree = cleanup_terminal(agent.state) || agent.state == AgentState::Lost;
        if artifact.generation > agent.generation
            || (agent.generation != artifact.generation
                && !owned_child
                && !workspace_bound
                && !self.native_history_matches(&agent, artifact)?)
            || !(ended_tree || archived_idle_cargo)
        {
            return Ok(false);
        }
        let agent_num = parse_agent_id(&agent.id)?;
        if owned_child {
            let held: bool = self
                .connection
                .query_row(
                    "SELECT capacity_generation IS NOT NULL OR EXISTS (
                   SELECT 1 FROM processes INDEXED BY processes_live_owner
                   WHERE state IN ('running','unknown') AND
                     (owner GLOB 'agent:a'||?1||'#*' OR owner GLOB 'workspace:a'||?1||'#*')
                 ) OR EXISTS (
                    SELECT 1 FROM goal_markers WHERE agent=?1 AND state IN ('running','unknown')
                 )
                 FROM agents WHERE id=?1",
                    [agent_num],
                    |r| r.get(0),
                )
                .map_err(sql_error!())?;
            if held || has_unknown_gate(&self.connection, agent_num)? {
                return Ok(false);
            }
        }
        if artifact.purpose == "Swarm chat directory" {
            let Some(workspace) = agent.workspace.as_deref() else {
                return Ok(false);
            };
            if !agent.chat || !self.artifact_workspace_exclusive(workspace)? {
                return Ok(false);
            }
        }
        if ended_tree {
            return self.cleanup_ended_tree_residue_clear(artifact, &agent, agent_num);
        }
        if artifact.kind == ArtifactKind::Worktree && has_unknown_gate(&self.connection, agent_num)?
        {
            return Ok(false);
        }
        let sources: bool = self.connection.query_row("SELECT EXISTS(SELECT 1 FROM source_state WHERE agent=?1 AND state='open' AND source NOT IN ('daemon','os','git','workspace_process'))",[parse_agent_id(&agent.id)?],|r|r.get(0)).map_err(sql_error!())?;
        let pending: bool = self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM commands WHERE target=?1
             AND state IN ('accepted','queued','dispatched','unknown')
             AND NOT (?2 AND state='unknown' AND (verb IN ('launch','stop') OR (verb='send' AND probe=1))))",
            params![parse_agent_id(&agent.id)?,probe], |r|r.get(0)).map_err(sql_error!())?;
        let live_process: bool = self.connection.query_row("SELECT EXISTS(SELECT 1 FROM processes WHERE owner IN (?1,?2) AND state != 'exited')",params![format!("agent:{}#{}",agent.id,agent.generation),format!("workspace:{}#{}",agent.id,agent.generation)],|r|r.get(0)).map_err(sql_error!())?;
        Ok(!sources && !pending && !live_process)
    }

    /// Residue rule for ended agent trees: quiescent unless queued input, a
    /// live process, or an open Task Attempt holds the artifact path.
    /// Dispatched and unknown residue on a dead agent stays in the ledger
    /// for audit; worktree dirt is still kept by preflight and apply
    /// rechecks, and live agents never reach this path.
    fn cleanup_ended_tree_residue_clear(
        &self,
        artifact: &ArtifactView,
        agent: &Agent,
        agent_num: i64,
    ) -> Result<bool> {
        let queued_input: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM commands WHERE target=?1 AND (generation>=?2 OR generation IS NULL) AND state IN ('accepted','queued'))",
                params![agent_num, agent.generation],
                |r| r.get(0),
            )
            .map_err(sql_error!())?;
        if queued_input {
            return Ok(false);
        }
        let live_running: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM processes WHERE owner IN (?1,?2) AND state='running')",
                params![
                    format!("agent:{}#{}", agent.id, agent.generation),
                    format!("workspace:{}#{}", agent.id, agent.generation)
                ],
                |r| r.get(0),
            )
            .map_err(sql_error!())?;
        if live_running {
            return Ok(false);
        }
        Ok(!open_task_attempt_holds_path(
            &self.connection,
            &artifact.path,
        )?)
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

    pub fn settle_project_cleanup(
        &mut self,
        request: &CleanupApplyRequest,
        response: &CleanupApplyResponse,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        update_cleanup_receipt(&tx, "owner", request, response)?;
        commit_transaction(tx, &self.write_faulted)
    }

    pub fn settle_cleanup_item(
        &mut self,
        principal: &str,
        request: &CleanupApplyRequest,
        response: &mut CleanupApplyResponse,
        artifact: &ArtifactView,
        outcome: &CleanupItemOutcome,
    ) -> Result<()> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if artifact.kind != ArtifactKind::NativeSession {
            Self::settle_cleanup_item_tx(&tx, principal, request, response, artifact, outcome)?;
            return commit_transaction(tx, &self.write_faulted);
        }
        let mut outcome = outcome.clone();
        settle_native_cascade(&tx, principal, request, artifact, &mut outcome)?;
        let mut settled = response.clone();
        let root = settled
            .items
            .iter_mut()
            .find(|item| item.artifact_id == artifact.id)
            .ok_or_else(native_cascade_custody_changed)?;
        *root = outcome.clone();
        for child in outcome.native_cascade.iter().flatten() {
            if let Some(row) = &child.artifact
                && let Some(item) = settled
                    .items
                    .iter_mut()
                    .find(|item| item.artifact_id == row.id)
            {
                item.outcome = if child.already_removed()
                    || outcome.native_effects.contains(&child.native_ref)
                {
                    "removed"
                } else if outcome.outcome == "unknown" {
                    "unknown"
                } else {
                    "skipped"
                }
                .to_owned();
                item.reason = Some("native_cascade".to_owned());
            }
        }
        Self::settle_cleanup_item_tx(&tx, principal, request, &settled, artifact, &outcome)?;
        commit_transaction(tx, &self.write_faulted)?;
        *response = settled;
        Ok(())
    }

    fn settle_cleanup_item_tx(
        tx: &Transaction<'_>,
        principal: &str,
        request: &CleanupApplyRequest,
        response: &CleanupApplyResponse,
        artifact: &ArtifactView,
        outcome: &CleanupItemOutcome,
    ) -> Result<()> {
        update_cleanup_receipt(tx, principal, request, response)?;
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

/// Native artifact paths name sessions, not directories. Check every unknown
/// binding, including older generations and observed children of a producer.
pub(crate) fn workspace_has_unknown_native_session(
    connection: &Connection,
    owner: &Agent,
    path: &str,
) -> Result<bool> {
    let mut statement = connection
        .prepare_cached(&format!(
            "SELECT a.id=?1 OR COALESCE(a.root,a.id)=?2 OR n.producer IS ?1
                OR COALESCE(p.root,p.id,0)=?2
                OR COALESCE(json_extract(ar.body,'$.tree[#-1]') GLOB ?3,0),
                a.workspace,p.workspace
         FROM (
             SELECT agent,body FROM artifacts INDEXED BY artifacts_unknown_agent
             WHERE json_extract(body,'$.state')='unknown'
               AND json_extract(body,'$.kind')='native_session'
             UNION ALL
             SELECT agent,body FROM artifacts WHERE id IN ({PENDING_NATIVE_ONLY})
         ) ar
         JOIN agents a ON a.id=ar.agent
         LEFT JOIN native_child_registrations n ON n.child=a.id
         LEFT JOIN agents p ON p.id=n.producer"
        ))
        .map_err(sql_error!())?;
    let mut rows = statement
        .query(params![
            parse_agent_id(&owner.id)?,
            parse_agent_id(&owner.root)?,
            format!("{}:*", owner.root),
        ])
        .map_err(sql_error!())?;
    let path = cleanup_path(path);
    while let Some(row) = rows.next().map_err(sql_error!())? {
        if row.get::<_, bool>(0).map_err(sql_error!())? {
            return Ok(true);
        }
        for column in [1, 2] {
            if let Some(workspace) = row.get::<_, Option<String>>(column).map_err(sql_error!())?
                && cleanup_path(&workspace).starts_with(&path)
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// A child with no artifact is still reserved by its original root receipt.
pub(crate) fn require_native_cleanup_unreserved(
    connection: &Connection,
    scope: &str,
    reference: &str,
) -> Result<()> {
    let reserved: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM cleanup_plans p JOIN writes w ON w.id=p.apply_id
          CROSS JOIN json_each(w.result,'$.items') r
          JOIN artifacts a ON a.id=json_extract(r.value,'$.artifact_id')
          WHERE w.method='cleanup.apply' AND json_extract(r.value,'$.outcome')='unknown'
            AND json_extract(a.body,'$.kind')='native_session' AND json_extract(a.body,'$.identity')=?1
            AND (a.path='native:'||?1||':'||?2 OR EXISTS(
              SELECT 1 FROM json_each(r.value,'$.native_cascade') c WHERE json_extract(c.value,'$.native_ref')=?2)))",
        params![scope,reference], |r| r.get(0)
    ).map_err(sql_error!())?;
    if reserved {
        return Err(Error::new(
            ErrorCode::Busy,
            "native session cleanup is unresolved",
        ));
    }
    Ok(())
}

fn native_cascade_custody_changed() -> Error {
    Error::new(
        ErrorCode::SourceIntegrity,
        "retained native cleanup custody differs",
    )
}

fn native_cascade_binding(
    connection: &Connection,
    expected: &ArtifactView,
) -> Result<(String, ArtifactView)> {
    let current: String = connection
        .query_row(
            "SELECT body FROM artifacts WHERE id=?1 AND agent=?2 AND generation=?3 AND path=?4",
            params![
                expected.id,
                parse_agent_id(&expected.agent)?,
                expected.generation,
                expected.path
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(native_cascade_custody_changed)?;
    let row = decode_typed_json::<ArtifactView>(&current)?;
    Ok((current, row))
}

fn native_root_absent(root: &ArtifactView, receipt: &CleanupItemOutcome) -> bool {
    root.workspace_native_session()
        && receipt
            .native_effects
            .iter()
            .any(|id| root.path == format!("native:{}:{id}", root.identity))
}

/// A removed root is a recovery anchor only for the original receipt that
/// proved it absent. Older partial settlements can still have an unknown row.
fn require_native_cascade_root(
    connection: &Connection,
    root: &ArtifactView,
    prior: &CleanupItemOutcome,
) -> Result<()> {
    let (_, mut current) = native_cascade_binding(connection, root)?;
    if current.state != "unknown"
        && !(current.state == "removed" && native_root_absent(root, prior))
    {
        return Err(native_cascade_custody_changed());
    }
    current.state.clone_from(&root.state);
    if current != *root {
        return Err(native_cascade_custody_changed());
    }
    Ok(())
}

fn transition_native_cascade_artifact(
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

fn confirmed_native_effects<'a>(
    root: &ArtifactView,
    cascade: &[CleanupNativeChild],
    outcome: &'a CleanupItemOutcome,
) -> Result<HashSet<&'a str>> {
    let confirmed: HashSet<_> = outcome.native_effects.iter().map(String::as_str).collect();
    if confirmed.len() != outcome.native_effects.len()
        || confirmed.iter().any(|id| {
            !cascade.iter().any(|child| child.native_ref == *id)
                && !(root.workspace_native_session()
                    && root.path == format!("native:{}:{id}", root.identity))
        })
        || (outcome.outcome == "removed"
            && root.workspace_native_session()
            && outcome.native_cascade.is_some()
            && !native_root_absent(root, outcome))
        || (outcome.outcome == "removed"
            && cascade.iter().any(|child| {
                !child.already_removed() && !confirmed.contains(child.native_ref.as_str())
            }))
        || (matches!(outcome.outcome.as_str(), "skipped" | "failed")
            && !confirmed.is_empty()
            && outcome.reason.as_deref() != Some(ErrorCode::NativeDeleteRefused.as_str()))
    {
        return Err(native_cascade_custody_changed());
    }
    Ok(confirmed)
}

fn settle_native_cascade(
    tx: &Transaction<'_>,
    principal: &str,
    request: &CleanupApplyRequest,
    root: &ArtifactView,
    outcome: &mut CleanupItemOutcome,
) -> Result<()> {
    // One existing apply plan and receipt own every sibling effect.
    let raw: String = tx
        .query_row(
            "SELECT body FROM cleanup_plans WHERE id=?1 AND principal=?2 AND apply_id=?3",
            params![request.plan_id, principal, request.id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?
        .ok_or_else(native_cascade_custody_changed)?;
    let plan: CleanupPlan = decode_typed_json(&raw)?;
    let Some(cascade) = plan
        .items
        .iter()
        .find(|item| item.artifact.id == root.id)
        .and_then(|item| item.native_cascade.as_ref())
    else {
        return if outcome.native_effects.is_empty() {
            Ok(())
        } else {
            Err(native_cascade_custody_changed())
        };
    };
    if (principal != "owner" && !root.workspace_native_session())
        || outcome.native_cascade.as_ref() != Some(cascade)
    {
        return Err(native_cascade_custody_changed());
    }
    let receipt: CleanupApplyResponse = replay_cleanup_write(
        tx,
        principal,
        &request.id,
        "cleanup.apply",
        &canonical::digest_serializable(request)?,
    )?
    .ok_or_else(native_cascade_custody_changed)?;
    let prior = receipt
        .items
        .iter()
        .find(|item| {
            item.artifact_id == root.id
                && item.outcome == "unknown"
                && item.native_cascade.as_ref() == Some(cascade)
        })
        .ok_or_else(native_cascade_custody_changed)?;
    require_native_cascade_root(tx, root, prior)?;
    let previous = confirmed_native_effects(root, cascade, prior)?;
    // A pre-dispatch refusal releases only the remaining reservations.
    // Never reverse a committed child removal or lose its receipt on retry.
    let refused = outcome.outcome == "skipped"
        && outcome.reason.as_deref() == Some(ErrorCode::NativeDeleteRefused.as_str());
    if refused {
        outcome.native_effects.clone_from(&prior.native_effects);
        // A native-only descendant has no independent ledger row. Keep its
        // original recovery anchor until the retained inventory settles it.
        if !previous.is_empty()
            && cascade.iter().any(|child| {
                child.artifact.is_none() && !previous.contains(child.native_ref.as_str())
            })
        {
            outcome.outcome = "unknown".to_owned();
        }
    }
    let confirmed = confirmed_native_effects(root, cascade, outcome)?;
    if !previous.is_subset(&confirmed) {
        return Err(native_cascade_custody_changed());
    }
    for child in cascade {
        let Some(artifact) = &child.artifact else {
            continue;
        };
        if child.already_removed() {
            continue;
        }
        let state = if confirmed.contains(child.native_ref.as_str()) {
            "removed"
        } else if refused && outcome.outcome == "skipped" {
            "registered"
        } else {
            "unknown"
        };
        let before = if previous.contains(child.native_ref.as_str()) {
            "removed"
        } else {
            "unknown"
        };
        transition_native_cascade_artifact(tx, artifact, before, state)?;
    }
    Ok(())
}

fn cleanup_root_has_descendants(connection: &Connection, root: &ArtifactView) -> Result<bool> {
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

fn require_daemon_custody_room(connection: &Connection, agent: i64, generation: i64) -> Result<()> {
    let count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM artifacts WHERE agent=?1 AND generation=?2
      AND json_extract(body,'$.state') IN ('registered','unknown','ownership_root')",
            params![agent, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if count >= DAEMON_CUSTODY_LIMIT_PER_GENERATION {
        return Err(Error::new(
            ErrorCode::Unavailable,
            "daemon artifact custody limit reached for this Agent generation",
        ));
    }
    Ok(())
}

fn known_native_session_artifact(
    connection: &Connection,
    agent: i64,
    path: &str,
) -> Result<Option<ArtifactView>> {
    let body: Option<String> = connection
        .query_row(
            "SELECT body FROM artifacts WHERE agent=?1
             AND json_extract(body,'$.kind')='native_session'
             AND (path=?2 OR (path='retired:'||id AND json_extract(body,'$.path')=?2))
             ORDER BY (json_extract(body,'$.state')='removed') ASC, generation DESC LIMIT 1",
            params![agent, path],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    body.map(|body| {
        serde_json::from_str(&body).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "invalid native session artifact",
            )
        })
    })
    .transpose()
}

fn validate_retired_opencode_agent(
    connection: &Connection,
    agent: &Agent,
    local_namespace: &str,
) -> Result<()> {
    let scope = agent.native_scope.as_deref().unwrap_or_default();
    let reference = agent.native_ref.as_deref().unwrap_or_default();
    let per_agent_transfer = valid_opencode_transfer_scope(scope, "opencode-store:");
    let shared_transfer = valid_opencode_transfer_scope(scope, "opencode-login-store:");
    if core::api::HarnessCapabilities::of(&agent.harness).native_archive
        != Some(core::api::harness::NativeArchiveBinding::Workspace)
        || (!per_agent_transfer && !shared_transfer)
        || reference.is_empty()
        || agent.observe_only
        || !matches!(
            agent.state,
            AgentState::Idle | AgentState::Stopped | AgentState::Failed | AgentState::Lost
        )
    {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "retired store requires a quiescent OpenCode Agent on a legacy transfer route",
        ));
    }
    if per_agent_transfer {
        let selector = agent
            .profile_snapshot
            .get("auth_integration")
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty());
        let local_provider = agent.profile_snapshot.get("local_provider").is_some();
        let pass_env = agent
            .profile_snapshot
            .get("pass_env")
            .is_some_and(|value| !value.as_array().is_some_and(Vec::is_empty));
        if !selector || local_provider || pass_env {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "per-Agent OpenCode store retirement requires an explicit auth selector without local_provider or pass_env",
            ));
        }
    }

    let generation_namespace: Option<String> = connection
        .query_row(
            "SELECT custody_namespace FROM agents WHERE id=?1 AND generation=?2",
            params![parse_agent_id(&agent.id)?, agent.generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?
        .flatten();
    if generation_namespace.as_deref() != Some(local_namespace) {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "archived OpenCode generation belongs to another or unknown Store custody namespace",
        ));
    }

    let path = format!("native:{scope}:{reference}");
    let Some(receipt) =
        known_native_session_artifact(connection, parse_agent_id(&agent.id)?, &path)?
    else {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "archived OpenCode session has no retained native cleanup receipt",
        ));
    };
    if receipt.agent != agent.id
        || receipt.generation != agent.generation
        || receipt.kind != ArtifactKind::NativeSession
        || receipt.identity != scope
        || receipt.purpose != agent.harness
        || receipt.path != path
        || receipt.state != "removed"
        || pending_native_only_agents(connection)?.contains(&parse_agent_id(&agent.id)?)
    {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "archived OpenCode session lacks an exact removed native receipt",
        ));
    }

    if agent.active_turn.is_some()
        || !agent.pending.is_empty()
        || agent
            .activity
            .as_ref()
            .is_some_and(|activity| activity.has_open_turn)
        || !retired_agent_quiescent(connection, agent)?
    {
        return Err(Error::new(
            ErrorCode::AgentNotQuiescent,
            "archived OpenCode Agent still has live or unresolved custody",
        ));
    }
    Ok(())
}

fn retired_agent_quiescent(connection: &Connection, agent: &Agent) -> Result<bool> {
    let agent_num = parse_agent_id(&agent.id)?;
    connection
        .query_row(
            "SELECT NOT EXISTS(
                 SELECT 1 FROM agents WHERE id=?1 AND capacity_generation IS NOT NULL
             ) AND NOT EXISTS(
                 SELECT 1 FROM processes WHERE state!='exited'
                   AND (owner GLOB 'agent:a'||?1||'#*' OR owner GLOB 'workspace:a'||?1||'#*')
             ) AND NOT EXISTS(
                 SELECT 1 FROM source_state WHERE agent=?1 AND state='open'
                   AND source NOT IN ('daemon','os','git','workspace_process')
             ) AND NOT EXISTS(
                 SELECT 1 FROM commands WHERE target=?1
                   AND state IN ('accepted','queued','dispatched','unknown')
             ) AND NOT EXISTS(
                 SELECT 1 FROM goal_markers WHERE agent=?1 AND state IN ('running','unknown')
             )",
            [agent_num],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

fn valid_opencode_transfer_scope(scope: &str, prefix: &str) -> bool {
    scope.strip_prefix(prefix).is_some_and(|suffix| {
        suffix.len() == 16 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}

fn ensure_shared_login_store_quiescent(
    connection: &Connection,
    local_namespace: &str,
) -> Result<()> {
    let scope_prefix = "opencode-login-store:%";
    let mut statement = connection
        .prepare_cached("SELECT id FROM agents WHERE native_scope LIKE ?1 ORDER BY id")
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([scope_prefix], |row| row.get::<_, i64>(0))
        .map_err(sql_error!())?;
    for row in rows {
        let id = row.map_err(sql_error!())?;
        let agent = load_agent_by_num(connection, id)?.ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "shared OpenCode Agent disappeared",
            )
        })?;
        validate_retired_opencode_agent(connection, &agent, local_namespace)?;
    }

    let retained_task_scope: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM task_attempt_custody WHERE native_scope LIKE ?1)",
            [scope_prefix],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if retained_task_scope {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "Task custody still references the shared OpenCode login store",
        ));
    }

    // A start with an explicit legacy selector may not yet have persisted a
    // native scope. It is still an unresolved user of the shared login DB.
    let mut statement = connection
        .prepare_cached(
            "SELECT a.id FROM agents a WHERE a.native_scope IS NULL
               AND json_type(a.profile_snapshot,'$.auth_integration')='text'
               AND json_extract(a.profile_snapshot,'$.auth_integration')<>''
               AND (a.state='starting' OR EXISTS(
                   SELECT 1 FROM commands c WHERE c.target=a.id AND c.verb IN ('launch','resume')
                     AND c.state IN ('dispatched','unknown')
               )) ORDER BY a.id",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| row.get::<_, i64>(0))
        .map_err(sql_error!())?;
    for row in rows {
        let id = row.map_err(sql_error!())?;
        let agent = load_agent_by_num(connection, id)?.ok_or_else(|| {
            Error::new(ErrorCode::SourceIntegrity, "unresolved Agent disappeared")
        })?;
        if core::api::HarnessCapabilities::of(&agent.harness).native_archive
            == Some(core::api::harness::NativeArchiveBinding::Workspace)
        {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "an unresolved OpenCode transfer start may still use the shared login store",
            ));
        }
    }
    Ok(())
}

pub(super) fn artifact_capacity(connection: &Connection) -> Result<ArtifactCapacityView> {
    // Only a current generation that can register can hold a slot. Retained
    // cleanup rows still carry custody and keep their original state.
    connection
        .query_row(
            &format!(
                "SELECT (SELECT COUNT(*) FROM agents g CROSS JOIN artifacts a
                         ON g.id=a.agent AND g.generation=a.generation
                         WHERE {NONTERMINAL_AGENTS_WHERE}
                           AND a.cleanup_state IN ('registered','unknown')),
                        (SELECT COUNT(*) FROM artifacts WHERE json_extract(body, '$.state') = 'ownership_root'),
                        (SELECT COUNT(*) FROM artifacts WHERE json_extract(body, '$.state') = 'removed')"
            ),
            [],
            |row| {
                Ok(ArtifactCapacityView {
                    active: row.get(0)?,
                    limit: ACTIVE_ARTIFACT_LIMIT,
                    ownership_roots: row.get(1)?,
                    tombstones: row.get(2)?,
                })
            },
        )
        .map_err(sql_error!())
}

/// Bounded self-heal for a full cleanup-plan ledger, oldest first. Deletes
/// fully settled consumed plans (their receipt is retained and no item
/// outcome is `unknown`, so the exact-apply replay and the unknown-attempt
/// fences no longer need the row), consumed plans whose receipt is gone but
/// whose own settlement is terminal and known (no item artifact is still
/// `unknown`, so retention-time pruning stranded a row that exact replay can
/// no longer use anyway), and abandoned never-consumed previews (older than
/// the write-id retry window plus clock skew, so no live manager can still
/// be about to apply them). Never touches a plan with an outstanding
/// `unknown` attempt, a receipt-less consumed plan with an uncertain outcome,
/// or a fresh preview. Returns the reclaimed count.
fn prune_reclaimable_cleanup_plans_tx(tx: &Transaction<'_>, now: i64) -> Result<i64> {
    let settled = prune_settled_cleanup_plans_tx(tx, i64::MAX)?;
    // A consumed plan whose receipt was pruned before retention pinned
    // consumed receipts can never replay (exact replay needs the receipt) and
    // can never settle further through this row. Reclaim it when its own
    // settlement is terminal and known: none of its item artifacts is still
    // `unknown`. An uncertain outcome keeps the row; the full-ledger refusal
    // names those stranded plans as the blocker. Nothing is replayed and no
    // outcome is invented here, only the unusable plan row is deleted.
    let stranded = tx
        .execute(
            &format!(
                "DELETE FROM cleanup_plans WHERE id IN (
                 SELECT p.id FROM cleanup_plans p
                 WHERE p.apply_id IS NOT NULL AND {UNBOUND_DELETE_PLAN}
                   AND NOT EXISTS (SELECT 1 FROM writes w WHERE w.id = p.apply_id)
                   AND NOT EXISTS (
                       SELECT 1 FROM json_each(p.body, '$.items') i
                       JOIN artifacts a ON a.id = json_extract(i.value, '$.artifact.id')
                       WHERE json_extract(a.body, '$.state') = 'unknown'
                   )
                 ORDER BY p.id LIMIT ?1
             )"
            ),
            [CLEANUP_PLAN_RECLAIM_BATCH],
        )
        .map_err(sql_error!())? as i64;
    // A manager that previews applies promptly; a preview nobody consumed
    // within the retry window is abandoned, and its delayed apply reads
    // `not_found` so the manager re-previews through this same path.
    let stale_cutoff = now.saturating_sub(RETRY_WINDOW_MS + RETRY_CLOCK_SKEW_MS);
    let stale = prune_stale_cleanup_plans_tx(tx, stale_cutoff)?;
    Ok(settled + stranded + stale)
}

fn prune_settled_cleanup_plans_tx(tx: &Transaction<'_>, cutoff: i64) -> Result<i64> {
    tx.execute(
        &format!(
            "DELETE FROM cleanup_plans WHERE id IN ({})",
            settled_cleanup_plan_select()
        ),
        named_params! { ":plan_cutoff": cutoff, ":plan_limit": CLEANUP_PLAN_RECLAIM_BATCH },
    )
    .map(|rows| rows as i64)
    .map_err(sql_error!())
}

fn prune_stale_cleanup_plans_tx(tx: &Transaction<'_>, cutoff: i64) -> Result<i64> {
    tx.execute(
        &format!(
            "DELETE FROM cleanup_plans WHERE id IN ({})",
            stale_cleanup_plan_select()
        ),
        named_params! { ":plan_cutoff": cutoff, ":plan_limit": CLEANUP_PLAN_RECLAIM_BATCH },
    )
    .map(|rows| rows as i64)
    .map_err(sql_error!())
}

/// Consumed plans whose receipt is gone and whose outcome is still uncertain
/// (one of their item artifacts is `unknown`): kept by the reclaim above and
/// reported as the blocker when the ledger stays full. Never replayed, never
/// re-settled, and never given an invented outcome here.
fn count_stranded_consumed_plans_tx(tx: &Transaction<'_>) -> Result<i64> {
    tx.query_row(
        "SELECT COUNT(*) FROM cleanup_plans p
         WHERE p.apply_id IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM writes w WHERE w.id = p.apply_id)
           AND EXISTS (
               SELECT 1 FROM json_each(p.body, '$.items') i
               JOIN artifacts a ON a.id = json_extract(i.value, '$.artifact.id')
               WHERE json_extract(a.body, '$.state') = 'unknown'
           )",
        [],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

fn update_cleanup_receipt(
    tx: &Transaction<'_>,
    principal: &str,
    request: &CleanupApplyRequest,
    response: &CleanupApplyResponse,
) -> Result<()> {
    update_cleanup_result(tx, principal, &request.id, "cleanup.apply", response)
}

fn update_cleanup_result(
    tx: &Transaction<'_>,
    principal: &str,
    id: &str,
    method: &str,
    response: &impl serde::Serialize,
) -> Result<()> {
    let changed = record_cleanup_write_result(
        tx,
        CleanupWriteResult {
            result_json: &encode_json(response)?,
            id,
            principal,
            method,
        },
    )
    .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "cleanup receipt disappeared",
        ));
    }
    Ok(())
}

fn prior_project_cleanup(
    tx: &Transaction<'_>,
    apply_id: &str,
    artifact: &ArtifactView,
) -> Result<bool> {
    // The receipt fences the exact project/settings revision even across
    // plans and restart. Retention pins unresolved project cleanup receipts.
    tx.query_row(
        "SELECT EXISTS(
           SELECT 1 FROM cleanup_plans p
             JOIN json_each(p.body, '$.items') i
             JOIN writes w ON w.id=p.apply_id
            WHERE p.principal='owner' AND p.apply_id <> ?3
              AND json_extract(i.value, '$.verdict')='safe'
              AND json_extract(i.value, '$.artifact.kind')='project_registration'
              AND json_extract(i.value, '$.artifact.project')=?1
              AND json_extract(i.value, '$.artifact.identity')=?2
              AND EXISTS(
                  SELECT 1 FROM json_each(w.result, '$.items') r
                   WHERE json_extract(r.value, '$.artifact_id')=json_extract(i.value, '$.artifact.id')
                     AND json_extract(r.value, '$.outcome')='unknown'
              )
         )",
        params![artifact.project, artifact.identity, apply_id], |row| row.get(0),
    ).map_err(sql_error!())
}

fn cleanup_path(path: &str) -> std::path::PathBuf {
    #[cfg(windows)]
    {
        let path = path.replace('\\', "/");
        let path = path.strip_prefix("//?/").unwrap_or(&path);
        std::path::PathBuf::from(path.to_ascii_lowercase())
    }
    #[cfg(not(windows))]
    std::path::PathBuf::from(path)
}

fn cleanup_terminal(state: AgentState) -> bool {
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

const STARTUP_NATIVE_SESSION_PURPOSE: &str = "failed native start";

/// Fence resume at admission and dispatch while cleanup is unknown, or after
/// the current native session has been removed but before its Agent is deleted.
fn manager_cleanup_refused() -> Error {
    Error::new(
        ErrorCode::NotAllowed,
        "worktree removal has no matching manager cleanup reservation",
    )
}

fn reserved_manager_worktree(
    connection: &Connection,
    principal: &str,
    apply_id: &str,
    artifact_id: &str,
) -> Result<CleanupCandidate> {
    let row: Option<(String, String)> = connection
        .query_row(
            "SELECT w.result, p.body
             FROM writes w JOIN cleanup_plans p ON p.id = json_extract(w.result, '$.plan_id')
             WHERE w.id = ?1 AND w.principal = ?2 AND w.method = 'cleanup.apply'
               AND p.apply_id = w.id AND p.principal = w.principal",
            params![apply_id, principal],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let (receipt, plan) = row.ok_or_else(manager_cleanup_refused)?;
    let receipt: CleanupApplyResponse = serde_json::from_str(&receipt)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cleanup receipt"))?;
    let plan: CleanupPlan = serde_json::from_str(&plan)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid cleanup plan row"))?;
    let reserved = receipt.items.iter().any(|item| {
        item.artifact_id == artifact_id
            && item.outcome == "unknown"
            && item.reason.as_deref() == Some("attempt_reserved")
    });
    let candidate = plan.items.into_iter().find(|item| {
        item.artifact.id == artifact_id
            && item.artifact.kind == ArtifactKind::Worktree
            && item.verdict == "safe"
    });
    let candidate = candidate.ok_or_else(manager_cleanup_refused)?;
    if !principal.starts_with("agent:")
        || receipt.state != Some(CleanupJobState::Running)
        || !reserved
        || !Store::cleanup_authorized_at(connection, principal, &candidate.artifact)?
    {
        return Err(manager_cleanup_refused());
    }
    Ok(candidate)
}

fn manager_worktree_args(candidate: &CleanupCandidate) -> Result<Value> {
    if candidate.reason == "already_absent" {
        return Ok(json!({"observe_missing": true}));
    }
    let tip = candidate
        .artifact
        .git
        .as_ref()
        .and_then(|git| git.planned_tip.as_deref())
        .ok_or_else(manager_cleanup_refused)?;
    Ok(json!({"expected_tip": tip}))
}

pub(super) fn require_manager_cleanup_dispatch(
    connection: &Connection,
    command: &Command,
    binding: &Value,
) -> Result<()> {
    let apply_id = binding["apply_id"]
        .as_str()
        .ok_or_else(manager_cleanup_refused)?;
    let artifact_id = binding["artifact_id"]
        .as_str()
        .ok_or_else(manager_cleanup_refused)?;
    let candidate =
        reserved_manager_worktree(connection, &command.principal, apply_id, artifact_id)?;
    let artifact = &candidate.artifact;
    let planned_args = manager_worktree_args(&candidate)?;
    if command.id != cleanup_worktree_command_id(apply_id, artifact_id)?
        || command.target.as_deref() != Some(artifact.agent.as_str())
        || command.generation != Some(artifact.generation)
        || command.args.get("expected_tip") != planned_args.get("expected_tip")
        || command.args.get("observe_missing") != planned_args.get("observe_missing")
    {
        return Err(manager_cleanup_refused());
    }
    Ok(())
}

pub(super) fn require_no_cleanup_attempt(connection: &Connection, agent: &Agent) -> Result<()> {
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
