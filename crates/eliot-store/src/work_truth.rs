//! Workspace custody, historical Git records and Agent handoff details.
use super::*;
use eliot_core::ErrorCode;
mod task_records;

use eliot_core::api::{AgentHandoffView, AgentWorkTruthView, HandoffReason};

/// Both Workspace cleanup paths use the existing Agent custody readback.
/// Ordinary removal checks its exact owner separately.
pub(super) fn require_workspace_agents_idle(
    tx: &Connection,
    workspace: &str,
    owner: Option<i64>,
) -> Result<()> {
    // The workspace index covers both columns. Load custody only on overlap.
    let mut statement = tx
        .prepare(
            "SELECT id, workspace FROM agents
             WHERE workspace IS NOT NULL AND (?1 IS NULL OR id <> ?1)",
        )
        .map_err(sql_error!())?;
    let agents = statement
        .query_map([owner], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql_error!())?;
    for agent in agents {
        let (id, path) = agent.map_err(sql_error!())?;
        if !workspace::workspace_paths_overlap(workspace, &path) {
            continue;
        }
        let agent = load_agent_by_num(tx, id)?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "Workspace Agent is missing"))?;
        if !agent.is_terminal() {
            return Err(Error::new(
                ErrorCode::Busy,
                format!("Workspace overlaps active Agent {}", format_agent_id(id)),
            ));
        }
        if let Some(blocker) = agent_custody::custody_blocker_tx(tx, id, false, None)? {
            return Err(Error::new(
                ErrorCode::Busy,
                format!("Workspace Agent {} still has {}", agent.id, blocker.detail),
            ));
        }
        if has_pending_resume_tx(tx, id, agent.generation, "")? {
            return Err(Error::new(
                ErrorCode::Busy,
                "Workspace has a pending Agent Resume",
            ));
        }
    }
    Ok(())
}

impl Store {
    /// The managed branch and base of a worktree, shared by its successors.
    pub fn worktree_branch_base(&self, workspace: &str) -> Result<Option<(String, String)>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT requested_branch, base_oid FROM workspaces WHERE agent IS NOT NULL AND worktree_path = ?1",
                [workspace],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())
    }

    /// The original managed branch namespace belongs to the creator of this
    /// exact worktree. A successor may use it only while the retained
    /// same-checkout handoff chain (or a workspace custody transfer) proves it
    /// currently holds that worktree. Missing lineage fails closed.
    pub fn worktree_commit_namespace_owner(
        &self,
        workspace: &str,
        current_agent: &str,
        current_generation: i64,
    ) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        let row: Option<(i64, Option<String>)> = self
            .connection
            .query_row(
                "SELECT agent, original_preparation FROM workspaces
                 WHERE agent IS NOT NULL AND worktree_path = ?1 AND phase = 'ready'",
                [workspace],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error!())?;
        let Some((custody_agent, original)) = row else {
            return Ok(None);
        };
        let creator = if let Some(original) = original {
            let receipt: Value = serde_json::from_str(&original).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "workspace creation owner is malformed",
                )
            })?;
            parse_agent_id(receipt["agent"].as_str().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "workspace creation owner is missing",
                )
            })?)?
        } else {
            custody_agent
        };
        let current = parse_agent_id(current_agent)?;
        let holder = handoff::current_successor(&self.connection, custody_agent)?
            .as_deref()
            .map(parse_agent_id)
            .transpose()?
            .unwrap_or(custody_agent);
        // Until handoff commits, use the launch named by the switch.
        if current != holder
            && !db!(self.connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM commands s JOIN commands l ON l.id=json_extract(s.outcome,'$.launch_command')
             WHERE l.target=?1 AND l.generation=?2 AND s.verb='switch' AND l.verb='launch'
               AND s.state='dispatched' AND json_extract(s.args,'$.from')=?3)",
                params![current, current_generation, format_agent_id(holder)],
                |row| row.get::<_, bool>(0),
            ))
        {
            return Ok(None);
        }
        Ok(Some(format_agent_id(creator)))
    }

    /// The checkout identity verified by workspace preparation for this start.
    /// The original requested branch remains the cleanup identity, but a
    /// resumed Agent may be running on an attributed successor branch.
    pub fn worktree_ready_branch(&self, workspace: &str) -> Result<Option<String>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT CASE WHEN json_extract(outcome, '$.verified_creation.state') = 'verified_detached'
                              OR (json_extract(outcome, '$.stage') = 'creation'
                                  AND json_extract(outcome, '$.result.state') = 'verified_detached')
                         THEN NULL ELSE COALESCE(
                     json_extract(outcome, '$.verified_creation.branch'),
                     CASE WHEN json_extract(outcome, '$.stage') = 'creation'
                               AND json_extract(outcome, '$.result.state') = 'verified'
                          THEN json_extract(outcome, '$.result.branch') END,
                     requested_branch) END
                 FROM workspaces
                 WHERE agent IS NOT NULL AND worktree_path = ?1 AND phase = 'ready'",
                [workspace],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())
            .map(|value| value.flatten())
    }

    pub fn agent_work_truth(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<AgentWorkTruthView>> {
        self.ensure_committed_reads()?;
        let archived = db!(self
            .connection
            .query_row(
                "SELECT CASE WHEN json_extract(c.value,'$.state')!='none'
                    THEN json_remove(c.value,'$.generation','$.session_end_pending') END,
                    json_extract(c.value,'$.session_end_pending')
             FROM agents a JOIN json_each(a.legacy_work,'$.checkpoints') c
             WHERE a.id=?1 AND json_extract(c.value,'$.generation')=?2",
                params![parse_agent_id(agent)?, generation],
                |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, bool>(1)?))
            )
            .optional());
        let (checkpoint, awaiting_exit) = archived.unwrap_or_default();
        let checkpoint = checkpoint
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "invalid archived checkpoint"))?;
        let handoff = self
            .latest_handoff_event(agent, generation)?
            .map(|event| handoff_view(&event));
        let task_ref = db!(self
            .connection
            .query_row(
                "SELECT json_extract(t.value,'$.task_ref')
                 FROM agents a JOIN json_each(a.legacy_work,'$.tasks') t
                 WHERE a.id=?1 AND json_extract(t.value,'$.generation')=?2
                 ORDER BY json_extract(t.value,'$.updated_at') DESC LIMIT 1",
                params![parse_agent_id(agent)?, generation],
                |row| row.get(0)
            )
            .optional());
        if checkpoint.is_none() && task_ref.is_none() && handoff.is_none() && !awaiting_exit {
            return Ok(None);
        }
        Ok(Some(AgentWorkTruthView {
            task_ref,
            checkpoint,
            awaiting_exit,
            handoff,
        }))
    }
}

fn handoff_view(event: &Event) -> AgentHandoffView {
    let text = |key: &str| event.data[key].as_str().map(str::to_owned);
    let state = match event.kind.as_str() {
        super::HANDOFF_QUEUED => "queued".to_owned(),
        super::HANDOFF_WAITING => "waiting".to_owned(),
        _ => text("state").unwrap_or_else(|| "unknown".to_owned()),
    };
    AgentHandoffView {
        state,
        reason: serde_json::from_value::<HandoffReason>(event.data["reason"].clone()).ok(),
        kind: serde_json::from_value(event.data["kind"].clone()).ok(),
        continued_to: text("continued_to"),
        profile: text("profile"),
        uncertain: event.data["uncertain"].as_bool().unwrap_or(false),
        message: text("message").or_else(|| text("error")),
        at: event.ts,
    }
}
