//! Exact cleanup readback. Neither replay path can admit a fresh effect.
use super::*;

/// The outer delete owns only the identity of the work. The consumed plan
/// and its existing apply receipt remain the authority for every effect.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum AgentDeleteCleanup {
    Empty,
    Apply {
        request: CleanupApplyRequest,
        plan_digest: Vec<u8>,
    },
}

pub(crate) fn unproven_agent_delete() -> Error {
    Error::new(
        ErrorCode::Unknown,
        "Agent deletion has no matching settled cleanup proof",
    )
}

impl AgentDeleteCleanup {
    pub(crate) fn freeze(plan: &CleanupPlan) -> Result<Self> {
        if plan.items.is_empty() {
            return Ok(Self::Empty);
        }
        Ok(Self::Apply {
            request: CleanupApplyRequest {
                id: Ulid::generate().to_string(),
                plan_id: plan.plan_id.clone(),
                delete_remote: false,
                artifacts: None,
            },
            plan_digest: canonical::digest_serializable(plan)?,
        })
    }

    pub(crate) fn into_request(self) -> Option<CleanupApplyRequest> {
        match self {
            Self::Empty => None,
            Self::Apply { request, .. } => Some(request),
        }
    }

    /// A missing binding may be a legacy reservation or a restored snapshot.
    /// Never infer non-admission from absence, or call begin_cleanup_apply here.
    pub(crate) fn require_settled(&self, tx: &Transaction<'_>) -> Result<()> {
        let Self::Apply {
            request,
            plan_digest,
        } = self
        else {
            return Ok(());
        };
        let raw: String = tx
            .query_row(
                "SELECT body FROM cleanup_plans WHERE principal='owner' AND id=?1 AND apply_id=?2",
                params![request.plan_id, request.id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?
            .ok_or_else(unproven_agent_delete)?;
        let plan: CleanupPlan = serde_json::from_str(&raw).map_err(|_| unproven_agent_delete())?;
        let mut response: CleanupApplyResponse = replay_cleanup_write(
            tx,
            "owner",
            &request.id,
            "cleanup.apply",
            &canonical::digest_serializable(request)?,
        )
        .map_err(|error| match error.code {
            ErrorCode::IdConflict | ErrorCode::SourceIntegrity => unproven_agent_delete(),
            _ => error,
        })?
        .ok_or_else(unproven_agent_delete)?;
        if request.delete_remote
            || request.artifacts.is_some()
            || plan.plan_id != request.plan_id
            || plan.items.is_empty()
            || plan.truncated
            || canonical::digest_serializable(&plan)? != *plan_digest
            || response.plan_id != request.plan_id
            || response.id.is_some()
            || response.state.is_some()
            || response.items.len() != plan.items.len()
        {
            return Err(unproven_agent_delete());
        }
        reconcile_worktrees(tx, "owner", request, &plan, &mut response).map_err(
            |error| match error.code {
                ErrorCode::BadState | ErrorCode::SourceIntegrity => unproven_agent_delete(),
                _ => error,
            },
        )?;
        for (item, outcome) in plan.items.iter().zip(&response.items) {
            if item.verdict != "safe"
                || item.artifact.id != outcome.artifact_id
                || outcome.outcome != "removed"
                || confirmed_native_effects(
                    &item.artifact,
                    item.native_cascade.as_deref().unwrap_or_default(),
                    outcome,
                )
                .is_err()
            {
                return Err(unproven_agent_delete());
            }
        }
        Ok(())
    }
}

impl Store {
    /// Single-session maintenance cannot infer the outcome of a recursive
    /// operation. Look up its original, still unresolved receipt instead.
    pub fn pending_native_cleanup(
        &self,
        id: &str,
    ) -> Result<Option<(String, CleanupApplyRequest, CleanupItemOutcome)>> {
        self.ensure_committed_reads()?;
        let row: Option<(String,String,String)> = self.connection.query_row(
            &format!("SELECT p.principal,json_extract(p.body,'$.apply_request'),r.value
             {PENDING_CLEANUP_ITEMS}
               AND json_type(p.body,'$.apply_request')='object'
               AND json_type(r.value,'$.native_cascade')='array'
               AND (json_extract(r.value,'$.artifact_id')=?1 OR EXISTS(
                  SELECT 1 FROM json_each(r.value,'$.native_cascade') c WHERE json_extract(c.value,'$.artifact.id')=?1))
             LIMIT 1"),
            [id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))
        ).optional().map_err(sql_error!())?;
        row.map(|(principal, request, item)| {
            Ok((
                principal,
                decode_typed_json(&request)?,
                decode_typed_json(&item)?,
            ))
        })
        .transpose()
    }

    pub fn reserve_native_recovery(
        &mut self,
        principal: &str,
        request: &CleanupApplyRequest,
        plan: &CleanupPlan,
        response: &CleanupApplyResponse,
    ) -> Result<Option<Arc<Vec<String>>>> {
        self.ensure_committed_reads()?;
        if plan.items.is_empty()
            || !response
                .items
                .iter()
                .any(|r| r.outcome == "unknown" && r.native_cascade.is_some())
        {
            return Ok(None);
        }
        let valid: bool = self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM cleanup_plans WHERE id=?1 AND apply_id=?2 AND principal=?3
               AND assignment_binding IS ?4 AND json_extract(body,'$.apply_request')=?5)",
            params![request.plan_id,request.id,principal,project_assignment::coordination_binding(&self.connection,principal)?,encode_json(request)?],
            |row| row.get(0)
        ).map_err(sql_error!())?;
        if !valid
            || response.plan_id != request.plan_id
            || plan.plan_id != request.plan_id
            || plan.items.len() != response.items.len()
        {
            return Ok(None);
        }
        let mut recover = false;
        for (item, result) in plan.items.iter().zip(&response.items) {
            if result.outcome != "unknown"
                || result.native_cascade.is_none()
                || (!item.artifact.workspace_native_session()
                    && !self.probe_readback_authorized(principal, item)?)
            {
                continue;
            }
            if result.artifact_id != item.artifact.id
                || item.native_cascade != result.native_cascade
                || !request.selects(&result.artifact_id)
                || item.verdict != "safe"
                || item
                    .native_cascade
                    .iter()
                    .flatten()
                    .filter_map(|c| c.artifact.as_ref())
                    .any(|a| !request.selects(&a.id))
            {
                return Err(native_cascade_custody_changed());
            }
            confirmed_native_effects(
                &item.artifact,
                item.native_cascade.as_deref().unwrap_or_default(),
                result,
            )?;
            self.require_cleanup_attempt_idle(&item.artifact)?;
            require_native_cascade_root(&self.connection, &item.artifact, result)?;
            recover = true;
        }
        Ok(recover.then(|| self.track_cleanup_attempt(plan, response)))
    }

    /// A single frozen probe session has no descendant effects to infer.
    /// Authorize presence readback only, never a replay of native deletion.
    pub fn probe_readback_authorized(
        &self,
        principal: &str,
        item: &CleanupCandidate,
    ) -> Result<bool> {
        let root = &item.artifact;
        if principal != "owner"
            || root.kind != ArtifactKind::NativeSession
            || item.native_cascade.as_deref() != Some(&[])
        {
            return Ok(false);
        }
        let Some(agent) = self.get_agent(&root.agent)? else {
            return Ok(false);
        };
        Ok(agent.is_automatic_provider_probe()
            && agent.state.is_terminal()
            && agent.generation == root.generation
            && agent.native_scope.as_ref() == Some(&root.identity)
            && agent
                .native_ref
                .as_ref()
                .is_some_and(|id| root.path == format!("native:{}:{id}", root.identity))
            && self.has_owned_exit_and_reader_drain(&root.agent, root.generation)?
            && self
                .frozen_native_delete_artifacts(&agent, true)?
                .is_empty())
    }
}

/// Only the exact Applied command and the matching removed workspace can
/// close an unknown worktree item. Native items have no such command proof.
pub(super) fn reconcile_worktrees(
    tx: &Transaction<'_>,
    principal: &str,
    request: &CleanupApplyRequest,
    plan: &CleanupPlan,
    response: &mut CleanupApplyResponse,
) -> Result<()> {
    for (index, candidate) in plan.items.iter().enumerate() {
        if candidate.artifact.kind != ArtifactKind::Worktree
            || !response.items.get(index).is_some_and(|item| {
                item.artifact_id == candidate.artifact.id
                    && item.outcome == "unknown"
                    && item.native_effects.is_empty()
            })
        {
            continue;
        }
        let artifact = &candidate.artifact;
        let id = cleanup_worktree_command_id(&request.id, &artifact.id)?;
        // Resume can advance the workspace past the artifact generation.
        // Even at the same generation, require the command ID committed with
        // the removed workspace. Missing evidence leaves the item unknown.
        let applied: bool = tx
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM commands c
                    JOIN agents a ON a.id=c.target AND a.generation=c.generation
                    JOIN workspaces w ON w.agent=a.id AND w.target_generation=c.generation
                    WHERE c.id=?1 AND c.principal=?2 AND c.target=?3
                      AND c.verb='worktree.remove' AND c.state='applied'
                      AND c.generation>=?4 AND w.worktree_path=?5 AND w.phase='removed'
                      AND CASE WHEN json_valid(w.outcome) THEN
                          json_extract(w.outcome,'$.command_id')=c.id
                      END
                )",
                params![
                    id,
                    principal,
                    parse_agent_id(&artifact.agent)?,
                    artifact.generation,
                    artifact.path
                ],
                |row| row.get(0),
            )
            .map_err(sql_error!())?;
        if !applied {
            continue;
        }
        let settled = CleanupItemOutcome {
            native_cascade: None,
            native_effects: Vec::new(),
            artifact_id: artifact.id.clone(),
            outcome: "removed".to_owned(),
            reason: None,
            detail: None,
            bytes_reclaimed: 0,
        };
        response.items[index] = settled.clone();
        Store::settle_cleanup_item_tx(tx, principal, request, response, artifact, &settled)?;
    }
    Ok(())
}
