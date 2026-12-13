//! Read the integration journal for the next executor's Workspace and instructions.
use super::*;

/// The rejected Candidate and the main commit its next executor must integrate.
pub struct TaskIntegrationRework {
    pub rejected_commit: String,
    pub required_base: String,
    pub(super) source: CommandScope,
    conflict_branch: Option<String>,
    pub(crate) original_base: String,
    pub(crate) common_dir: String,
}

impl TaskIntegrationRework {
    pub fn starts_on_main(&self) -> bool {
        self.conflict_branch.is_some()
    }

    pub fn workspace_seed(&self) -> &str {
        if self.starts_on_main() {
            &self.required_base
        } else {
            &self.rejected_commit
        }
    }

    pub fn port_instructions(&self) -> Option<String> {
        let branch = self.conflict_branch.as_deref()?;
        Some(format!(
            "merge_test conflict against main at {}. Port any remaining changes from branch {} \
             (generation {}, commits {}..{}) onto this base. Resolve the conflicting edits, \
             preserve main's changes and commit the corrected result on this generation's branch. \
             Do not reset to the rejected tip.",
            self.required_base, branch, self.source.r#gen, self.original_base, self.rejected_commit,
        ))
    }

    pub fn seed_handoff(&self, pinned_base: Option<&str>) -> Option<TaskWorkspaceHandoff> {
        if self.starts_on_main() {
            return None;
        }
        Some(TaskWorkspaceHandoff {
            source: self.source.clone(),
            source_revision: self.source.rev,
            tip: self.rejected_commit.clone(),
            comparison_base: pinned_base?.to_owned(),
        })
    }
}

pub(crate) fn task_integration_rework_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<TaskIntegrationRework>> {
    scope.validate()?;
    type RejectedStep = (i64, String, String, String, String, String, bool);
    let row: Option<RejectedStep> = db!(conn
        .query_row(
            "SELECT s.gen, s.common_dir, s.observed_oid, json_extract(s.input,'$.base'),
                    json_extract(s.input,'$.commit'), json_extract(s.input,'$.author'), s.outcome='conflict'
             FROM integration_steps s JOIN tasks t ON t.id=s.task_id AND t.rev=s.rev
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev
             WHERE s.task_id=?1 AND s.rev=?2 AND s.gen<?3 AND t.gen=?3
               AND a.attempt_id=?4 AND a.role='executor'
               AND s.kind='merge_test' AND s.state='failed' AND s.outcome IN ('rejected','conflict')
               AND s.observed_oid IS NOT NULL
             ORDER BY s.gen DESC, s.updated_at DESC, s.id DESC LIMIT 1",
            params![scope.task, scope.rev, scope.r#gen, scope.attempt_id],
            |row| Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
            )),
        )
        .optional());
    let Some((
        generation,
        common_dir,
        required_base,
        original_base,
        rejected_commit,
        source,
        conflict,
    )) = row
    else {
        return Ok(None);
    };
    if analysis::restart_clean_applied_on(conn, scope, generation)? {
        return Ok(None);
    }
    let source: CommandScope = runtime::decode_runtime_json(&source)?;
    if source.validate().is_err()
        || source.task != scope.task
        || source.rev != scope.rev
        || source.r#gen != generation
        || [&original_base, &rejected_commit, &required_base]
            .into_iter()
            .any(|oid| !core::api::is_git_oid(oid) || oid.len() != required_base.len())
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Rejected merge test is missing its exact Candidate and main OIDs",
        ));
    }
    let conflict_branch = if conflict {
        let branch = workspace_binding_on(conn, &source)?.and_then(|binding| binding.branch);
        Some(branch.unwrap_or_else(|| source.workspace_branch(AttemptRole::Executor)))
    } else {
        None
    };
    Ok(
        (original_base != required_base).then_some(TaskIntegrationRework {
            rejected_commit,
            conflict_branch,
            source,
            original_base,
            required_base,
            common_dir,
        }),
    )
}

// Keep the admitted route and repository. A conflict leaves the source branch
// intact for porting, so the replacement uses its own generation branch.
pub(super) fn workspace_binding_on(
    conn: &Connection,
    scope: &CommandScope,
) -> Result<Option<TaskLaunchBinding>> {
    let Some(mut binding) = crate::tasks::task_launch_binding_on(conn, &scope.task)? else {
        return Ok(None);
    };
    if scope.r#gen > 1 && (binding.branch.is_some() || binding.base_oid.is_some()) {
        let pin: Option<(i64, String)> = db!(conn
            .query_row(
                "SELECT gen,observed_oid FROM integration_steps WHERE task_id=?1 AND rev=?2
                 AND gen<?3 AND kind='merge_test' AND state='failed' AND outcome='conflict'
                 ORDER BY gen DESC,updated_at DESC,id DESC LIMIT 1",
                params![scope.task, scope.rev, scope.r#gen],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional());
        if let Some((generation, base)) = pin
            && !analysis::restart_clean_applied_on(conn, scope, generation)?
        {
            binding.branch = None;
            binding.base_oid = Some(base);
        }
    }
    Ok(Some(binding))
}

impl Store {
    pub fn task_workspace_binding(
        &self,
        scope: &CommandScope,
    ) -> Result<Option<TaskLaunchBinding>> {
        self.ensure_committed_reads()?;
        workspace_binding_on(&self.connection, scope)
    }
}
