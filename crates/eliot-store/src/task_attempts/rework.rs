//! Read the integration journal for the executor's Workspace and instructions.
use super::*;

/// The rejected Candidate and the main commit its executor must integrate.
pub struct TaskIntegrationRework {
    pub rejected_commit: String,
    pub required_base: String,
    pub source: CommandScope,
    pub(crate) original_base: String,
    pub(crate) common_dir: String,
}

impl TaskIntegrationRework {
    pub fn instructions(&self) -> String {
        format!(
            "The integrator rejected Task commit {}. Merge exactly main {} into this Task branch \
             or rebase onto it, resolve the integration failure and commit before submitting done.",
            self.rejected_commit, self.required_base,
        )
    }

    pub fn seed_handoff(&self, pinned_base: Option<&str>) -> Option<TaskWorkspaceHandoff> {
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
    type RejectedStep = (i64, String, String, String, String, String);
    let row: Option<RejectedStep> = db!(conn
        .query_row(
            "SELECT s.gen, s.common_dir, s.observed_oid, json_extract(s.input,'$.base'),
                    json_extract(s.input,'$.commit'), json_extract(s.input,'$.author')
             FROM integration_steps s JOIN tasks t ON t.id=s.task_id AND t.rev=s.rev
             JOIN task_attempts a ON a.task_id=t.id AND a.gen=t.gen AND a.authorized_rev=t.rev
             WHERE s.task_id=?1 AND s.rev=?2 AND s.gen<=?3 AND t.gen=?3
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
            )),
        )
        .optional());
    let Some((generation, common_dir, required_base, original_base, rejected_commit, source)) = row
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
    Ok(
        (original_base != required_base).then_some(TaskIntegrationRework {
            rejected_commit,
            source,
            original_base,
            required_base,
            common_dir,
        }),
    )
}
