//! Owner-registered project rule authority and dispatch fences.

use super::*;
use eliot_core::{
    ErrorCode,
    api::{FrozenGitFetch, ProjectGitPublicationView},
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

const PROJECT_PRINCIPAL_PREFIX: &str = "project:";
const PROJECT_POLICY_USAGE_WINDOW_MS: i64 = 24 * 60 * 60 * 1_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectRegistrationInput {
    pub id: String,
    pub checkout: String,
    pub repo_common_dir: String,
    pub git: Option<core::api::ProjectGitView>,
    pub profiles: Vec<String>,
    pub actions: Vec<String>,
}

impl ProjectRegistrationInput {
    /// Only the selected origin and its publication authority participate in
    /// Task admission. Keep the full revision fence for other Project commands.
    pub fn matches_publication(&self, registered: &core::api::ProjectRegistrationView) -> bool {
        fn authority(git: Option<&core::api::ProjectGitView>) -> Option<impl Eq + '_> {
            let git = git?;
            let policy = git.publication.as_ref()?;
            Some((
                policy.remotes.get("origin"),
                policy.task_publication,
                policy.github_cli.as_ref().filter(|_| {
                    policy.hardened.is_some()
                        || policy.task_publication != core::api::TaskPublicationMode::Main
                }),
                &policy.hardened,
                git.credential_helper.filter(|_| policy.hardened.is_none()),
            ))
        }
        self.id == registered.id
            && self.checkout == registered.checkout
            && self.repo_common_dir == registered.repo_common_dir
            && authority(self.git.as_ref()) == authority(registered.git.as_ref())
    }
}

/// Committed Git evidence for one registration. Nothing here rebinds old work.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectMoveEvidence {
    pub registration: core::api::ProjectRegistrationView,
    pub archives: Vec<(String, String)>,
    pub published_main: Option<String>,
    /// Pending physical observations; not Stop proofs or permission to retry.
    pub cancelled_starts: Vec<core::CommandScope>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectCommandBinding {
    registration_revision: i64,
    profile: Option<String>,
    workspace: Option<String>,
    repo_path: Option<String>,
    repo_common_dir: Option<String>,
    workspace_phase: Option<WorkspacePhase>,
    workspace_target_generation: Option<i64>,
}

impl Store {
    /// Registered project checkouts and their Git common directories in a
    /// stopped daemon's Store, read without a writer.
    pub fn list_project_checkouts_readonly(db_path: &Path) -> Result<Vec<(String, String)>> {
        let Some(connection) = open_stopped_store_table(db_path, "project_registrations")? else {
            return Ok(Vec::new());
        };
        let mut statement = connection
            .prepare("SELECT checkout, repo_common_dir FROM project_registrations")
            .map_err(sql_error!())?;
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())
    }

    /// Add or replace one owner-approved project registration. A changed
    /// registration receives a fresh monotonic revision so admitted commands
    /// from the prior policy cannot cross dispatch.
    pub fn upsert_project_registration(
        &mut self,
        principal: &str,
        input: &ProjectRegistrationInput,
        now: i64,
    ) -> Result<Change<(core::api::ProjectRegistrationView, bool)>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            require_project_owner(principal)?;
            let input = normalize_registration(input)?;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let (view, rearmed) = upsert_project_registration_tx(&tx, &input, now)?;
            ensure_project_registration_bytes(std::slice::from_ref(&view))?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change {
                value: (view, rearmed),
                events: Vec::new(),
            })
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Reconcile the complete owner-configured registration set in one writer
    /// transaction. Removed projects immediately lose new admission authority.
    pub fn reconcile_project_registrations(
        &mut self,
        principal: &str,
        inputs: &[ProjectRegistrationInput],
        now: i64,
    ) -> Result<Change<(Vec<core::api::ProjectRegistrationView>, bool)>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            require_project_owner(principal)?;
            if inputs.len() > MAX_PAGE_ENTRIES {
                return Err(Error::new(
                    ErrorCode::FrameTooLarge,
                    "project registration count exceeds its bound",
                ));
            }
            let inputs = inputs
                .iter()
                .map(normalize_registration)
                .collect::<Result<Vec<_>>>()?;
            let mut ids = HashSet::with_capacity(inputs.len());
            if inputs.iter().any(|input| !ids.insert(input.id.as_str())) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "project registrations contain duplicate IDs",
                ));
            }

            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let existing = project_registration_ids_tx(&tx)?;
            for id in existing {
                if !ids.contains(id.as_str()) {
                    tx.execute("DELETE FROM project_registrations WHERE id = ?1", [&id])
                        .map_err(sql_error!())?;
                }
            }
            let mut rearmed = false;
            for input in &inputs {
                rearmed |= upsert_project_registration_tx(&tx, input, now)?.1;
            }
            let registrations = list_project_registrations_tx(&tx, None, MAX_PAGE_ENTRIES)?;
            ensure_project_registration_bytes(&registrations)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change {
                value: (registrations, rearmed),
                events: Vec::new(),
            })
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Revoke only the settings entries removed by an Owner cleanup. Agent
    /// rows retain their own project label and native history independently.
    pub fn remove_project_registrations(&mut self, ids: &[String]) -> Result<()> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            for id in ids {
                tx.execute("DELETE FROM project_registrations WHERE id = ?1", [id])
                    .map_err(sql_error!())?;
            }
            commit_transaction(tx, &self.write_faulted)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn get_project_registration(
        &self,
        principal: &str,
        id: &str,
    ) -> Result<Option<core::api::ProjectRegistrationView>> {
        require_project_owner(principal)?;
        require_nonempty(id, "project id")?;
        load_project_registration(&self.connection, id)
    }

    pub fn list_project_registrations(
        &self,
        principal: &str,
        after_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<core::api::ProjectRegistrationView>> {
        require_project_owner(principal)?;
        validate_limit(limit)?;
        if let Some(after_id) = after_id {
            require_nonempty(after_id, "project cursor")?;
        }
        let registrations = list_project_registrations_tx(&self.connection, after_id, limit)?;
        ensure_project_registration_bytes(&registrations)?;
        Ok(registrations)
    }

    /// Read again under the settings publication fence after the Git checks.
    pub fn project_move_evidence(
        &self,
        target: &ProjectRegistrationInput,
        expected_revision: i64,
        startup_through: Option<i64>,
    ) -> Result<ProjectMoveEvidence> {
        let _snapshot = self.begin_projection()?;
        let id = &target.id;
        let registration = self
            .get_project_registration("owner", id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "project registration is absent"))?;
        registration.validate()?;
        if registration.revision != expected_revision {
            return Err(publication_stale("project registration revision changed"));
        }
        let cancelled_starts =
            require_move_quiescent(&self.connection, &registration, target, startup_through)?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT DISTINCT json_extract(a.body,'$.reference'), json_extract(a.body,'$.oid')
             FROM artifacts a JOIN tasks t ON t.id=json_extract(a.body,'$.task')
             WHERE a.agent IS NULL AND json_extract(a.body,'$.kind')='archive_ref'
               AND json_extract(a.body,'$.state')='retained'
               AND json_extract(a.body,'$.reference') GLOB 'refs/swarm/archive/?*'
               AND t.project_id=?1 AND json_extract(a.body,'$.common')=?2
               AND json_extract(a.body,'$.repo')=?3
             ORDER BY 1,2 LIMIT ?4",
            )
            .map_err(sql_error!())?;
        let archives = statement
            .query_map(
                params![
                    id,
                    registration.repo_common_dir,
                    registration.checkout,
                    MAX_PAGE_ENTRIES as i64 + 1
                ],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .map_err(sql_error!())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        if archives.is_empty() {
            return Err(Error::new(
                ErrorCode::NotFound,
                "project has no retained Task archive proof",
            ));
        }
        if archives.len() > MAX_PAGE_ENTRIES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "project archive proof exceeds its bound",
            ));
        }
        if archives.iter().any(|(_, oid)| !core::api::is_git_oid(oid))
            || archives.windows(2).any(|w| w[0].0 == w[1].0)
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "invalid or contradictory project archive proof",
            ));
        }
        let published_main: Option<String> = self
            .connection
            .query_row(
                "SELECT s.new_oid FROM integration_steps s JOIN tasks t ON t.id=s.task_id
             WHERE s.kind='push_main' AND s.state='done' AND s.outcome='published'
               AND s.common_dir=?1 AND t.project_id=?2
             ORDER BY s.updated_at DESC,s.id DESC LIMIT 1",
                params![registration.repo_common_dir, id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        if published_main
            .as_deref()
            .is_some_and(|oid| !core::api::is_git_oid(oid))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "invalid recorded publication OID",
            ));
        }
        Ok(ProjectMoveEvidence {
            registration,
            archives,
            published_main,
            cancelled_starts,
        })
    }

    /// Read launch adoption over the trailing day independently of journal retention.
    pub fn project_policy_usage(
        &self,
        project: &str,
        now: i64,
    ) -> Result<core::api::ProjectPolicyUsageView> {
        self.project_policy_usage_for_projects(&[project], now)?
            .pop()
            .ok_or_else(|| Error::new(ErrorCode::Internal, "project policy usage was not returned"))
    }

    /// Read usage in the caller's project order using two bounded page queries.
    pub fn project_policy_usage_for_projects(
        &self,
        projects: &[&str],
        now: i64,
    ) -> Result<Vec<core::api::ProjectPolicyUsageView>> {
        self.ensure_committed_reads()?;
        if projects.is_empty() {
            return Ok(Vec::new());
        }
        validate_limit(projects.len())?;
        let indexes: HashMap<_, _> = projects
            .iter()
            .copied()
            .enumerate()
            .map(|(index, project)| (project, index))
            .collect();
        if indexes.len() != projects.len() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "project policy page contains duplicate IDs",
            ));
        }

        let page = encode_json(&projects)?;
        let cutoff = now.saturating_sub(PROJECT_POLICY_USAGE_WINDOW_MS);
        let mut usage = vec![core::api::ProjectPolicyUsageView::default(); projects.len()];
        let index = |project: &str| {
            indexes.get(project).copied().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "project policy query escaped its page",
                )
            })
        };
        let count = |value: i64| {
            u64::try_from(value).map_err(|_| {
                Error::new(ErrorCode::SourceIntegrity, "negative project policy count")
            })
        };
        {
            let mut statement = self
                .connection
                .prepare_cached(
                    "SELECT p.value, COUNT(*), COALESCE(SUM(a.policy_applied), 0),
                        COALESCE(SUM(a.policy_opt_out_reason IS NOT NULL), 0)
                 FROM json_each(?1) AS p CROSS JOIN agents AS a
                 WHERE a.project = p.value AND a.origin = 'eliot'
                   AND a.created_at BETWEEN ?2 AND ?3
                 GROUP BY p.value",
                )
                .map_err(sql_error!())?;
            let rows = statement
                .query_map(params![page, cutoff, now], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                    ))
                })
                .map_err(sql_error!())?;
            for row in rows {
                let (project, total, applied, opted_out) = row.map_err(sql_error!())?;
                let view = &mut usage[index(&project)?];
                view.applied = count(applied)?;
                view.total = count(total)?;
                view.opted_out = count(opted_out)?;
            }
        }
        let mut statement = self
            .connection
            .prepare_cached(
                "SELECT p.value, a.id, a.policy_opt_out_reason, a.created_at
             FROM json_each(?1) AS p CROSS JOIN agents AS a
             WHERE a.id IN (
                 SELECT id FROM agents
                 WHERE project = p.value AND origin = 'eliot'
                   AND created_at BETWEEN ?2 AND ?3 AND policy_opt_out_reason IS NOT NULL
                 ORDER BY created_at DESC, id DESC LIMIT ?4
             )
             ORDER BY p.value, a.created_at DESC, a.id DESC",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(
                params![
                    page,
                    cutoff,
                    now,
                    core::api::PROJECT_POLICY_OPTOUTS_MAX as i64
                ],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        core::api::ProjectPolicyOptOutView {
                            agent: format_agent_id(row.get(1)?),
                            reason: core::api::sanitize_project_policy_opt_out_reason(row.get(2)?),
                            created_at: row.get(3)?,
                        },
                    ))
                },
            )
            .map_err(sql_error!())?;
        for row in rows {
            let (project, opt_out) = row.map_err(sql_error!())?;
            usage[index(&project)?].opt_outs.push(opt_out);
        }
        for project_usage in &usage {
            project_usage.validate()?;
        }
        Ok(usage)
    }
}

pub(super) fn project_registration_tx(
    connection: &Connection,
    id: &str,
) -> Result<Option<core::api::ProjectRegistrationView>> {
    require_nonempty(id, "project id")?;
    load_project_registration(connection, id)
}

/// Store-side rule authorization used by the rule transaction before it
/// admits an action child. Owner rules have no project authority to check.
pub(super) fn validate_project_rule_admission_tx(
    tx: &Transaction<'_>,
    principal: &str,
    target_agent: &str,
    generation: i64,
    action: &str,
) -> Result<Option<core::api::ProjectRegistrationView>> {
    let Some(project_id) = project_id_from_principal(principal)? else {
        return Ok(None);
    };
    let registration = load_project_registration(tx, &project_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "project registration is absent"))?;
    project_binding_for_agent_tx(tx, &registration, target_agent, generation, action)?;
    Ok(Some(registration))
}

pub(super) fn validate_project_resume_action_tx(
    tx: &Transaction<'_>,
    principal: &str,
    target_agent: &str,
    generation: i64,
    expected_generation: Option<i64>,
    has_linked_input: bool,
) -> Result<Option<core::api::ProjectRegistrationView>> {
    let Some(project_id) = project_id_from_principal(principal)? else {
        return Ok(None);
    };
    if expected_generation.is_some_and(|expected| expected != generation) {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "project resume expected generation does not match the current Agent",
        ));
    }
    let registration = load_project_registration(tx, &project_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "project registration is absent"))?;
    if has_linked_input {
        require_project_registration_action(&registration, "send")?;
    }
    project_binding_for_agent_tx(tx, &registration, target_agent, generation, "resume")?;
    Ok(Some(registration))
}

pub(super) fn decode_frozen_git_fetch(args: &Value) -> Result<core::api::FrozenGitFetch> {
    let frozen = serde_json::from_value::<core::api::FrozenGitFetch>(args.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "git.fetch args must be a frozen intent"))?;
    frozen.validate()?;
    Ok(frozen)
}

pub(super) fn decode_frozen_git_integrate(args: &Value) -> Result<core::api::FrozenGitIntegrate> {
    let frozen =
        serde_json::from_value::<core::api::FrozenGitIntegrate>(args.clone()).map_err(|_| {
            Error::new(
                ErrorCode::Invalid,
                "git.integrate args must be a frozen intent",
            )
        })?;
    frozen.validate()?;
    Ok(frozen)
}

pub(super) fn validate_git_integrate_intent_tx(
    tx: &Transaction<'_>,
    principal: &str,
    frozen: &core::api::FrozenGitIntegrate,
) -> Result<core::api::ProjectRegistrationView> {
    frozen.validate()?;
    let project_id = project_id_from_principal(principal)?;
    if project_id
        .as_deref()
        .is_some_and(|project_id| project_id != frozen.repository)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Project git.integrate repository must match its saved principal",
        ));
    }
    let registration = load_project_registration(tx, &frozen.repository)?.ok_or_else(|| {
        Error::new(
            ErrorCode::NotAllowed,
            "git.integrate repository is not registered",
        )
    })?;
    registration.validate()?;
    if registration.id != frozen.repository
        || registration.revision != frozen.registration_revision
        || registration.checkout != frozen.canonical_checkout
        || registration.repo_common_dir != frozen.common_dir
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.integrate frozen registration binding is stale",
        ));
    }

    let caller = if principal.starts_with("agent:") {
        match super::hierarchy::parse_caller(tx, principal)? {
            super::hierarchy::Caller::Agent {
                num,
                id,
                control,
                project,
            } => Some((num, id, control, project)),
            super::hierarchy::Caller::Owner => None,
        }
    } else {
        None
    };
    match (
        principal,
        project_id.as_deref(),
        frozen.caller.as_ref(),
        caller,
    ) {
        ("owner", None, None, None) => {}
        (_, Some(project_id), None, None) if project_id == frozen.repository => {
            require_project_registration_action(&registration, "git.integrate")?;
        }
        (_, None, Some(frozen_caller), Some((num, id, control, project_scope))) => {
            frozen_caller.validate()?;
            if frozen_caller.agent != id
                || frozen_caller.generation <= 0
                || frozen_caller.control != control
                || frozen_caller.project_scope != project_scope
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "git.integrate manager generation or scope differs from its frozen binding",
                ));
            }
            require_project_registration_action(&registration, "git.integrate")?;
            let manager = super::load_agent_by_num(tx, num)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleGeneration,
                    "git.integrate manager disappeared",
                )
            })?;
            if manager.id != id
                || manager.generation != frozen_caller.generation
                || manager.control != control
                || manager.project_scope() != frozen_caller.project_scope
                || manager.workspace.as_deref() != Some(frozen_caller.workspace.as_str())
                || manager.observe_only
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "git.integrate manager workspace, generation, or scope changed",
                ));
            }
            if let Some(target) = &frozen.fast_forward
                && manager.branch.as_deref() != Some(target.branch.as_str())
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "git.integrate fast-forward target must be the manager's own branch",
                ));
            }
        }
        _ => {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.integrate requires Owner, approved project-rule, or current manager authority",
            ));
        }
    }
    Ok(registration)
}
pub(super) fn validate_git_fetch_intent_tx(
    tx: &Transaction<'_>,
    principal: &str,
    frozen: &core::api::FrozenGitFetch,
) -> Result<core::api::ProjectRegistrationView> {
    // Syntax was validated at decode; this checks live registration state only.
    let project_id = if principal == "owner" {
        None
    } else {
        Some(project_id_from_principal(principal)?.ok_or_else(|| {
            Error::new(ErrorCode::NotAllowed, "git.fetch principal is unauthorized")
        })?)
    };
    if project_id
        .as_deref()
        .is_some_and(|project_id| project_id != frozen.repository)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Project git.fetch repository must match its saved principal",
        ));
    }
    let registration = load_project_registration(tx, &frozen.repository)?.ok_or_else(|| {
        Error::new(
            ErrorCode::NotAllowed,
            "git.fetch repository is not registered",
        )
    })?;
    registration.validate().map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "stored project registration is invalid",
        )
    })?;
    if registration.id != frozen.repository
        || registration.revision != frozen.registration_revision
        || registration.checkout != frozen.canonical_checkout
        || registration.repo_common_dir != frozen.common_dir
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.fetch frozen registration binding is stale",
        ));
    }
    let git = registration.git.as_ref().ok_or_else(|| {
        Error::new(
            ErrorCode::NotAllowed,
            "repository has no Git fetch approval",
        )
    })?;
    if git.fetch_remotes.get(&frozen.remote) != Some(&frozen.endpoint) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.fetch endpoint does not match the approved direct remote",
        ));
    }
    let helper_approved = git.credential_helper == Some(core::api::GitCredentialHelper::Manager);
    if helper_approved != frozen.credential_helper.is_some() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.fetch helper receipt does not match the registered helper policy",
        ));
    }
    if project_id.is_some() {
        require_project_registration_action(&registration, "git.fetch")?;
    }
    Ok(registration)
}

pub(super) fn capture_project_command_binding_tx(
    tx: &Transaction<'_>,
    command: &CommandInsert<'_>,
) -> Result<Option<String>> {
    if command.verb == "git.integrate" {
        let frozen = decode_frozen_git_integrate(command.args)?;
        let registration = validate_git_integrate_intent_tx(tx, command.principal, &frozen)?;
        if project_id_from_principal(command.principal)?.is_some() {
            return encode_json(&targetless_project_command_binding(registration.revision))
                .map(Some);
        }
        return Ok(None);
    }
    let Some(project_id) = project_id_from_principal(command.principal)? else {
        return Ok(None);
    };
    if command.link_kind == Some("stop_interrupt") {
        // The Store creates this child in the same transaction that verifies
        // the dispatched stop and its exact generation/turn binding.
        let binding = command
            .parent_command
            .map(|id| load_command_row(tx, id))
            .transpose()?
            .flatten()
            .and_then(|row| row.project_binding);
        return binding.map(Some).ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "stop interrupt has no parent project binding",
            )
        });
    }
    let registration = load_project_registration(tx, &project_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "project registration is absent"))?;
    let binding = if let Some(target) = command.target {
        if command.verb == "launch" {
            validate_project_launch_args(&registration, command.args)?;
        }
        if command.verb == "send" && command.link_kind == Some("send") {
            project_start_input_binding_tx(tx, &registration, command, target)?
        } else {
            let generation = command.generation.ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "project command has no frozen generation",
                )
            })?;
            project_binding_for_agent_tx(
                tx,
                &registration,
                &format_agent_id(target),
                generation,
                command.verb,
            )?
        }
    } else if command.verb == "git.fetch" {
        let frozen = decode_frozen_git_fetch(command.args)?;
        validate_git_fetch_intent_tx(tx, command.principal, &frozen)?;
        targetless_project_command_binding(registration.revision)
    } else if matches!(command.verb, "notify" | "emit" | "mail.send" | "var.set") {
        require_project_registration_action(&registration, command.verb)?;
        targetless_project_command_binding(registration.revision)
    } else {
        if !matches!(command.verb, "rule" | "timer.run" | "rule.catch_up") {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project principals may only create rule and catch-up parents",
            ));
        }
        targetless_project_command_binding(registration.revision)
    };
    encode_json(&binding).map(Some)
}

pub(super) fn validate_project_command_dispatch_tx(
    tx: &Transaction<'_>,
    command: &CommandRecord,
) -> Result<()> {
    let Some(project_id) = project_id_from_principal(&command.command.principal)? else {
        return Ok(());
    };
    let binding = command
        .project_binding
        .as_deref()
        .and_then(|encoded| serde_json::from_str::<ProjectCommandBinding>(encoded).ok())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "project command has no valid frozen binding",
            )
        })?;
    let registration = load_project_registration(tx, &project_id)?
        .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "project registration was removed"))?;
    if binding.registration_revision != registration.revision {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration changed after command admission",
        ));
    }
    if command.command.verb == "launch" {
        validate_project_launch_args(&registration, &command.command.args)?;
    }
    if command.command.verb == "resume" {
        let target = command.target.ok_or_else(|| {
            Error::new(ErrorCode::NotAllowed, "project resume has no Agent target")
        })?;
        let generation = command
            .command
            .expected_generation
            .or(command.command.generation)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotAllowed,
                    "project resume has no old generation",
                )
            })?;
        let next_generation = generation.checked_add(1).ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "Agent generation cannot be incremented",
            )
        })?;
        let current = project_resume_binding_for_dispatch_tx(
            tx,
            &registration,
            target,
            &command.command.id,
            generation,
            next_generation,
        )?;
        if current != binding {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project resume Agent, workspace or repository binding changed",
            ));
        }
        return Ok(());
    }
    if command.target.is_none() && command.command.verb == "git.integrate" {
        let frozen = decode_frozen_git_integrate(&command.command.args)?;
        validate_git_integrate_intent_tx(tx, &command.command.principal, &frozen)?;
        require_project_registration_action(&registration, "git.integrate")?;
        if binding != targetless_project_command_binding(registration.revision) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Project git.integrate binding does not match its saved registration",
            ));
        }
        return Ok(());
    }
    if command.target.is_none() && command.command.verb == "git.fetch" {
        let frozen = decode_frozen_git_fetch(&command.command.args)?;
        validate_git_fetch_intent_tx(tx, &command.command.principal, &frozen)?;
        require_project_registration_action(&registration, "git.fetch")?;
        if binding != targetless_project_command_binding(registration.revision) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Project git.fetch binding does not match its saved registration",
            ));
        }
        return Ok(());
    }
    if command.target.is_none()
        && matches!(
            command.command.verb.as_str(),
            "notify" | "emit" | "mail.send" | "var.set"
        )
    {
        require_project_registration_action(&registration, &command.command.verb)?;
        if binding != targetless_project_command_binding(registration.revision) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project targetless action binding does not match its saved registration",
            ));
        }
        return Ok(());
    }
    let target = command
        .target
        .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "project command has no Agent target"))?;
    let generation = command
        .command
        .generation
        .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "project command has no generation"))?;
    let current = project_binding_for_agent_tx(
        tx,
        &registration,
        &format_agent_id(target),
        generation,
        &command.command.verb,
    )?;
    if current != binding {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project Agent, workspace, profile or repository binding changed",
        ));
    }
    Ok(())
}

fn project_resume_binding_for_dispatch_tx(
    tx: &Transaction<'_>,
    registration: &core::api::ProjectRegistrationView,
    target: i64,
    command_id: &str,
    old_generation: i64,
    next_generation: i64,
) -> Result<ProjectCommandBinding> {
    require_project_registration_action(registration, "resume")?;
    let agent = load_agent_by_num(tx, target)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "project resume Agent was not found"))?;
    if agent.generation != old_generation || !agent.is_terminal() || agent.active_turn.is_some() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project resume no longer targets its retained terminal generation",
        ));
    }
    if !registration
        .profiles
        .iter()
        .any(|approved| approved == &agent.profile)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration does not approve the retained profile",
        ));
    }
    let workspace_path = agent.workspace.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::NotAllowed,
            "project Agent has no frozen workspace",
        )
    })?;
    let (repo_path, repo_common_dir, workspace_phase, workspace_target_generation) =
        match workspace::load_workspace(tx, target)? {
            Some(workspace)
                if workspace.project == registration.checkout
                    && workspace.repo_path == registration.checkout
                    && workspace.repo_common_dir == registration.repo_common_dir
                    && workspace.worktree_path == workspace_path
                    && workspace.start_command_id == command_id
                    && workspace.phase == WorkspacePhase::Ready
                    && workspace.target_generation == next_generation
                    && workspace.setup_index == workspace.frozen_setup.len() =>
            {
                (
                    workspace.repo_path,
                    workspace.repo_common_dir,
                    Some(WorkspacePhase::Ready),
                    Some(old_generation),
                )
            }
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "managed resume workspace is not ready at its exact next generation",
                ));
            }
            None => registered_checkout_binding(registration, workspace_path)?,
        };
    Ok(ProjectCommandBinding {
        registration_revision: registration.revision,
        profile: Some(agent.profile),
        workspace: Some(workspace_path.to_owned()),
        repo_path: Some(repo_path),
        repo_common_dir: Some(repo_common_dir),
        workspace_phase,
        workspace_target_generation,
    })
}

/// Bind a registered checkout directly when no managed workspace row exists.
fn registered_checkout_binding(
    registration: &core::api::ProjectRegistrationView,
    workspace_path: &str,
) -> Result<(String, String, Option<WorkspacePhase>, Option<i64>)> {
    if workspace_path != registration.checkout {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project Agent workspace is not the registered checkout",
        ));
    }
    Ok((
        registration.checkout.clone(),
        registration.repo_common_dir.clone(),
        None,
        None,
    ))
}

fn targetless_project_command_binding(registration_revision: i64) -> ProjectCommandBinding {
    ProjectCommandBinding {
        registration_revision,
        profile: None,
        workspace: None,
        repo_path: None,
        repo_common_dir: None,
        workspace_phase: None,
        workspace_target_generation: None,
    }
}

fn require_project_registration_action(
    registration: &core::api::ProjectRegistrationView,
    action: &str,
) -> Result<()> {
    if !is_supported_project_registration_action(action) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "project registration action is not implemented",
        ));
    }
    if !registration
        .actions
        .iter()
        .any(|approved| approved == action)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration does not approve this action",
        ));
    }
    Ok(())
}

fn validate_project_launch_args(
    registration: &core::api::ProjectRegistrationView,
    args: &Value,
) -> Result<()> {
    require_project_registration_action(registration, "launch")?;
    let profile = required_string(args, "profile")?;
    if !registration
        .profiles
        .iter()
        .any(|approved| approved == &profile)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration does not approve the launch profile",
        ));
    }
    let workspace = required_string(args, "workspace")?;
    if workspace != registration.checkout {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project launch workspace is not the registered checkout",
        ));
    }
    if args
        .get("worktree")
        .is_some_and(|worktree| !worktree.is_null())
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "project rule launch does not admit managed workspace preparation",
        ));
    }
    if args.get("text").is_some_and(|text| !text.is_null()) {
        require_project_registration_action(registration, "send")?;
    }
    Ok(())
}

fn project_start_input_binding_tx(
    tx: &Transaction<'_>,
    registration: &core::api::ProjectRegistrationView,
    command: &CommandInsert<'_>,
    target: i64,
) -> Result<ProjectCommandBinding> {
    let parent_id = command.parent_command.ok_or_else(|| {
        Error::new(
            ErrorCode::NotAllowed,
            "project launch input must be linked to its admitted launch",
        )
    })?;
    let parent = load_command_record(tx, parent_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "project launch input parent is missing",
        )
    })?;
    let is_launch = parent.command.verb == "launch";
    let is_resume = parent.command.verb == "resume";
    if !is_launch && !is_resume {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "project linked input parent is not a launch or resume",
        ));
    }
    let old_generation = if is_launch {
        0
    } else {
        parent
            .command
            .expected_generation
            .or(parent.command.generation)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "project resume has no retained old generation",
                )
            })?
    };
    let next_generation = old_generation.checked_add(1).ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "project start generation overflow",
        )
    })?;
    let target_id = format_agent_id(target);
    let linked_text = command.args.get("text").and_then(Value::as_str);
    let launch_text = parent.command.args.get("text").and_then(Value::as_str);
    if command.link_kind != Some("send")
        || command.ordinal != Some(0)
        || command.id != format!("{parent_id}/send")
        || command.target != Some(target)
        || command.expected_generation != Some(next_generation)
        || command.generation != Some(next_generation)
        || command.expected_turn_id.is_some()
        || command.turn_id.is_some()
        || command.request_id.is_some()
        || command.probe
        || command.state != CommandState::Queued
        || !command
            .args
            .as_object()
            .is_some_and(|args| args.len() == 1 && args.get("text").is_some_and(Value::is_string))
        || parent.command.method != command.method
        || parent.command.principal != command.principal
        || parent.command.target.as_deref() != Some(target_id.as_str())
        || parent.state != CommandState::Accepted
        || parent.target != Some(target)
        || parent.command.generation != Some(old_generation)
        || (is_launch
            && parent
                .command
                .expected_generation
                .is_some_and(|generation| generation != old_generation))
        || (is_resume
            && parent
                .command
                .expected_generation
                .is_some_and(|generation| generation != old_generation))
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "project linked input does not match its exact queued start and next generation",
        ));
    }
    if is_launch {
        if launch_text.is_none() || linked_text != launch_text {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "project launch input differs from its retained launch text",
            ));
        }
        validate_project_launch_args(registration, &parent.command.args)?;
    } else {
        if !super::resume_parent_payload_matches(&parent, command.args)? {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "project resume input differs from its retained resume request",
            ));
        }
        require_project_registration_action(registration, "resume")?;
    }
    require_project_registration_action(registration, "send")?;
    let agent = load_agent_by_num(tx, target)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "project start Agent was not found"))?;
    let target_is_ready = if is_launch {
        agent.generation == 0 && agent.state == AgentState::Created
    } else {
        agent.generation == old_generation
            && agent.is_terminal()
            && agent.active_turn.is_none()
            && core::api::is_supported_harness(&agent.harness)
            && agent
                .native_scope
                .as_deref()
                .is_some_and(|value| !value.trim().is_empty())
            && agent
                .native_ref
                .as_deref()
                .is_some_and(|value| !value.trim().is_empty())
    };
    if !target_is_ready {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project linked input is not bound to the next generation of its retained Agent",
        ));
    }
    let action = if is_launch { "launch" } else { "resume" };
    let mut binding =
        project_binding_for_agent_tx(tx, registration, &target_id, old_generation, action)?;
    let saved = parent
        .project_binding
        .as_deref()
        .and_then(|value| serde_json::from_str::<ProjectCommandBinding>(value).ok())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "project launch has no saved binding",
            )
        })?;
    if saved != binding {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "project linked input differs from its start registration binding",
        ));
    }
    if is_resume && binding.workspace_phase == Some(WorkspacePhase::Ready) {
        binding.workspace_target_generation = Some(next_generation);
    }
    Ok(binding)
}

fn project_binding_for_agent_tx(
    tx: &Transaction<'_>,
    registration: &core::api::ProjectRegistrationView,
    target_agent: &str,
    generation: i64,
    action: &str,
) -> Result<ProjectCommandBinding> {
    if !is_supported_project_action(action) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "project action is not implemented",
        ));
    }
    if !registration
        .actions
        .iter()
        .any(|approved| approved == action)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration does not approve this action",
        ));
    }
    let agent_num = parse_agent_id(target_agent)?;
    let agent = load_agent_by_num(tx, agent_num)?.ok_or_else(|| {
        Error::new(
            ErrorCode::NotFound,
            "project action target Agent was not found",
        )
    })?;
    if agent.generation != generation {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project action target generation does not match",
        ));
    }
    if !registration
        .profiles
        .iter()
        .any(|approved| approved == &agent.profile)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration does not approve the target profile",
        ));
    }
    let workspace_path = agent.workspace.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::NotAllowed,
            "project Agent has no frozen workspace",
        )
    })?;
    // L3 stores the canonical checkout path in WorkspacePreparation.project,
    // independently of the Agent.project label.
    let (repo_path, repo_common_dir, workspace_phase, workspace_target_generation) =
        match workspace::load_workspace(tx, agent_num)? {
            Some(workspace)
                if workspace.project == registration.checkout
                    && workspace.repo_path == registration.checkout
                    && workspace.repo_common_dir == registration.repo_common_dir
                    && workspace.worktree_path == workspace_path
                    && workspace.phase == WorkspacePhase::Ready
                    && workspace.target_generation == generation =>
            {
                (
                    workspace.repo_path,
                    workspace.repo_common_dir,
                    Some(workspace.phase),
                    Some(workspace.target_generation),
                )
            }
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "managed Agent workspace is not ready at this generation or its repository identity changed",
                ));
            }
            None => registered_checkout_binding(registration, workspace_path)?,
        };
    Ok(ProjectCommandBinding {
        registration_revision: registration.revision,
        profile: Some(agent.profile),
        workspace: Some(workspace_path.to_owned()),
        repo_path: Some(repo_path),
        repo_common_dir: Some(repo_common_dir),
        workspace_phase,
        workspace_target_generation,
    })
}

fn project_id_from_principal(principal: &str) -> Result<Option<String>> {
    let Some(project_id) = principal.strip_prefix(PROJECT_PRINCIPAL_PREFIX) else {
        return Ok(None);
    };
    if project_id.is_empty() || project_id.trim() != project_id {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project principal is invalid",
        ));
    }
    Ok(Some(project_id.to_owned()))
}

fn require_project_owner(principal: &str) -> Result<()> {
    require_nonempty(principal, "principal")?;
    if principal != "owner" {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration requires the owner principal",
        ));
    }
    Ok(())
}

fn normalize_registration(input: &ProjectRegistrationInput) -> Result<ProjectRegistrationInput> {
    let mut profiles = input.profiles.clone();
    let mut actions = input.actions.clone();
    let git = input.git.clone();
    normalize_allowset(&mut profiles, "project profiles")?;
    normalize_allowset(&mut actions, "project actions")?;
    if actions
        .iter()
        .any(|action| !is_supported_project_registration_action(action))
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "project registration contains an unimplemented action",
        ));
    }
    let view = core::api::ProjectRegistrationView {
        id: input.id.clone(),
        checkout: input.checkout.clone(),
        repo_common_dir: input.repo_common_dir.clone(),
        git: git.clone(),
        profiles: profiles.clone(),
        actions: actions.clone(),
        revision: 1,
        policy_usage: core::api::ProjectPolicyUsageView::default(),
        origin: None,
        checkouts: Vec::new(),
        git_refreshing: false,
        git_watch_unsupported: false,
    };
    view.validate()?;
    Ok(ProjectRegistrationInput {
        id: input.id.clone(),
        checkout: input.checkout.clone(),
        repo_common_dir: input.repo_common_dir.clone(),
        git,
        profiles,
        actions,
    })
}

fn is_supported_project_action(action: &str) -> bool {
    matches!(
        action,
        "launch"
            | "resume"
            | "stop"
            | "send"
            | "interrupt"
            | "steer"
            | "inject"
            | "approve"
            | "deny"
            | "answer"
            | "git.fetch"
            | "git.integrate"
            | "notify"
            | "emit"
            | "mail.send"
            | "var.set"
    )
}

fn is_supported_project_registration_action(action: &str) -> bool {
    is_supported_project_action(action) || action == core::api::PROJECT_ASSIGNMENT_CLAIM_ACTION
}

fn normalize_allowset(values: &mut [String], name: &str) -> Result<()> {
    let mut seen = HashSet::with_capacity(values.len());
    for value in values.iter() {
        require_nonempty(value, name)?;
        if value.trim() != value || !seen.insert(value.as_str()) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("{name} are invalid or duplicated"),
            ));
        }
    }
    values.sort();
    Ok(())
}

fn upsert_project_registration_tx(
    tx: &Transaction<'_>,
    input: &ProjectRegistrationInput,
    now: i64,
) -> Result<(core::api::ProjectRegistrationView, bool)> {
    // NULL starts a new interval at the autoincrement revision, including
    // on first registration, removal and re-addition, or upgrade.
    let mut publication_since = None;
    if let Some(existing) = load_project_registration(tx, &input.id)? {
        if existing.checkout == input.checkout
            && existing.repo_common_dir == input.repo_common_dir
            && existing.git == input.git
            && existing.profiles == input.profiles
            && existing.actions == input.actions
        {
            return Ok((existing, false));
        }
        if input.matches_publication(&existing) {
            publication_since = publication_revision(tx, &input.id)?;
        }
        let changed = tx
            .execute(
                "DELETE FROM project_registrations WHERE id = ?1 AND revision = ?2",
                params![input.id, existing.revision],
            )
            .map_err(sql_error!())?;
        if changed != 1 {
            return Err(Error::new(
                ErrorCode::BadState,
                "project registration changed before its update",
            ));
        }
    }
    let profiles = encode_json(&input.profiles)?;
    let actions = encode_json(&input.actions)?;
    let git = input.git.as_ref().map(encode_json).transpose()?;
    tx.execute(
        "INSERT INTO project_registrations(
             id, checkout, repo_common_dir, profiles, actions, git, publication_since
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            input.id,
            input.checkout,
            input.repo_common_dir,
            profiles,
            actions,
            git,
            publication_since,
        ],
    )
    .map_err(sql_error!())?;
    let rearmed = Store::rearm_publication_registration_tx(tx, &input.id, now)?;
    let view = load_project_registration(tx, &input.id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::Internal,
            "upserted project registration disappeared",
        )
    })?;
    Ok((view, rearmed))
}

pub(super) fn publication_revision(connection: &Connection, id: &str) -> Result<Option<i64>> {
    connection
        .query_row(
            "SELECT COALESCE(publication_since,revision) FROM project_registrations WHERE id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
}

fn project_registration_ids_tx(connection: &Connection) -> Result<Vec<String>> {
    let mut statement = connection
        .prepare("SELECT id FROM project_registrations ORDER BY id")
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sql_error!())?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

fn list_project_registrations_tx(
    connection: &Connection,
    after_id: Option<&str>,
    limit: usize,
) -> Result<Vec<core::api::ProjectRegistrationView>> {
    let mut statement = connection
        .prepare(
            "SELECT revision, id, checkout, repo_common_dir, profiles, actions, git
             FROM project_registrations
             WHERE ?1 IS NULL OR id > ?1
             ORDER BY id LIMIT ?2",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map(
            params![after_id, limit as i64],
            project_registration_from_row,
        )
        .map_err(sql_error!())?;
    let mut registrations = Vec::new();
    for row in rows {
        registrations.push(row.map_err(sql_error!())?);
    }
    Ok(registrations)
}

pub(crate) fn load_project_registration(
    connection: &Connection,
    id: &str,
) -> Result<Option<core::api::ProjectRegistrationView>> {
    connection
        .query_row(
            "SELECT revision, id, checkout, repo_common_dir, profiles, actions, git
             FROM project_registrations WHERE id = ?1",
            [id],
            project_registration_from_row,
        )
        .optional()
        .map_err(sql_error!())
}

/// Relocation does not delete history. A closed old generation can retain
/// unknown receipts, but no writer may acquire the replacement checkout.
fn require_move_quiescent(
    db: &Connection,
    project: &core::api::ProjectRegistrationView,
    target: &ProjectRegistrationInput,
    startup_through: Option<i64>,
) -> Result<Vec<core::CommandScope>> {
    let destination = &target.repo_common_dir;
    let busy = || {
        Error::new(
            ErrorCode::Busy,
            "project move requires quiescent work and Git writers",
        )
    };
    let active: bool = db
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM project_assignments WHERE project=?1
                            AND (manager IS NOT NULL OR remote_manager IS NOT NULL OR start_command IS NOT NULL))
         OR EXISTS(SELECT 1 FROM project_transfers WHERE project=?1)
         OR EXISTS(SELECT 1 FROM tasks WHERE project_id=?1 AND status NOT IN ('done','cancelled'))
         OR EXISTS(SELECT 1 FROM commands WHERE principal='project:'||?1
                   AND state IN ('accepted','queued','dispatched','unknown'))
         OR EXISTS(SELECT 1 FROM commands c CROSS JOIN agents a ON c.target=a.id
                   WHERE a.project=?1 AND c.state IN ('accepted','queued','dispatched','unknown')
                     AND (c.state!='unknown' OR c.project_binding IS NOT NULL
                          OR (c.generation IS a.generation AND c.verb!='worktree.remove')))
         OR EXISTS(SELECT 1 FROM agents a JOIN workspaces w ON w.agent=a.id
                   WHERE w.repo_common_dir IN (?2,?3) AND w.phase!='removed'
                     AND (a.state NOT IN ('stopped','failed','lost') OR a.capacity_generation IS NOT NULL))
         OR EXISTS(SELECT 1 FROM source_state s JOIN agents a ON a.id=s.agent
                   WHERE a.project=?1 AND s.state='open'
                     AND s.source NOT IN ('daemon','os','git','workspace_process'))
         OR EXISTS(SELECT 1 FROM processes p CROSS JOIN agents a
                   ON p.owner GLOB 'agent:a'||a.id||'#*' OR p.owner GLOB 'workspace:a'||a.id||'#*'
                   WHERE a.project=?1 AND p.state != 'exited')
         OR EXISTS(SELECT 1 FROM project_registrations WHERE id!=?1 AND repo_common_dir=?3)
         OR EXISTS(SELECT 1 FROM integration_steps WHERE common_dir IN (?2,?3)
                   AND (state='sending' OR sender_armed OR sender_process IS NOT NULL
                        OR ((kind!='cleanup' OR common_dir=?3) AND state IN ('planned','unknown'))))",
            params![project.id, project.repo_common_dir, destination],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if active
        || !organization::retained_root_writers(db, &project.id, None, 1)?.is_empty()
        || repo_git_write_conflicts_tx(db, "", &project.repo_common_dir)?
        || repo_git_write_conflicts_tx(db, "", destination)?
    {
        return Err(busy());
    }
    for path in [&project.checkout, &target.checkout] {
        if workspace::workspace_has_writers(db, None, path, workspace::workspace_paths_overlap)?
            || workspace::assignment_overlaps_workspace(db, path)?
            || workspace::overlaps_task_workspace(db, path, None)?
        {
            return Err(busy());
        }
    }
    // Cancellation is not exit proof. Keep the normal cleanup rule unless
    // the daemon can independently exclude a current writer at publication.
    let mut work = db
        .prepare(
            "SELECT (SELECT i.scope_json FROM task_runtime_intents i
                     WHERE i.task_id=c.task_id AND i.gen=c.gen
                       AND i.attempt_id=c.attempt_id AND i.kind='start'
                     ORDER BY i.created_at,i.rev,i.op_id LIMIT 1)
         FROM workspaces w
         LEFT JOIN task_attempt_custody c ON c.workspace_id=w.id
         WHERE w.agent IS NULL AND w.phase!='removed' AND w.repo_common_dir IN (?1,?2)
         ORDER BY w.id",
        )
        .map_err(sql_error!())?;
    let scopes = work
        .query_map(params![project.repo_common_dir, destination], |r| {
            r.get::<_, Option<String>>(0)
        })
        .map_err(sql_error!())?;
    let mut cancelled_starts = Vec::new();
    for row in scopes {
        let scope: core::CommandScope =
            decode_typed_json(&row.map_err(sql_error!())?.ok_or_else(busy)?)?;
        let (workspace, _, quiet) = task_attempts::task_cleanup_workspace_on(db, &scope)?;
        if quiet {
            continue;
        }
        if let Some(through) = startup_through
            && workspace.project_id == project.id
            && workspace.ready
            && workspace.state == "ready"
            && workspace.stop_proof.is_none()
            && matches!(
                workspace.attempt.status,
                core::AttemptStatus::Stopping | core::AttemptStatus::Lost
            )
            && workspace.preparation.as_ref().is_some_and(|p| {
                p.repo_path == project.checkout
                    && p.repo_common_dir == project.repo_common_dir
                    && p.project == project.id
            })
            && !check_runs::local_scan_custody_open_on(db, &scope)?
        {
            let starts = task_attempts::cancelled_move_starts_on(db, &scope, &project.id, through)?;
            if starts.first() == Some(&scope)
                && cancelled_starts.len() + starts.len() <= MAX_PAGE_ENTRIES
            {
                for start in &starts {
                    start.validate_owner(&workspace.attempt)?;
                }
                cancelled_starts.extend(starts);
                continue;
            }
        }
        return Err(Error::new(
            ErrorCode::AgentNotQuiescent,
            format!(
                "Task {} still needs writer exit proof before moving the project",
                scope.task
            ),
        ));
    }
    let mut lost = db
        .prepare(
            "SELECT id,generation FROM agents WHERE project=?1 AND state='lost' AND observe_only=0",
        )
        .map_err(sql_error!())?;
    let rows = lost
        .query_map([&project.id], |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(sql_error!())?;
    for row in rows {
        let (agent, generation) = row.map_err(sql_error!())?;
        if !capacity::has_owned_exit_and_reader_drain_tx(db, agent, generation)? {
            return Err(busy());
        }
    }
    Ok(cancelled_starts)
}

fn ensure_project_registration_bytes(
    registrations: &[core::api::ProjectRegistrationView],
) -> Result<()> {
    if encode_json(&registrations)?.len() > MAX_PAGE_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "project registration result exceeds 900 KiB",
        ));
    }
    Ok(())
}

fn project_registration_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<core::api::ProjectRegistrationView> {
    let revision: i64 = row.get(0)?;
    let id: String = row.get(1)?;
    let checkout: String = row.get(2)?;
    let repo_common_dir: String = row.get(3)?;
    let profiles_text: String = row.get(4)?;
    let actions_text: String = row.get(5)?;
    let git_text: Option<String> = row.get(6)?;
    let profiles = serde_json::from_str(&profiles_text).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            4,
            rusqlite::types::Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid project profiles",
            )),
        )
    })?;
    let actions = serde_json::from_str(&actions_text).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            5,
            rusqlite::types::Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid project actions",
            )),
        )
    })?;
    let git = git_text
        .map(|text| {
            serde_json::from_str::<core::api::ProjectGitView>(&text).map_err(|_| {
                rusqlite::Error::FromSqlConversionFailure(
                    6,
                    rusqlite::types::Type::Text,
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "invalid project Git registration",
                    )),
                )
            })
        })
        .transpose()?;
    Ok(core::api::ProjectRegistrationView {
        id,
        checkout,
        repo_common_dir,
        git,
        profiles,
        actions,
        revision,
        policy_usage: core::api::ProjectPolicyUsageView::default(),
        origin: None,
        checkouts: Vec::new(),
        git_refreshing: false,
        git_watch_unsupported: false,
    })
}

fn publication_stale(message: &str) -> Error {
    Error::new(ErrorCode::StaleSubject, message)
}

pub(crate) fn verify_publication_target(
    conn: &Connection,
    project_id: &str,
    transport: &FrozenGitFetch,
) -> Result<ProjectGitPublicationView> {
    publication_target_if_registered(conn, project_id, transport)?
        .ok_or_else(publication_registration_unavailable)
}

/// Distinguish no registration row from a present but unauthorized target.
/// An absent row is not publication authority.
pub(crate) fn publication_target_if_registered(
    conn: &Connection,
    project_id: &str,
    transport: &FrozenGitFetch,
) -> Result<Option<ProjectGitPublicationView>> {
    let Some(project) = crate::projects::project_registration_tx(conn, project_id)? else {
        return Ok(None);
    };
    if project.id == transport.repository
        && transport.registration_revision < project.revision
        && crate::projects::publication_revision(conn, project_id)?
            .is_none_or(|since| transport.registration_revision < since)
    {
        return Err(
            publication_stale("The registered publication target changed before sending")
                .with_where("publication.admission.registration"),
        );
    }
    verify_exact_publication_target(&project, transport).map(Some)
}

// Observing completed publication is not authority to send or delete.
pub(crate) fn verify_finished_pr_readback_target(
    conn: &Connection,
    project_id: &str,
    transport: &FrozenGitFetch,
) -> Result<(ProjectGitPublicationView, i64)> {
    let publication_since =
        crate::projects::publication_revision(conn, project_id)?.ok_or_else(|| {
            publication_stale("Publication registration boundary is unavailable")
                .with_where("publication.target.registration")
        })?;
    let project = registered_publication_project(conn, project_id)?;
    let publication = verify_exact_publication_target(&project, transport)?;
    Ok((publication, publication_since))
}

fn registered_publication_project(
    conn: &Connection,
    project_id: &str,
) -> Result<core::api::ProjectRegistrationView> {
    crate::projects::project_registration_tx(conn, project_id)?
        .ok_or_else(publication_registration_unavailable)
}

pub(crate) fn publication_registration_unavailable() -> Error {
    publication_stale("Publication project registration is unavailable")
        .with_where("publication.target.registration")
}

fn verify_exact_publication_target(
    project: &core::api::ProjectRegistrationView,
    transport: &FrozenGitFetch,
) -> Result<ProjectGitPublicationView> {
    let git = project.git.as_ref();
    let publication = git
        .and_then(|git| git.publication.as_ref())
        .ok_or_else(|| {
            publication_stale("The registered publication policy is unavailable")
                .with_where("publication.target.registration")
        })?;
    let hardened = publication.hardened.as_ref();
    if project.id != transport.repository
        || transport.registration_revision > project.revision
        || transport.remote != "origin"
        || project.checkout != transport.canonical_checkout
        || project.repo_common_dir != transport.common_dir
        || transport.source_ref != "refs/heads/main"
        || hardened != transport.hardened.as_ref().map(|binding| &binding.policy)
        || (hardened.is_some()
            && publication.github_cli.as_ref()
                != transport.hardened.as_ref().map(|binding| &binding.cli))
        || git
            .and_then(|git| git.credential_helper)
            .filter(|_| hardened.is_none())
            != transport
                .credential_helper
                .as_ref()
                .map(|_| core::api::GitCredentialHelper::Manager)
        || publication.remotes.get(&transport.remote) != Some(&transport.endpoint)
    {
        return Err(
            publication_stale("Publication target or its registered authority changed")
                .with_where("publication.target.registration"),
        );
    }
    if !publication.supports_hardened_task_publication() {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Hardened Task publication requires main mode or pull-request mode with a GitHub CLI user",
        )
        .with_where("publication.hardened.forge_steps"));
    }
    Ok(publication.clone())
}
