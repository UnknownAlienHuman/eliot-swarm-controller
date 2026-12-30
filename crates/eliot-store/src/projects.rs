//! Projects, their current grants and publication settings.
use super::*;
use eliot_core::{
    ErrorCode,
    api::{ProjectGitPublicationView, ProjectRegistrationView, PublicationTarget},
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProjectRegistrationInput {
    pub id: String,
    pub name: Option<String>,
    pub shared_workspace: bool,
    pub command_guards: Value,
    pub checkout: String,
    pub repo_common_dir: String,
    pub git: Option<core::api::ProjectGitView>,
    pub policy: Option<core::api::ProjectPolicyConfig>,
    pub profiles: Vec<String>,
    pub actions: Vec<String>,
}

pub struct ProjectMoveEvidence {
    pub registration: ProjectRegistrationView,
    pub archives: Vec<(String, String)>,
    pub published_main: Option<String>,
}

impl Store {
    pub fn list_project_checkouts_readonly(db_path: &Path) -> Result<Vec<(String, String)>> {
        let Some(connection) = open_stopped_store_table(db_path, "project_registrations")? else {
            return Ok(Vec::new());
        };
        let mut statement =
            db!(connection.prepare("SELECT checkout, repo_common_dir FROM project_registrations"));
        let rows = db!(statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?))));
        Ok(db!(rows.collect::<rusqlite::Result<_>>()))
    }

    pub fn upsert_project_registration(
        &mut self,
        principal: &str,
        input: &ProjectRegistrationInput,
        now: i64,
    ) -> Result<Change<(ProjectRegistrationView, bool)>> {
        require_project_owner(principal)?;
        self.task_write(|tx| {
            let rearmed = upsert_project(tx, input, now)?;
            let project = registered(tx, &input.id)?;
            Ok(Change {
                value: (project, rearmed),
                events: Vec::new(),
            })
        })
    }

    pub fn reconcile_project_registrations(
        &mut self,
        principal: &str,
        inputs: &[ProjectRegistrationInput],
        now: i64,
    ) -> Result<bool> {
        require_project_owner(principal)?;
        if inputs.len() > MAX_PAGE_ENTRIES {
            return Err(Error::new(ErrorCode::FrameTooLarge, "too many projects"));
        }
        self.task_write(|tx| {
            let mut rearmed = false;
            let ids = inputs.iter().map(|p| &p.id).collect::<Vec<_>>();
            let mut query = db!(tx.prepare("SELECT id FROM project_registrations WHERE id NOT IN (SELECT value FROM json_each(?1))"));
            let rows = db!(query.query_map([encode_json(&ids)?], |r| r.get::<_, String>(0)));
            let removed = db!(rows.collect::<rusqlite::Result<Vec<_>>>());
            for id in removed {
                unregister(tx, &id)?;
            }
            for input in inputs {
                rearmed |= upsert_project(tx, input, now)?;
            }
            Ok(rearmed)
        })
    }

    pub fn remove_project_registrations(&mut self, ids: &[String]) -> Result<()> {
        self.task_write(|tx| {
            for id in ids {
                unregister(tx, id)?;
            }
            Ok(())
        })
    }

    pub fn get_project_registration(
        &self,
        principal: &str,
        id: &str,
    ) -> Result<Option<ProjectRegistrationView>> {
        require_project_owner(principal)?;
        project_registration_tx(&self.connection, id)
    }

    pub fn list_project_registrations(
        &self,
        principal: &str,
        after_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ProjectRegistrationView>> {
        require_project_owner(principal)?;
        validate_limit(limit)?;
        list_project_registrations_tx(&self.connection, after_id, limit)
    }

    pub fn project_move_evidence(
        &self,
        target: &ProjectRegistrationInput,
        expected_revision: i64,
    ) -> Result<ProjectMoveEvidence> {
        let db = &self.connection;
        let id = &target.id;
        let registration = self
            .get_project_registration("owner", id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "project is not registered"))?;
        if registration.revision != expected_revision {
            return Err(publication_stale("project registration revision changed"));
        }
        let busy: bool = db!(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM projects WHERE id=?1 AND
                 (manager IS NOT NULL OR remote_manager IS NOT NULL OR transfer_intent IS NOT NULL))
             OR EXISTS(SELECT 1 FROM tasks WHERE project_id=?1 AND status NOT IN ('done','cancelled'))
             OR EXISTS(SELECT 1 FROM project_registrations WHERE id!=?1 AND repo_common_dir=?2)
             OR EXISTS(SELECT 1 FROM integration_steps WHERE common_dir IN (?2,?3)
                 AND (state='sending' OR sender_armed OR sender_process IS NOT NULL))",
             params![id,target.repo_common_dir,registration.repo_common_dir], |r| r.get(0)
        ));
        if busy
            || self.project_in_use(id, &registration.checkout)?
            || repo_git_write_conflicts_tx(db, "", &target.repo_common_dir)?
            || workspace::workspace_has_writers(
                db,
                None,
                &target.checkout,
                workspace::workspace_paths_overlap,
            )?
        {
            return Err(Error::new(
                ErrorCode::Busy,
                "Finish active work before moving the project.",
            ));
        }
        let mut query = db!(db.prepare(
            "SELECT DISTINCT json_extract(a.body,'$.reference'), json_extract(a.body,'$.oid')
             FROM git_resources a JOIN tasks t ON t.id=json_extract(a.body,'$.task')
             WHERE json_extract(a.body,'$.kind')='archive_ref'
               AND json_extract(a.body,'$.state')='retained'
               AND json_extract(a.body,'$.reference') GLOB 'refs/swarm/archive/?*'
               AND t.project_id=?1 AND json_extract(a.body,'$.common')=?2
               AND json_extract(a.body,'$.repo')=?3"
        ));
        let rows = db!(query.query_map(
            params![id, registration.repo_common_dir, registration.checkout],
            |r| Ok((r.get(0)?, r.get(1)?))
        ));
        let archives = db!(rows.collect::<rusqlite::Result<_>>());
        let published_main = db!(db
            .query_row(
                "SELECT s.new_oid FROM integration_steps s JOIN tasks t ON t.id=s.task_id
             WHERE s.kind='push_main' AND s.state='done' AND s.outcome='published'
               AND s.common_dir=?1 AND t.project_id=?2
             ORDER BY s.updated_at DESC,s.id DESC LIMIT 1",
                params![registration.repo_common_dir, id],
                |r| r.get(0)
            )
            .optional());
        Ok(ProjectMoveEvidence {
            registration,
            archives,
            published_main,
        })
    }

    pub fn project_policy_usage(
        &self,
        project: &str,
        now: i64,
    ) -> Result<core::api::ProjectPolicyUsageView> {
        Ok(self
            .project_policy_usage_for_projects(&[project], now)?
            .remove(0))
    }

    pub fn project_policy_usage_for_projects(
        &self,
        projects: &[&str],
        now: i64,
    ) -> Result<Vec<core::api::ProjectPolicyUsageView>> {
        let page = encode_json(&projects)?;
        let cutoff = now.saturating_sub(86_400_000);
        let mut usage = vec![core::api::ProjectPolicyUsageView::default(); projects.len()];
        let mut query = db!(self.connection.prepare_cached(
            "SELECT p.key,COUNT(*),SUM(a.policy_applied),SUM(a.policy_opt_out_reason IS NOT NULL)
             FROM json_each(?1) p CROSS JOIN agents a
             WHERE a.project=p.value AND a.origin='eliot' AND a.created_at BETWEEN ?2 AND ?3
             GROUP BY p.key"
        ));
        let mut rows = db!(query.query(params![page, cutoff, now]));
        while let Some(r) = db!(rows.next()) {
            let view = &mut usage[db!(r.get::<_, i64>(0)) as usize];
            view.total = db!(r.get::<_, i64>(1)) as u64;
            view.applied = db!(r.get::<_, i64>(2)) as u64;
            view.opted_out = db!(r.get::<_, i64>(3)) as u64;
        }
        let mut query = db!(self.connection.prepare_cached(
            "SELECT p.key,a.id,a.policy_opt_out_reason,a.created_at
             FROM json_each(?1) p CROSS JOIN agents a
             WHERE a.id IN (
                 SELECT id FROM agents
                 WHERE project=p.value AND origin='eliot'
                   AND created_at BETWEEN ?2 AND ?3 AND policy_opt_out_reason IS NOT NULL
                 ORDER BY created_at DESC,id DESC LIMIT ?4)
             ORDER BY p.key,a.created_at DESC,a.id DESC"
        ));
        let mut rows = db!(query.query(params![
            page,
            cutoff,
            now,
            core::api::PROJECT_POLICY_OPTOUTS_MAX as i64
        ]));
        while let Some(r) = db!(rows.next()) {
            usage[db!(r.get::<_, i64>(0)) as usize].opt_outs.push(
                core::api::ProjectPolicyOptOutView {
                    agent: format_agent_id(db!(r.get(1))),
                    reason: core::api::sanitize_project_policy_opt_out_reason(db!(r.get(2))),
                    created_at: db!(r.get(3)),
                },
            );
        }
        Ok(usage)
    }
}

fn unregister(tx: &Transaction<'_>, id: &str) -> Result<()> {
    db!(tx.execute("DELETE FROM projects WHERE id=?1 AND epoch=0", [id]));
    db!(tx.execute("UPDATE projects SET checkout='',repo_common_dir='',profiles='[]',actions='[]',git=NULL,policy=NULL,name=NULL,command_guards=NULL,shared_workspace=0 WHERE id=?1", [id]));
    Ok(())
}

fn upsert_project(
    tx: &Transaction<'_>,
    input: &ProjectRegistrationInput,
    now: i64,
) -> Result<bool> {
    // Compare settings, not their JSON spelling: old rows can contain retired keys.
    let previous = project_registration_tx(tx, &input.id)?
        .filter(|p| p.checkout == input.checkout && p.repo_common_dir == input.repo_common_dir);
    let same_registration = previous.as_ref().is_some_and(|p| {
        p.profiles == input.profiles && p.actions == input.actions && p.git == input.git
    });
    if same_registration
        && previous.as_ref().is_some_and(|p| {
            p.policy == input.policy
                && p.name == input.name
                && p.shared_workspace == input.shared_workspace
                && p.command_guards == input.command_guards
        })
    {
        return Ok(false);
    }
    let same_publication = previous.as_ref().is_some_and(|p| {
        publication_settings(p.git.as_ref()) == publication_settings(input.git.as_ref())
    });
    db!(tx.execute(
        "INSERT INTO projects(id,checkout,repo_common_dir,profiles,actions,git,policy,name,shared_workspace,command_guards)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
         ON CONFLICT(id) DO UPDATE SET
           revision=CASE WHEN ?11 THEN revision ELSE excluded.revision END,
           publication_since=CASE WHEN ?12 THEN COALESCE(publication_since,revision) END,
           checkout=?2,repo_common_dir=?3,profiles=?4,actions=?5,git=?6,policy=?7,name=?8,
           shared_workspace=?9,command_guards=?10",
        params![input.id,input.checkout,input.repo_common_dir,encode_json(&input.profiles)?,
                encode_json(&input.actions)?,input.git.as_ref().map(encode_json).transpose()?,
                input.policy.as_ref().map(encode_json).transpose()?,input.name,input.shared_workspace,
                encode_json(&input.command_guards)?,same_registration,same_publication]));
    Ok(!same_registration && Store::rearm_publication_registration_tx(tx, &input.id, now)?)
}

fn publication_settings(git: Option<&core::api::ProjectGitView>) -> Option<impl Eq + '_> {
    let policy = git?.publication.as_ref()?;
    Some((
        policy.remotes.get("origin"),
        policy.task_publication,
        policy
            .github_cli
            .as_ref()
            .filter(|_| policy.task_publication != core::api::TaskPublicationMode::Main),
    ))
}

pub(super) fn publication_revision(connection: &Connection, id: &str) -> Result<Option<i64>> {
    Ok(db!(connection
        .query_row(
            "SELECT publication_revision FROM project_registrations WHERE id=?1",
            [id],
            |r| r.get(0)
        )
        .optional()))
}

fn list_project_registrations_tx(
    connection: &Connection,
    after: Option<&str>,
    limit: usize,
) -> Result<Vec<ProjectRegistrationView>> {
    let mut query =
        db!(connection
            .prepare("SELECT * FROM project_registrations WHERE id>?1 ORDER BY id LIMIT ?2"));
    let mut rows = db!(query.query(params![after.unwrap_or_default(), limit as i64]));
    let mut projects = Vec::new();
    while let Some(row) = db!(rows.next()) {
        projects.push(project_from_row(row)?);
    }
    Ok(projects)
}

pub(super) fn project_registration_tx(
    connection: &Connection,
    id: &str,
) -> Result<Option<ProjectRegistrationView>> {
    let mut query =
        db!(connection.prepare_cached("SELECT * FROM project_registrations WHERE id=?1"));
    let mut rows = db!(query.query([id]));
    db!(rows.next()).map(project_from_row).transpose()
}

fn project_from_row(row: &rusqlite::Row<'_>) -> Result<ProjectRegistrationView> {
    Ok(ProjectRegistrationView {
        revision: db!(row.get("revision")),
        id: db!(row.get("id")),
        name: db!(row.get("name")),
        shared_workspace: db!(row.get("shared_workspace")),
        command_guards: db!(row.get::<_, Option<String>>("command_guards"))
            .as_deref()
            .map(decode_json)
            .transpose()?
            .unwrap_or_else(|| json!([])),
        checkout: db!(row.get("checkout")),
        repo_common_dir: db!(row.get("repo_common_dir")),
        profiles: decode_typed_json(&db!(row.get::<_, String>("profiles")))?,
        actions: decode_typed_json(&db!(row.get::<_, String>("actions")))?,
        git: db!(row.get::<_, Option<String>>("git"))
            .as_deref()
            .map(decode_typed_json)
            .transpose()?,
        policy: db!(row.get::<_, Option<String>>("policy"))
            .as_deref()
            .map(decode_typed_json)
            .transpose()?,
        policy_usage: Default::default(),
        origin: None,
        checkouts: Vec::new(),
        git_refreshing: false,
        git_watch_unsupported: false,
    })
}

fn registered(conn: &Connection, id: &str) -> Result<ProjectRegistrationView> {
    project_registration_tx(conn, id)?
        .ok_or_else(|| Error::new(ErrorCode::NotAllowed, "project is not registered"))
}

fn require_project_owner(principal: &str) -> Result<()> {
    if principal != "owner" {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project registration requires the owner",
        ));
    }
    Ok(())
}

fn require_action(project: &ProjectRegistrationView, action: &str) -> Result<()> {
    if !project.actions.iter().any(|a| a == action) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project does not approve this action",
        ));
    }
    Ok(())
}

pub(super) fn authorize_target(
    tx: &Transaction<'_>,
    project: &ProjectRegistrationView,
    target: i64,
    generation: Option<i64>,
    resume_dispatch: bool,
) -> Result<()> {
    let agent = load_agent_by_num(tx, target)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "project Agent not found"))?;
    if generation != Some(agent.generation) || !project.profiles.contains(&agent.profile) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "project Agent generation or profile is not approved",
        ));
    }
    let path = agent.workspace.as_deref();
    let allowed = match workspace::load_workspace(tx, target)? {
        Some(w) => {
            w.repo_path == project.checkout
                && w.repo_common_dir == project.repo_common_dir
                && Some(w.worktree_path.as_str()) == path
                && w.phase == WorkspacePhase::Ready
                && w.target_generation == agent.generation + i64::from(resume_dispatch)
        }
        None => path == Some(&project.checkout),
    };
    if !allowed {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Agent workspace is not ready in this project",
        ));
    }
    Ok(())
}

fn authorize_action(
    tx: &Transaction<'_>,
    principal: &str,
    verb: &str,
    args: &Value,
) -> Result<Option<ProjectRegistrationView>> {
    let Some(id) = principal.strip_prefix("project:") else {
        return Ok(None);
    };
    let project = registered(tx, id)?;
    if !matches!(verb, "rule" | "timer.run" | "rule.catch_up") {
        require_action(&project, verb)?;
    }
    if verb == "launch" {
        if !project
            .profiles
            .contains(&required_string(args, "profile")?)
            || required_string(args, "workspace")? != project.checkout
            || !args["worktree"].is_null()
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "project launch requires an approved profile and the registered checkout",
            ));
        }
        if !args["text"].is_null() {
            require_action(&project, "send")?;
        }
    }
    Ok(Some(project))
}

pub(super) fn authorize_command(tx: &Transaction<'_>, command: &CommandInsert<'_>) -> Result<()> {
    // Stop's internal interrupt shares its parent's authorization.
    if command.link_kind == Some("stop_interrupt") {
        return Ok(());
    }
    if let Some(project) = authorize_action(tx, command.principal, command.verb, command.args)?
        && let Some(target) = command.target
    {
        // Linked input is queued for the generation that launch/resume is about to start.
        // Its parent already checked this Agent; check the new generation at dispatch.
        if command.link_kind != Some("send") {
            authorize_target(tx, &project, target, command.generation, false)?;
        }
    }
    Ok(())
}

pub(super) fn validate_project_command_dispatch_tx(
    tx: &Transaction<'_>,
    record: &CommandRecord,
) -> Result<()> {
    let command = &record.command;
    if let Some(project) = authorize_action(tx, &command.principal, &command.verb, &command.args)?
        && let Some(target) = record.target
    {
        authorize_target(
            tx,
            &project,
            target,
            command.generation,
            command.verb == "resume",
        )?;
    }
    Ok(())
}

pub(super) fn authorize_project_mail(
    tx: &Transaction<'_>,
    project: &str,
    target: i64,
    generation: i64,
) -> Result<()> {
    let project = registered(tx, project)?;
    require_action(&project, "mail.send")?;
    authorize_target(tx, &project, target, Some(generation), false)
}

pub(super) fn decode_frozen_git_integrate(args: &Value) -> Result<core::api::FrozenGitIntegrate> {
    let intent = serde_json::from_value::<core::api::FrozenGitIntegrate>(args.clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "invalid git.integrate arguments"))?;
    intent.validate()?;
    Ok(intent)
}

pub(super) fn validate_git_integrate_intent_tx(
    tx: &Transaction<'_>,
    principal: &str,
    intent: &core::api::FrozenGitIntegrate,
) -> Result<ProjectRegistrationView> {
    let project = registered(tx, &intent.repository)?;
    if project.checkout != intent.canonical_checkout || project.repo_common_dir != intent.common_dir
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "git.integrate repository changed",
        ));
    }
    if principal != "owner" {
        require_action(&project, "git.integrate")?;
    }
    match (principal, &intent.caller) {
        ("owner", None) => {}
        (_, None) if principal.strip_prefix("project:") == Some(&project.id) => {}
        (_, Some(caller)) if principal.starts_with("agent:") => {
            let hierarchy::Caller::Agent { num, id, .. } = hierarchy::parse_caller(tx, principal)?
            else {
                unreachable!()
            };
            let manager = load_agent_by_num(tx, num)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::StaleGeneration,
                    "git.integrate manager disappeared",
                )
            })?;
            if caller.agent != id
                || manager.generation != caller.generation
                || manager.control != caller.control
                || manager.project_scope() != caller.project_scope
                || manager.workspace.as_deref() != Some(&caller.workspace)
                || manager.observe_only
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "git.integrate manager changed",
                ));
            }
            if let Some(target) = &intent.fast_forward
                && manager.branch.as_deref() != Some(target.branch.as_str())
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "git.integrate can only advance the manager's own branch",
                ));
            }
        }
        _ => {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "git.integrate requires owner, project or manager authority",
            ));
        }
    }
    Ok(project)
}

fn publication_stale(message: &str) -> Error {
    Error::new(ErrorCode::StaleSubject, message)
}

pub(crate) fn verify_publication_target(
    conn: &Connection,
    project_id: &str,
    transport: &PublicationTarget,
) -> Result<ProjectGitPublicationView> {
    publication_target_if_registered(conn, project_id, transport)?
        .ok_or_else(publication_registration_unavailable)
}

/// Distinguish no registration row from a present but unauthorized target.
/// An absent row is not publication authority.
pub(crate) fn publication_target_if_registered(
    conn: &Connection,
    project_id: &str,
    transport: &PublicationTarget,
) -> Result<Option<ProjectGitPublicationView>> {
    let Some(project) = crate::projects::project_registration_tx(conn, project_id)? else {
        return Ok(None);
    };
    if project.id == transport.repository
        && transport.registration_revision < project.revision
        && publication_revision(conn, project_id)?
            .is_some_and(|since| transport.registration_revision < since)
    {
        return Err(
            publication_stale("The registered publication target changed before sending")
                .with_where("publication.admission.registration"),
        );
    }
    verify_exact_publication_target(&project, transport).map(Some)
}

pub(crate) fn publication_registration_unavailable() -> Error {
    publication_stale("Publication project registration is unavailable")
        .with_where("publication.target.registration")
}

fn verify_exact_publication_target(
    project: &core::api::ProjectRegistrationView,
    transport: &PublicationTarget,
) -> Result<ProjectGitPublicationView> {
    let git = project.git.as_ref();
    let publication = git
        .and_then(|git| git.publication.as_ref())
        .ok_or_else(|| {
            publication_stale("The registered publication policy is unavailable")
                .with_where("publication.target.registration")
        })?;
    if project.id != transport.repository
        || transport.registration_revision > project.revision
        || project.checkout != transport.canonical_checkout
        || project.repo_common_dir != transport.common_dir
        || publication.remotes.get("origin") != Some(&transport.endpoint)
    {
        return Err(
            publication_stale("Publication target or its registered authority changed")
                .with_where("publication.target.registration"),
        );
    }
    Ok(publication.clone())
}
