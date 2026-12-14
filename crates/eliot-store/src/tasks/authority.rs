use super::*;

pub(crate) type RemoteAccessGrantLoader =
    dyn Fn(&core::RemoteIdentity) -> Result<core::RemoteAccessGrant> + Send + Sync;

/// One remote manager mutation: the verified Access identity and the Grant
/// revision the daemon authorized. A remote manager acts with delegated Owner
/// authority narrowed by its Grant: the admitting transaction rechecks the
/// current Grant, resolves every Project the request touches and commits a
/// redacted `remote.mutation` Event with the outcome.
#[derive(Clone)]
pub(crate) struct RemoteFence {
    identity: core::RemoteIdentity,
    expires_at: u64,
    grant_revision: u64,
    load: std::sync::Arc<RemoteAccessGrantLoader>,
}

const LOCAL_MANAGER_MUTATION: &str = "task.manager_mutation";
pub(super) const LOCAL_MANAGER_ATTRIBUTION: &str = "task.manager_attribution";

#[derive(Clone)]
pub(crate) enum DelegatedTaskFence {
    Remote(RemoteFence),
    Project {
        actor: String,
        lease: project_assignment::LocalTaskAssignment,
    },
}

impl DelegatedTaskFence {
    pub(crate) fn verify_tx(
        &self,
        tx: &Transaction<'_>,
        method: &str,
        payload: &Value,
    ) -> Result<VerifiedProjectScope> {
        match self {
            Self::Remote(fence) => fence.verify_tx(tx, method, RemoteScope::Task(payload)),
            Self::Project { actor, lease } => {
                let refuse = project_assignment::local_task_scope_refusal;
                if !core::api::PROJECT_MANAGER_TASK_METHODS.contains(&method)
                    || !core::api::discovery::method(method).is_some_and(|decl| decl.mutates)
                    || project_assignment::local_task_assignment_on(tx, actor)?.as_ref()
                        != Some(lease)
                {
                    return Err(refuse());
                }
                let (projects, disables_review) =
                    task_projects_on(tx, method, payload, |_| refuse())?;
                if projects.is_empty() || projects.iter().any(|project| project != &lease.project) {
                    return Err(refuse());
                }
                Ok(VerifiedProjectScope {
                    primary_project: lease.project.clone(),
                    projects: vec![lease.project.clone()],
                    task_id: payload["task_id"].as_str().map(str::to_owned),
                    task_disables_review: disables_review,
                    review_refusal: "A Project manager must preserve required Task review",
                })
            }
        }
    }

    pub(crate) fn receipt_principal(&self, method: &str) -> &str {
        match self {
            // Preserve the receipt identity shipped in the create-only slice.
            Self::Project { actor, .. } if method == "task.create" => actor,
            // Legacy pause, correction and Gate readers select Owner receipts.
            _ => "owner",
        }
    }

    pub(crate) fn replay<T: serde::de::DeserializeOwned>(
        &self,
        conn: &Connection,
        id: &str,
        method: &str,
        digest: &[u8],
    ) -> Result<Option<T>> {
        match self {
            Self::Remote(fence) => fence.replay(conn, id, method, digest),
            Self::Project { actor, lease } => replay_delegated_task(
                conn,
                id,
                method,
                digest,
                |principal| {
                    if method == "task.create" {
                        return Ok(principal == actor);
                    }
                    Ok(principal == "owner"
                        && project_manager_receipt_on(conn, id, method, Some((actor, lease)))?)
                },
                project_assignment::local_task_scope_refusal,
            ),
        }
    }

    pub(crate) fn audit_tx(
        &self,
        tx: &Transaction<'_>,
        now: i64,
        id: &str,
        method: &str,
        project: &str,
        outcome: Value,
    ) -> Result<Event> {
        match self {
            Self::Remote(fence) => fence.audit_tx(tx, now, id, method, project, outcome),
            Self::Project { actor, lease } => {
                if method != "task.create" {
                    record_project_manager_receipt_tx(tx, id, method, actor, lease)?;
                }
                insert_daemon_event(
                    tx,
                    now,
                    LOCAL_MANAGER_MUTATION,
                    "task",
                    None,
                    None,
                    json!({"request_id": id, "actor": actor, "project_id": project, "method": method,
                        "epoch": lease.epoch, "revision": lease.revision, "outcome": outcome}),
                )
            }
        }
    }
}

pub(super) fn project_manager_attribution_id(id: &str) -> String {
    format!("task-manager-attribution/{id}")
}

fn project_manager_receipt_on(
    conn: &Connection,
    id: &str,
    method: &str,
    caller: Option<(&str, &project_assignment::LocalTaskAssignment)>,
) -> Result<bool> {
    let (actor, project, epoch, revision) = caller.map_or((None, None, 0, 0), |(actor, lease)| {
        (
            Some(actor),
            Some(lease.project.as_str()),
            lease.epoch,
            lease.revision,
        )
    });
    let attributed: Option<bool> = db!(conn
        .query_row(
            "SELECT (?4 IS NULL OR (json_extract(receipt,'$.method')=?3
              AND principal=?4 AND json_extract(receipt,'$.project_id')=?5
              AND json_extract(receipt,'$.epoch')=?6 AND json_extract(receipt,'$.revision')=?7))
         FROM task_admissions WHERE id=?1 AND method=?2",
            params![
                project_manager_attribution_id(id),
                LOCAL_MANAGER_ATTRIBUTION,
                method,
                actor,
                project,
                epoch,
                revision
            ],
            |row| row.get(0),
        )
        .optional());
    if let Some(attributed) = attributed {
        return Ok(attributed);
    }
    // Review builds recorded only the Event. Use it while that evidence exists.
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM events WHERE kind=?1
         AND ts=(SELECT created_at FROM task_admissions WHERE id=?2 AND method=?3)
         AND json_extract(data,'$.request_id')=?2
         AND json_extract(data,'$.method')=?3
         AND (?4 IS NULL OR (json_extract(data,'$.actor')=?4 AND json_extract(data,'$.project_id')=?5
                           AND json_extract(data,'$.epoch')=?6 AND json_extract(data,'$.revision')=?7)))",
        params![LOCAL_MANAGER_MUTATION, id, method, actor, project, epoch, revision],
        |row| row.get(0),
    ).map_err(sql_error!())
}

/// The Projects one remote mutation touches; all must be in the Grant.
pub(crate) enum RemoteScope<'a> {
    /// Task id, definition Project and dependencies named in the payload.
    Task(&'a Value),
    /// Mail recipients by their registered Agent Project.
    Agents(&'a [String]),
}

pub(crate) struct VerifiedProjectScope {
    pub(crate) primary_project: String,
    projects: Vec<String>,
    task_id: Option<String>,
    task_disables_review: bool,
    review_refusal: &'static str,
}

impl VerifiedProjectScope {
    pub(crate) fn require_fresh_tx(&self, tx: &Transaction<'_>) -> Result<()> {
        if self.task_disables_review {
            let task_requires_review = match self.task_id.as_deref() {
                Some(task_id) => task_summary(tx, task_id)?.review,
                None => false,
            };
            if task_requires_review || accepted_task_workflow(tx)?.1.review.enabled {
                return Err(Error::new(ErrorCode::NotAllowed, self.review_refusal));
            }
        }
        self.require_no_pending_transfer_tx(tx)
    }

    pub(crate) fn require_no_pending_transfer_tx(&self, tx: &Transaction<'_>) -> Result<()> {
        for project in &self.projects {
            project_transfer::require_no_intent(tx, project)?;
        }
        Ok(())
    }
}

impl RemoteFence {
    pub(crate) fn receipt_principal(&self) -> String {
        // Receipts keep the delegated Owner principal that every release
        // reads, so a rollback interprets them as before. The retained
        // `remote.mutation` Event holds the verified identity digest.
        "owner".to_owned()
    }

    /// The receipt binding belongs to this caller: an `owner` receipt with this
    /// identity's `remote.mutation` Event, or an identity-principal receipt.
    fn owns_binding(
        &self,
        conn: &Connection,
        id: &str,
        method: &str,
        principal: &str,
    ) -> Result<bool> {
        Ok(principal == self.identity.principal()
            || principal == "owner" && self.has_audit_provenance(conn, id, method)?)
    }

    pub(crate) fn replay<T: serde::de::DeserializeOwned>(
        &self,
        conn: &Connection,
        id: &str,
        method: &str,
        digest: &[u8],
    ) -> Result<Option<T>> {
        replay_delegated_task(
            conn,
            id,
            method,
            digest,
            |principal| self.owns_binding(conn, id, method, principal),
            || remote_scope_denial("Task receipt is outside the caller's method or identity scope"),
        )
    }

    fn has_audit_provenance(&self, conn: &Connection, id: &str, method: &str) -> Result<bool> {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM events WHERE kind='remote.mutation'
             AND json_extract(data,'$.request_id')=?1
             AND json_extract(data,'$.method')=?2
             AND json_extract(data,'$.identity_sha256')=?3)",
            params![id, method, self.identity.digest()],
            |row| row.get(0),
        )
        .map_err(sql_error!())
    }

    pub(crate) fn replay_write(
        &self,
        conn: &Connection,
        id: &str,
        method: &str,
        digest: &[u8],
    ) -> Result<Option<String>> {
        let Some((principal, bound_method, bound_digest, result)) = crate::write_binding(conn, id)?
        else {
            return Ok(None);
        };
        if bound_method != method || !self.owns_binding(conn, id, method, &principal)? {
            return Err(remote_scope_denial(
                "write receipt is outside the caller's method or identity scope",
            ));
        }
        if bound_digest == digest {
            return Ok(Some(result));
        }
        Err(Error::new(
            ErrorCode::IdConflict,
            "write id is already bound to a different payload",
        ))
    }

    /// Whether this caller holds the write receipt for `id` with this method and
    /// payload. Never an error, so it reveals nothing before the scope check.
    fn holds_write_tx(
        &self,
        conn: &Connection,
        id: &str,
        method: &str,
        digest: &[u8],
    ) -> Result<bool> {
        let Some((principal, bound_method, bound_digest, _)) = crate::write_binding(conn, id)?
        else {
            return Ok(false);
        };
        Ok(bound_method == method
            && bound_digest == digest
            && self.owns_binding(conn, id, method, &principal)?)
    }

    /// A remote principal acts only through [`Store::as_remote_manager`].
    pub(crate) fn refuse_unfenced(principal: &str) -> Result<()> {
        if principal.starts_with(core::REMOTE_ACCESS_PRINCIPAL_PREFIX) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "remote mutation requires its Access Grant",
            ));
        }
        Ok(())
    }

    /// Admit mail whose recipients must all belong to granted Projects.
    pub(crate) fn admit_recipients_tx(
        &self,
        tx: &Transaction<'_>,
        method: &str,
        agents: &[String],
        reply_to_delivery: Option<&str>,
        (id, digest): (&str, &[u8]),
    ) -> Result<VerifiedProjectScope> {
        // A denied Grant must return before any delivery or receipt lookup.
        let grant = self.verify_grant_tx(tx, method)?;
        let mut participants = agents.to_vec();
        if let Some(reply) = reply_to_delivery {
            let source: Option<(String, i64)> = tx
                .query_row(
                    "SELECT sender,recipient FROM messages WHERE delivery_id=?1",
                    [reply],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .map_err(sql_error!())?;
            match source {
                Some((sender, recipient)) if recipient > 0 => {
                    participants.push(crate::format_agent_id(recipient));
                    if sender != "owner" && sender != core::api::SWARM_MAIL_SENDER {
                        participants.push(sender);
                    }
                }
                // Retention removed the replied-to delivery. This caller's
                // readback of its committed reply is scoped by its recipients;
                // a new reply cannot be scoped and is refused.
                None if self.holds_write_tx(tx, id, method, digest)? => {}
                None => return Err(remote_scope_denial("reply delivery does not exist")),
                Some(_) => {
                    return Err(remote_scope_denial(
                        "reply delivery has a non-Agent recipient",
                    ));
                }
            }
        }
        Self::verify_scope_tx(tx, method, RemoteScope::Agents(&participants), &grant)
    }

    /// Verify current Grant and scope inside the mutation transaction.
    pub(crate) fn verify_tx(
        &self,
        tx: &Transaction<'_>,
        method: &str,
        scope: RemoteScope<'_>,
    ) -> Result<VerifiedProjectScope> {
        let grant = self.verify_grant_tx(tx, method)?;
        Self::verify_scope_tx(tx, method, scope, &grant)
    }

    fn verify_grant_tx(
        &self,
        tx: &Transaction<'_>,
        method: &str,
    ) -> Result<core::RemoteAccessGrant> {
        let grant = (self.load)(&self.identity)?;
        let method_decl = core::api::discovery::method(method).ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "method is not registered for remote access",
            )
        })?;
        let admitted_at: i64 = db!(tx.query_row(
            "SELECT CAST(unixepoch('subsec') * 1000 AS INTEGER)",
            [],
            |row| row.get(0),
        ));
        if !grant.matches_identity(&self.identity) {
            return Err(remote_scope_denial(
                "remote Access identity differs from the Grant",
            ));
        }
        if grant.revision != self.grant_revision {
            return Err(remote_scope_denial("remote access Grant revision changed"));
        }
        if self.expires_at.saturating_mul(1_000) <= admitted_at.max(0) as u64 {
            return Err(remote_scope_denial(
                "remote Access identity expired before admission",
            ));
        }
        if grant.expires_utc_ms <= admitted_at {
            return Err(remote_scope_denial(
                "remote access Grant expired before admission",
            ));
        }
        if !grant.allows(method, admitted_at)
            || !method_decl.remote
            || !method_decl
                .principals
                .contains(&core::api::discovery::MethodPrincipal::RemoteManager)
            || !method_decl.mutates
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "remote access grant does not authorize this mutation",
            ));
        }
        Ok(grant)
    }

    fn verify_scope_tx(
        tx: &Transaction<'_>,
        method: &str,
        scope: RemoteScope<'_>,
        grant: &core::RemoteAccessGrant,
    ) -> Result<VerifiedProjectScope> {
        let task_id = match scope {
            RemoteScope::Task(payload) => payload["task_id"].as_str().map(str::to_owned),
            RemoteScope::Agents(_) => None,
        };
        let (mut projects, task_disables_review) = match scope {
            RemoteScope::Task(payload) => {
                task_projects_on(tx, method, payload, remote_scope_denial)?
            }
            RemoteScope::Agents(agents) => {
                let mut projects = Vec::new();
                for agent in agents {
                    let agent_id = core::parse_agent_id(agent)
                        .map_err(|_| remote_scope_denial("invalid Agent in mail scope"))?;
                    let project: Option<String> = db!(tx
                        .query_row(
                            "SELECT project FROM agents WHERE id=?1",
                            [agent_id],
                            |row| row.get(0),
                        )
                        .optional());
                    projects
                        .push(project.ok_or_else(|| remote_scope_denial("Agent does not exist"))?);
                }
                (projects, false)
            }
        };
        let primary_project = projects
            .first()
            .cloned()
            .ok_or_else(|| remote_scope_denial("mutation has no Project scope"))?;
        if projects
            .iter()
            .any(|project| !grant.allows_project(project))
        {
            return Err(remote_scope_denial(
                "mutation touches a Project outside the remote Grant",
            ));
        }
        projects.sort();
        projects.dedup();
        for project in &projects {
            require_registered_task_project(tx, project).map_err(|error| {
                if error.code == ErrorCode::NotFound {
                    remote_scope_denial("Project is no longer registered")
                } else {
                    error
                }
            })?;
        }
        Ok(VerifiedProjectScope {
            primary_project,
            projects,
            task_id,
            task_disables_review,
            review_refusal: "A remote manager must preserve required Task review",
        })
    }

    pub(crate) fn identity_sha256(&self) -> String {
        self.identity.digest()
    }

    pub(crate) fn grant_revision(&self) -> u64 {
        self.grant_revision
    }

    /// Commit the redacted audit Event in the admitting transaction. Access
    /// values, tokens and call arguments are not retained.
    pub(crate) fn audit_tx(
        &self,
        tx: &Transaction<'_>,
        now: i64,
        request_id: &str,
        method: &str,
        project: &str,
        outcome: Value,
    ) -> Result<Event> {
        insert_daemon_event(
            tx,
            now,
            "remote.mutation",
            "task",
            None,
            None,
            json!({
                "request_id": request_id,
                "principal_type": "remote_manager",
                "identity_sha256": self.identity.digest(),
                "method": method,
                "project_id": project,
                "outcome": outcome,
            }),
        )
    }
}

fn task_projects_on(
    tx: &Transaction<'_>,
    method: &str,
    payload: &Value,
    refuse: impl Fn(&'static str) -> Error,
) -> Result<(Vec<String>, bool)> {
    let lookup =
        |task: &str| task_project_on(tx, task)?.ok_or_else(|| refuse("Task does not exist"));
    let mut projects = Vec::new();
    let task = payload["task_id"].as_str();
    if let Some(task) = task {
        projects.push(lookup(task)?);
    }
    let definition = &payload["definition"];
    if let Some(project) = definition["project_id"].as_str() {
        projects.push(project.to_owned());
    }
    for dependency in definition["depends"].as_array().into_iter().flatten() {
        projects.push(lookup(dependency.as_str().unwrap_or_default())?);
    }
    if method == TASK_GATE_DECIDE
        && let (Some(task), Some(gate)) = (task, payload["gate_id"].as_str())
    {
        for dependency in dependency_gate_depends_tx(tx, task, gate)? {
            projects.push(lookup(&dependency)?);
        }
    }
    Ok((projects, definition["review"] == Value::Bool(false)))
}

fn task_project_on(conn: &Connection, task: &str) -> Result<Option<String>> {
    Ok(db!(conn
        .query_row("SELECT project_id FROM tasks WHERE id=?1", [task], |row| {
            row.get(0)
        })
        .optional()))
}

/// Dependencies proposed by Dependency Gate `gate` of `task`. The retained
/// `task.dependency_proposed` Event keeps them after the decision.
fn dependency_gate_depends_tx(tx: &Transaction<'_>, task: &str, gate: &str) -> Result<Vec<String>> {
    let raw: Option<String> = db!(tx
        .query_row(
            "SELECT json_extract(data,'$.subject.depends') FROM events
             WHERE kind='task.dependency_proposed' AND json_extract(data,'$.id')=?1
               AND json_extract(data,'$.task_id')=?2
             ORDER BY seq DESC LIMIT 1",
            params![gate, task],
            |row| row.get(0),
        )
        .optional())
    .flatten();
    raw.as_deref()
        .map(decode)
        .transpose()
        .map(Option::unwrap_or_default)
}

fn remote_scope_denial(reason: &'static str) -> Error {
    Error::new(ErrorCode::NotAllowed, reason)
}

impl Store {
    pub fn set_remote_access_grant_policy(
        &mut self,
        load: impl Fn(&core::RemoteIdentity) -> Result<core::RemoteAccessGrant> + Send + Sync + 'static,
    ) {
        self.remote_access_grant_policy = Some(std::sync::Arc::new(load));
    }

    /// Run one synchronous Store mutation as a remote manager. `mutate`
    /// receives the delegated Owner principal; its admitting transaction
    /// applies the fence for the verified Access identity and the Grant
    /// revision the daemon authorized. The Owner control journal does not
    /// record fenced mutations.
    pub fn as_remote_manager<T>(
        &mut self,
        remote: &core::RemoteCallContext,
        grant_revision: u64,
        mutate: impl FnOnce(&mut Self, &str) -> Result<T>,
    ) -> Result<T> {
        let load = self.remote_access_grant_policy.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::NotAllowed,
                "remote access grants are unavailable",
            )
        })?;
        let fence = DelegatedTaskFence::Remote(RemoteFence {
            identity: remote.identity.clone(),
            expires_at: remote.expires_at,
            grant_revision,
            load,
        });
        self.as_delegated_task_manager(fence, mutate)
    }

    pub fn as_project_task_manager<T>(
        &mut self,
        actor: &str,
        mutate: impl FnOnce(&mut Self, &str) -> Result<T>,
    ) -> Result<T> {
        self.ensure_committed_reads()?;
        let lease = project_assignment::local_task_assignment_on(&self.connection, actor)?
            .ok_or_else(project_assignment::local_task_scope_refusal)?;
        self.as_delegated_task_manager(
            DelegatedTaskFence::Project {
                actor: actor.to_owned(),
                lease,
            },
            mutate,
        )
    }

    fn as_delegated_task_manager<T>(
        &mut self,
        fence: DelegatedTaskFence,
        mutate: impl FnOnce(&mut Self, &str) -> Result<T>,
    ) -> Result<T> {
        let previous = self.delegated_task_fence.replace(fence);
        let result = mutate(self, "owner");
        self.delegated_task_fence = previous;
        result
    }

    pub(crate) fn delegated_task_fence(&self) -> Option<DelegatedTaskFence> {
        self.delegated_task_fence.clone()
    }

    /// The fence of the remote manager mutation in progress, if any.
    pub(crate) fn remote_fence(&self) -> Option<RemoteFence> {
        match &self.delegated_task_fence {
            Some(DelegatedTaskFence::Remote(fence)) => Some(fence.clone()),
            _ => None,
        }
    }

    pub fn require_project_manager_task(&self, principal: &str, task_id: &str) -> Result<()> {
        let project = self.require_project_manager_task_project(principal, None)?;
        if task_project_on(&self.connection, task_id)?.as_deref() != Some(project.as_str()) {
            return Err(project_assignment::local_task_scope_refusal());
        }
        Ok(())
    }
}

pub(crate) fn replay<T: serde::de::DeserializeOwned>(
    conn: &Connection,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
) -> Result<Option<T>> {
    replay_with(conn, id, principal, method, digest, serde_json::from_value)
}

pub(crate) fn replay_with<T>(
    conn: &Connection,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
    decode_response: impl FnOnce(Value) -> std::result::Result<T, serde_json::Error>,
) -> Result<Option<T>> {
    // A delegated receipt can carry `owner`; exact retry belongs to the delegate.
    if principal == "owner"
        && (crate::remote_receipt_on(conn, id, method)?
            || project_manager_receipt_on(conn, id, method, None)?)
    {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Task operation id is already bound to another principal, method or request",
        ));
    }
    replay_bound_with(conn, id, principal, method, digest, decode_response)
}

fn replay_delegated_task<T: serde::de::DeserializeOwned>(
    conn: &Connection,
    id: &str,
    method: &str,
    digest: &[u8],
    owns_binding: impl FnOnce(&str) -> Result<bool>,
    refuse: impl FnOnce() -> Error,
) -> Result<Option<T>> {
    let binding: Option<(String, String, Vec<u8>)> = conn
        .query_row(
            "SELECT principal,method,digest FROM task_admissions WHERE id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((principal, bound_method, bound_digest)) = binding else {
        return Ok(None);
    };
    if bound_method != method || !owns_binding(&principal)? {
        return Err(refuse());
    }
    if bound_digest == digest {
        return replay_bound_with(conn, id, &principal, method, digest, serde_json::from_value);
    }
    Err(Error::new(
        ErrorCode::IdConflict,
        "Task operation id is already bound to a different request",
    ))
}

pub(super) fn replay_bound_with<T>(
    conn: &Connection,
    id: &str,
    principal: &str,
    method: &str,
    digest: &[u8],
    decode_response: impl FnOnce(Value) -> std::result::Result<T, serde_json::Error>,
) -> Result<Option<T>> {
    let binding: Option<(String, String, Vec<u8>, String)> = conn
        .query_row(
            "SELECT principal,method,digest,receipt FROM task_admissions WHERE id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some((bound_principal, bound_method, bound_digest, receipt)) = binding else {
        return Ok(None);
    };
    if bound_principal != principal || bound_method != method || bound_digest != digest {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Task operation id is already bound to another principal, method or request",
        ));
    }
    let value: Value = decode(&receipt)?;
    let value = if matches!(
        method,
        "task.edit" | "task.stop" | LAUNCH_TASK_CREATE_METHOD | BOUND_LAUNCH_TASK_CREATE_METHOD
    ) {
        value.get("response").cloned().unwrap_or(value)
    } else {
        value
    };
    Ok(Some(decode_response(value).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Task admission receipt is invalid",
        )
    })?))
}

/// The caller has already resolved the exact Owner decision and its daemon-minted action ID.
pub(crate) fn owner_task_receipt(
    conn: &Connection,
    id: &str,
    action: &core::api::OwnerAction,
) -> Result<Option<Value>> {
    let Some(task) = action.args["task_id"].as_str() else {
        return Ok(None);
    };
    if project_manager_receipt_on(conn, id, &action.method, None)? {
        return Ok(None);
    }
    let raw: Option<String> = db!(conn
        .query_row(
            "SELECT receipt FROM task_admissions
         WHERE id=?1 AND principal='owner' AND method=?2 AND task_id=?3 AND control_record IS NULL",
            params![id, action.method, task],
            |row| row.get(0),
        )
        .optional());
    raw.map(|raw| {
        let mut receipt: Value = decode(&raw)?;
        if let Some(response) = receipt
            .as_object_mut()
            .and_then(|receipt| receipt.remove("response"))
        {
            receipt = response;
        }
        if matches!(action.method.as_str(), "task.stop" | "task.cancel") {
            let pending: bool = db!(conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM json_each(pending) WHERE json_extract(value,'$.id')=?2)
                 FROM tasks WHERE id=?1", params![task, id], |row| row.get(0),
            ));
            receipt["pending"] = json!(pending);
        }
        Ok(receipt)
    })
    .transpose()
}
