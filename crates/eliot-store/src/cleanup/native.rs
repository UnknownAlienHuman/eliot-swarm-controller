//! Native session history, store retirement and cascade settlement.
use super::custody::cleanup_path;
use super::ledger::transition_native_cascade_artifact;
use super::*;

// Agent deletion preflights a freshly constructed ID. Prefer the exact receipt
// (including a tombstone), then the still-active binding for that session.
// Observed children have no process namespace of their own.
pub(super) fn native_session_namespace(
    connection: &Connection,
    artifact: &ArtifactView,
) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT COALESCE(ar.custody_namespace, a.custody_namespace, p.custody_namespace)
             FROM agents a
             LEFT JOIN artifacts ar ON ar.id=COALESCE(
                 (SELECT id FROM artifacts WHERE id=?2), (SELECT id FROM artifacts WHERE path=?3))
             LEFT JOIN native_child_registrations n ON n.child=a.id
                 AND a.observe_only=1 AND a.origin='native'
                 AND 'native:'||json_extract(n.request,'$.native_scope')||':'||
                     json_extract(n.request,'$.native_ref')=?3
             LEFT JOIN agents p ON p.id=n.producer
             WHERE a.id=?1 AND (ar.id IS NULL OR (ar.agent=a.id
                 AND json_extract(ar.body,'$.path')=?3
                 AND (ar.id<>?2 OR ar.generation=?4)))",
            params![
                parse_agent_id(&artifact.agent)?,
                artifact.id,
                artifact.path,
                artifact.generation
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())
        .map(Option::flatten)
}

impl Store {
    pub fn owns_native_session(&self, artifact: &ArtifactView) -> Result<bool> {
        let namespace = native_session_namespace(&self.connection, artifact)?;
        Ok(namespace.as_deref() == Some(self.custody_namespace()?.as_str()))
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
        validate_retired_opencode_agent(self, &agent)?;

        let scope = agent.native_scope.as_deref().expect("validated scope");
        if scope.starts_with("opencode-login-store:") {
            ensure_shared_login_store_quiescent(self)?;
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
        self.record_created_artifact(artifact)?;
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
            || !self.owns_native_session(artifact)?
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

    pub(super) fn native_history_matches(
        &self,
        agent: &Agent,
        artifact: &ArtifactView,
    ) -> Result<bool> {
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
            let (owner, artifact) = if let Some(mut row) = self.known_artifact_path(&path)? {
                if !self.owns_native_session(&row)? {
                    return Err(native_cascade_custody_changed());
                }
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
                    {
                        return Err(native_cascade_custody_changed());
                    }
                }
                let state = match confirmed {
                    Some(ids) if ids.contains(reference) => "removed",
                    Some(_) => "unknown",
                    None => "registered",
                };
                if row.generation != child.generation || row.kind != ArtifactKind::NativeSession || row.path != path
                    || row.identity != *scope || row.purpose != root.purpose
                    || row.project != root.project || row.state != state
                    || !self.cleanup_authorized(principal, &row)? || !self.cleanup_agent_quiescent(&row)?
                {
                    return Err(native_cascade_custody_changed());
                }
                row.state = "registered".to_owned();
                (child, Some(row))
            } else {
                if self.connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM artifacts WHERE path='retired:'||id
                     AND json_extract(body,'$.kind')='native_session' AND json_extract(body,'$.path')=?1)",
                    [&path], |row| row.get::<_,bool>(0)
                ).map_err(sql_error!())? {
                    return Err(native_cascade_custody_changed());
                }
                (producer.clone(), None)
            };
            self.require_native_session_exclusive(&owner, scope, reference)?;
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
             WHERE json_valid(body) AND json_extract(body,'$.state')='unknown'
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

pub(super) fn native_cascade_custody_changed() -> Error {
    Error::new(
        ErrorCode::SourceIntegrity,
        "retained native cleanup custody differs",
    )
}

pub(super) fn native_cascade_binding(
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

pub(super) fn native_root_absent(root: &ArtifactView, receipt: &CleanupItemOutcome) -> bool {
    root.workspace_native_session()
        && receipt
            .native_effects
            .iter()
            .any(|id| root.path == format!("native:{}:{id}", root.identity))
}

/// A removed root is a recovery anchor only for the original receipt that
/// proved it absent. Older partial settlements can still have an unknown row.
pub(super) fn require_native_cascade_root(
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

pub(super) fn confirmed_native_effects<'a>(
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

pub(super) fn settle_native_cascade(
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

pub(super) fn known_native_session_artifact(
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

fn validate_retired_opencode_agent(store: &Store, agent: &Agent) -> Result<()> {
    let connection = &store.connection;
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
        || !store.owns_native_session(&receipt)?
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
    if crate::load_agent_record(connection, agent_num)?
        .is_some_and(|row| row.capacity_generation.is_some())
    {
        return Ok(false);
    }
    connection
        .query_row(
            "SELECT NOT EXISTS(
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

fn ensure_shared_login_store_quiescent(store: &Store) -> Result<()> {
    let connection = &store.connection;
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
        validate_retired_opencode_agent(store, &agent)?;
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
