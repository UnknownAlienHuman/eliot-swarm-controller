//! Accepted configuration and its mutation receipts. Files are bootstrap input.

use super::*;
use eliot_core::AcceptedRouteBinding;
use eliot_core::api::{ConfigEditRequest, ConfigGetResponse, ExtensionConfig};
use eliot_core::api::{
    NATIVE_DEFAULT_ROUTE_MODEL, ReviewDefinition, RouteDefinition, RouteQualification,
    RouteQualificationBinding, RouteQualificationStatus, RouteQualificationTarget,
    RouteQualifyRequest, RoutesDefinition, RoutesEditRequest, RoutesGetResponse, TriggerDefinition,
    TriggersDefinition, TriggersEditRequest, TriggersEditResponse, TriggersGetResponse,
    WorkflowDefinition, WorkflowEditRequest, WorkflowGetResponse, default_legacy_account_id,
    default_legacy_profile_account_id, seeded_profile_route_id,
};
use serde::{Serialize, de::DeserializeOwned};

const ROUTES: &str = "routes";
const WORKFLOW: &str = "workflow";
const TRIGGERS: &str = "triggers";
const CONFIG: &str = "config";
const QUALIFY_ROUTE: &str = "routes.qualify";

/// The immutable inputs task.create copies under the Store writer guard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedWorkflowPolicy {
    pub workflow_rev: i64,
    pub review: ReviewDefinition,
}

impl Store {
    pub fn selected_route(&self, route_id: &str) -> Result<RouteDefinition> {
        self.ensure_committed_reads()?;
        selected_route(&self.connection, route_id)
    }

    pub fn route_qualification(&self, route_id: &str) -> Result<Option<RouteQualification>> {
        self.ensure_committed_reads()?;
        latest_qualification(&self.connection, route_id)
    }

    pub fn task_resume_qualification(
        &self,
        route: &AcceptedRouteBinding,
    ) -> Result<Option<RouteQualification>> {
        self.ensure_committed_reads()?;
        qualification_for_profile(
            &self.connection,
            &route.route_id,
            Some(&route.process_profile_rev),
        )
    }

    /// The nonsecret profile is content-addressed by the Attempt's digest.
    /// A later qualification of the same profile need not have launched yet.
    pub fn task_resume_profile(&self, route: &AcceptedRouteBinding) -> Result<Option<Value>> {
        self.ensure_committed_reads()?;
        self.connection
            .query_row(
                "SELECT json_extract(target,'$.launch_profile') FROM route_qualifications
             WHERE route_id=?1 AND result IS NOT NULL
               AND json_extract(target,'$.process_profile_rev')=?2
               AND json_type(target,'$.launch_profile')='object'
             ORDER BY rowid DESC LIMIT 1",
                params![route.route_id, route.process_profile_rev],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(sql_error!())?
            .as_deref()
            .map(parse_definition)
            .transpose()
    }

    /// Successful executable evidence belonging to currently accepted routes.
    pub fn qualified_executables(
        &self,
        harness: &str,
        profile: Option<&str>,
    ) -> Result<Vec<RouteQualificationBinding>> {
        self.ensure_committed_reads()?;
        let routes = self.routes_definition()?.definition;
        let mut bindings = Vec::new();
        for route in routes
            .into_iter()
            .flat_map(|routes| routes.route)
            .filter(|route| {
                route.harness == harness
                    && profile.is_none_or(|name| route.qualification_profile() == name)
            })
        {
            if let Some(record) = latest_qualification(&self.connection, &route.id)?
                && record.refusal.is_none()
                && record.binding.target.matches_route(&route)
                && record
                    .binding
                    .target
                    .executable
                    .as_ref()
                    .is_some_and(|executable| {
                        executable
                            .sha256
                            .as_deref()
                            .is_some_and(|digest| eliot_core::is_lowercase_hex(digest, 64))
                    })
            {
                bindings.push(record.binding);
            }
        }
        Ok(bindings)
    }

    pub fn check_route_qualification(
        &self,
        binding: &RouteQualificationBinding,
    ) -> Result<RouteQualificationStatus> {
        self.ensure_committed_reads()?;
        check_route_qualification(&self.connection, binding)
    }

    pub fn route_qualification_receipt(
        &self,
        request: &RouteQualifyRequest,
        task_id: Option<&str>,
    ) -> Result<Option<RouteQualification>> {
        self.ensure_committed_reads()?;
        Ok(qualification_request(&self.connection, request, task_id)?
            .and_then(|(_, record)| record))
    }

    pub fn request_route_qualification(
        &mut self,
        request: &RouteQualifyRequest,
        task_id: Option<&str>,
        target: &RouteQualificationTarget,
        now: i64,
    ) -> Result<Option<RouteQualification>> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let existing = qualification_request(&tx, request, task_id)?;
        if let Some((_, Some(record))) = existing {
            return Ok(Some(record));
        }
        if request.route_id != target.route_id
            || !target.matches_route(&selected_route(&tx, &request.route_id)?)
        {
            return Err(qualification_changed());
        }
        if let Some((admitted, _)) = existing {
            if parse_definition::<RouteQualificationTarget>(&admitted)? != *target {
                return Err(qualification_changed());
            }
            return Ok(None);
        }
        validate_external_call_id(&tx, &request.id, now)?;
        let digest = qualification_request_digest(request, task_id)?;
        insert_write_tx(
            &tx,
            &request.id,
            "owner",
            QUALIFY_ROUTE,
            &digest,
            "null",
            now,
        )?;
        tx.execute(
            "INSERT INTO route_qualifications(request_id, route_id, task_id, target) VALUES (?1, ?2, ?3, ?4)",
            params![request.id, request.route_id, task_id, qualification_json(target)?],
        ).map_err(sql_error!())?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(None)
    }

    pub fn finish_route_qualification(
        &mut self,
        request: &RouteQualifyRequest,
        task_id: Option<&str>,
        record: RouteQualification,
    ) -> Result<(RouteQualification, Option<Event>)> {
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        let Some((admitted, prior)) = qualification_request(&tx, request, task_id)? else {
            return Err(qualification_changed());
        };
        if let Some(prior) = prior {
            return Ok((prior, None));
        }
        let target = &record.binding.target;
        if target.route_id != request.route_id
            || !target.matches_route(&selected_route(&tx, &request.route_id)?)
        {
            return Err(qualification_changed());
        }
        if admitted != qualification_json(target)? {
            return Err(qualification_changed());
        }
        // A shell-only doctor result proves launch prerequisites for an
        // ordinary Agent. Task qualification still requires a credential route.
        let shell_only = task_id.is_none()
            && target.restrictions.require_shell_credential_protection
            && eliot_core::api::HarnessCapabilities::of(&target.harness)
                .task_route_minimum
                .is_none();
        if record.refusal.is_none()
            && (record.binding.version.is_none()
                || target.executable.is_none()
                || target.process_profile_rev.is_none()
                || (!shell_only
                    && !target
                        .credential_selector
                        .as_ref()
                        .is_some_and(|selector| selector.applicable)))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "qualified route evidence is incomplete",
            ));
        }
        let prior_refusal = if let (Some(task_id), Some(_)) = (task_id, &record.refusal) {
            last_task_qualification(&tx, &request.route_id, task_id)?
        } else {
            None
        };
        let settled = tx.execute(
            "UPDATE route_qualifications SET result = ?1 WHERE request_id = ?2 AND result IS NULL",
            params![qualification_json(&record)?, request.id],
        ).map_err(sql_error!())?;
        if settled != 1 {
            return Err(qualification_changed());
        }
        let event = if record.refusal.is_none() && !shell_only {
            Some(insert_daemon_event(
                &tx,
                record.checked_at_ms,
                "task.route_qualified",
                "daemon",
                None,
                None,
                json!({"route_id": request.route_id}),
            )?)
        } else if let (Some(task_id), Some(refusal)) = (task_id, &record.refusal)
            && !prior_refusal.is_some_and(|prior| {
                prior.binding == record.binding && prior.refusal == record.refusal
            })
        {
            Some(insert_daemon_event(
                &tx,
                record.checked_at_ms,
                "x.user.notify",
                "daemon",
                None,
                None,
                json!({
                    "title": "Task route qualification refused",
                    "message": format!("Task {task_id} needs route {}, but {}. Correct the selected route and use routes qualify. Claim can retry when qualification succeeds.", request.route_id, refusal.description()),
                    "task_id": task_id,
                    "route_id": request.route_id,
                    "refusal": refusal,
                    "version": record.binding.version,
                }),
            )?)
        } else {
            None
        };
        commit_transaction(tx, &self.write_faulted)?;
        Ok((record, event))
    }

    pub fn routes_definition(&self) -> Result<RoutesGetResponse> {
        self.ensure_committed_reads()?;
        routes(&self.connection)
    }

    pub fn extension_config(&self) -> Result<ConfigGetResponse> {
        self.ensure_committed_reads()?;
        let (config_rev, definition) = head(&self.connection, CONFIG)?;
        Ok(ConfigGetResponse {
            config_rev,
            definition: definition.unwrap_or_default(),
        })
    }

    pub fn edit_extension_config(
        &mut self,
        request: &ConfigEditRequest,
        now: i64,
    ) -> Result<ConfigGetResponse> {
        let config_rev = self.edit_definition(
            CONFIG,
            &request.id,
            request.expected_rev,
            &request.definition,
            now,
            |_, _, definition| definition.validate(),
        )?;
        Ok(ConfigGetResponse {
            config_rev,
            definition: request.definition.clone(),
        })
    }

    pub fn workflow_definition(&self) -> Result<WorkflowGetResponse> {
        self.ensure_committed_reads()?;
        let (workflow_rev, definition) = workflow_head(&self.connection)?;
        Ok(WorkflowGetResponse {
            workflow_rev,
            definition,
        })
    }

    pub fn current_workflow_policy(&self) -> Result<AcceptedWorkflowPolicy> {
        let WorkflowGetResponse {
            workflow_rev,
            definition,
        } = self.workflow_definition()?;
        let definition = definition.ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "no accepted workflow; Owner can use workflow.edit",
            )
        })?;
        Ok(AcceptedWorkflowPolicy {
            workflow_rev,
            review: definition.review,
        })
    }

    pub fn triggers_definition(&self) -> Result<TriggersGetResponse> {
        self.ensure_committed_reads()?;
        let (triggers_rev, definition) = head(&self.connection, TRIGGERS)?;
        Ok(TriggersGetResponse {
            triggers_rev,
            definition,
            checkpoints: trigger_checkpoints::read(&self.connection)?,
        })
    }

    pub fn trigger_definition_at(&self, trigger_id: &str, rev: i64) -> Result<TriggerDefinition> {
        self.ensure_committed_reads()?;
        let definition: TriggersDefinition = at_revision(&self.connection, TRIGGERS, rev)?;
        definition
            .triggers
            .into_iter()
            .find(|trigger| trigger.id == trigger_id)
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "firing definition is missing"))
    }

    pub fn edit_routes(
        &mut self,
        request: &RoutesEditRequest,
        now: i64,
    ) -> Result<Change<RoutesGetResponse>> {
        let mut events = Vec::new();
        let rev = self.edit_definition(
            ROUTES,
            &request.id,
            request.expected_rev,
            &request.definition,
            now,
            |tx, revision, definition| {
                definition.validate()?;
                if definition
                    .route
                    .iter()
                    .any(|route| route.legacy_profile.is_some())
                {
                    let previous = routes(tx)?.definition;
                    definition.require_retained_profile_routes(previous.as_ref())?;
                }
                if revision == 1 {
                    capacity::migrate_account_bindings_tx(tx, definition)?;
                    provider_holds::migrate_route_holds_tx(tx, revision, definition)?;
                }
                events =
                    provider_holds::release_removed_route_holds_tx(tx, revision, definition, now)?;
                Ok(())
            },
        )?;
        let definition = at_revision(&self.connection, ROUTES, rev)?;
        Ok(Change {
            value: RoutesGetResponse {
                routes_rev: rev,
                definition: Some(definition),
            },
            events,
        })
    }

    pub fn edit_workflow(
        &mut self,
        request: &WorkflowEditRequest,
        now: i64,
    ) -> Result<WorkflowGetResponse> {
        let rev = self.edit_definition(
            WORKFLOW,
            &request.id,
            request.expected_rev,
            &request.definition,
            now,
            |_, _, definition| definition.validate(),
        )?;
        let definition = at_revision(&self.connection, WORKFLOW, rev)?;
        Ok(WorkflowGetResponse {
            workflow_rev: rev,
            definition: Some(definition),
        })
    }

    pub fn edit_triggers(
        &mut self,
        request: &TriggersEditRequest,
        now: i64,
    ) -> Result<TriggersEditResponse> {
        request.validate()?;
        let rev = self.edit_definition(
            TRIGGERS,
            &request.id,
            request.expected_rev,
            &request.definition,
            now,
            |tx, rev, definition| trigger_checkpoints::accept_revision_tx(tx, rev, definition, now),
        )?;
        Ok(TriggersEditResponse {
            triggers_rev: rev,
            definition: request.definition.clone(),
        })
    }

    fn edit_definition<T: Serialize>(
        &mut self,
        kind: &str,
        id: &str,
        expected_rev: i64,
        definition: &T,
        now: i64,
        validate: impl FnOnce(&Transaction<'_>, i64, &T) -> Result<()>,
    ) -> Result<i64> {
        self.ensure_writer_healthy()?;
        let method = format!("{kind}.edit");
        let digest = canonical::digest(&json!([expected_rev, definition]))?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if command_binding(&tx, id)?.is_some() {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "definition edit id is already bound to a command",
            ));
        }
        if let Some((principal, prior_method, prior_digest, revision)) = write_binding(&tx, id)? {
            if principal != "owner" || prior_method != method || prior_digest != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "definition edit id is bound to another mutation",
                ));
            }
            return parse_definition(&revision);
        }
        validate_external_call_id(&tx, id, now)?;
        let current = revision(&tx, kind)?;
        if expected_rev != current {
            return Err(Error::new(
                ErrorCode::Conflict,
                format!(
                    "{kind} revision is {current}; read the accepted definition and edit that revision"
                ),
            ));
        }
        let next = next_revision(current)?;
        validate(&tx, next, definition)?;
        insert_definition(&tx, kind, next, definition)?;
        insert_write_tx(&tx, id, "owner", &method, &digest, &next.to_string(), now)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(next)
    }

    pub fn bootstrap_definitions(
        &mut self,
        workflow: Option<&WorkflowDefinition>,
        routes: Option<SettingsRouteUpdate>,
        seed_retained_routes: bool,
        config: Option<&ExtensionConfig>,
    ) -> Result<()> {
        if workflow.is_none() && routes.is_none() && config.is_none() {
            return Ok(());
        }
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if let Some(workflow) = workflow
            && revision(&tx, WORKFLOW)? == 0
        {
            workflow.validate()?;
            insert_definition(&tx, WORKFLOW, 1, workflow)?;
        }
        if let Some(config) = config
            && revision(&tx, CONFIG)? == 0
        {
            config.validate()?;
            insert_definition(&tx, CONFIG, 1, config)?;
        }
        if let Some(update) = routes {
            let mut routes = update.definition;
            if update.expected_rev != 0 {
                routes.validate()?;
                accept_profile_routes_tx(&tx, update.expected_rev, &routes)?;
            } else if revision(&tx, ROUTES)? == 0 {
                if seed_retained_routes {
                    seed_retained_profiles(&tx, &mut routes)?;
                } else {
                    routes.require_retained_profile_routes(None)?;
                }
                routes.validate()?;
                capacity::migrate_account_bindings_tx(&tx, &routes)?;
                provider_holds::migrate_route_holds_tx(&tx, 1, &routes)?;
                insert_definition(&tx, ROUTES, 1, &routes)?;
            }
        }
        commit_transaction(tx, &self.write_faulted)
    }
}

fn selected_route(conn: &Connection, route_id: &str) -> Result<RouteDefinition> {
    routes(conn)?
        .definition
        .and_then(|definition| {
            definition
                .route
                .into_iter()
                .find(|route| route.id == route_id)
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                "route is not in the accepted definition",
            )
        })
}

pub(super) fn check_route_qualification(
    conn: &Connection,
    binding: &RouteQualificationBinding,
) -> Result<RouteQualificationStatus> {
    qualification_status(conn, binding, None)
}

fn qualification_status(
    conn: &Connection,
    binding: &RouteQualificationBinding,
    retained_profile_rev: Option<&str>,
) -> Result<RouteQualificationStatus> {
    let target = &binding.target;
    match selected_route(conn, &target.route_id) {
        Ok(route) if target.matches_route(&route) => {}
        Ok(_) => return Ok(RouteQualificationStatus::Stale),
        Err(error) if error.code == ErrorCode::NotFound => {
            return Ok(RouteQualificationStatus::Stale);
        }
        Err(error) => return Err(error),
    }
    Ok(
        qualification_for_profile(conn, &target.route_id, retained_profile_rev)?
            .map_or(RouteQualificationStatus::Stale, |record| {
                record.status_for(binding)
            }),
    )
}

/// Build the Agent profile snapshot that will be committed by a qualified
/// executable-refresh Resume. The route identity remains frozen; only the
/// executable fields and the derived process-profile revision advance.
pub(super) fn refreshed_resume_profile_snapshot(
    conn: &Connection,
    agent: &Agent,
    qualification: &RouteQualificationBinding,
) -> Result<serde_json::Value> {
    let target = &qualification.target;
    let route = selected_route(conn, &target.route_id)?;
    if !target.matches_route(&route)
        || route.qualification_profile() != agent.profile
        || target.harness != agent.harness
        || target.process_profile_id != agent.profile
        || target
            .process_profile_rev
            .as_deref()
            .is_none_or(str::is_empty)
    {
        return Err(Error::new(
            ErrorCode::Conflict,
            "qualified executable does not match the Agent's retained route",
        ));
    }
    if check_route_qualification(conn, qualification)? != RouteQualificationStatus::Qualified {
        return Err(Error::new(
            ErrorCode::Conflict,
            "the latest route qualification is no longer current and successful",
        ));
    }
    let executable = target.executable.as_ref().ok_or_else(|| {
        Error::new(
            ErrorCode::Conflict,
            "route qualification has no executable identity",
        )
    })?;
    let version = qualification
        .version
        .as_deref()
        .filter(|version| !version.is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Conflict,
                "route qualification has no observed version",
            )
        })?;
    let mut snapshot = agent.profile_snapshot.clone();
    let object = snapshot.as_object_mut().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "Agent profile snapshot is not an object",
        )
    })?;
    let (routes_rev, routes) = require_routing_policy(conn)?;
    let mut accepted = resolve_route(conn, routes_rev, &routes, agent)?;
    let effective_model = if route.legacy_profile.is_some() {
        profile_model(&agent.profile_snapshot).unwrap_or(NATIVE_DEFAULT_ROUTE_MODEL)
    } else {
        route.model.as_str()
    };
    if frozen_binding(agent)?.is_some_and(|original| original.route_id != accepted.route_id)
        || accepted.route_id != target.route_id
        || accepted.harness != target.harness
        || accepted.model != effective_model
        || accepted.account_id != target.account_id
        || accepted.process_profile_id != target.process_profile_id
    {
        return Err(Error::new(
            ErrorCode::Conflict,
            "qualified route does not match the Agent's frozen route identity",
        ));
    }
    object.insert(
        "cmd".to_owned(),
        serde_json::Value::String(executable.path.clone()),
    );
    object.insert(
        "cmd_version".to_owned(),
        serde_json::Value::String(version.to_owned()),
    );
    let previous = accepted.process_profile_rev.clone();
    accepted.process_profile_rev = core::api::process_profile_revision(&snapshot, Some(&previous))?;
    snapshot[AcceptedRouteBinding::SNAPSHOT_FIELD] =
        serde_json::to_value(accepted).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "accepted route binding could not be encoded",
            )
        })?;
    Ok(snapshot)
}

pub(super) fn check_task_route_qualification(
    conn: &Connection,
    binding: &RouteQualificationBinding,
) -> Result<RouteQualificationStatus> {
    check_task_start_qualification(conn, binding, None)
}

pub(super) fn check_task_start_qualification(
    conn: &Connection,
    binding: &RouteQualificationBinding,
    retained_profile_rev: Option<&str>,
) -> Result<RouteQualificationStatus> {
    let status = qualification_status(conn, binding, retained_profile_rev)?;
    if status == RouteQualificationStatus::Qualified
        && !binding
            .target
            .credential_selector
            .as_ref()
            .is_some_and(|selector| selector.applicable)
    {
        return Ok(RouteQualificationStatus::Refused);
    }
    Ok(status)
}

fn qualification_changed() -> Error {
    Error::new(
        ErrorCode::Conflict,
        "route qualification inputs changed; qualify the current route with a new id",
    )
}

fn qualification_json(value: &impl Serialize) -> Result<String> {
    serde_json::to_string(value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "route qualification could not be encoded",
        )
    })
}

fn qualification_request_digest(
    request: &RouteQualifyRequest,
    task_id: Option<&str>,
) -> Result<Vec<u8>> {
    canonical::digest(&json!([request.route_id, task_id]))
}

fn qualification_request(
    conn: &Connection,
    request: &RouteQualifyRequest,
    task_id: Option<&str>,
) -> Result<Option<(String, Option<RouteQualification>)>> {
    let conflict = || {
        Error::new(
            ErrorCode::IdConflict,
            "qualification id is bound to another mutation",
        )
    };
    let prior = conn.query_row(
        "SELECT route_id, task_id, target, result FROM route_qualifications WHERE request_id = ?1",
        [&request.id],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, String>(2)?, row.get::<_, Option<String>>(3)?)),
    ).optional().map_err(sql_error!())?;
    if let Some((route_id, task, target, result)) = prior {
        if route_id != request.route_id || task.as_deref() != task_id {
            return Err(conflict());
        }
        return Ok(Some((
            target,
            result.as_deref().map(parse_definition).transpose()?,
        )));
    }
    if command_binding(conn, &request.id)?.is_some() || write_binding(conn, &request.id)?.is_some()
    {
        return Err(conflict());
    }
    Ok(None)
}

pub(super) fn latest_qualification(
    conn: &Connection,
    route_id: &str,
) -> Result<Option<RouteQualification>> {
    qualification_for_profile(conn, route_id, None)
}

/// Pin the profile once alongside the settled doctor's private inputs. Pending
/// targets retain their exact replay encoding. The public result never changes.
pub(super) fn retain_task_profile(
    tx: &Transaction<'_>,
    route: &AcceptedRouteBinding,
    profile: &Value,
) -> Result<()> {
    let revision = core::api::process_profile_revision(profile, Some(&route.process_profile_rev))?;
    if !profile.is_object() || revision != route.process_profile_rev {
        return Err(qualification_changed());
    }
    tx.execute(
        "UPDATE route_qualifications SET target=json_insert(target,'$.launch_profile',json(?3))
         WHERE rowid=(SELECT rowid FROM route_qualifications
             WHERE route_id=?1 AND result IS NOT NULL AND json_extract(target,'$.process_profile_rev')=?2
             ORDER BY rowid DESC LIMIT 1) AND json_type(target,'$.launch_profile') IS NULL",
        params![route.route_id, route.process_profile_rev, qualification_json(profile)?],
    ).map_err(sql_error!())?;
    Ok(())
}

// Only settled resumes can use a previous profile revision. Take its newest
// result, including refusals, so a later failure cannot revive an older success.
fn qualification_for_profile(
    conn: &Connection,
    route_id: &str,
    retained_profile_rev: Option<&str>,
) -> Result<Option<RouteQualification>> {
    conn.query_row(
        "SELECT result FROM route_qualifications WHERE route_id = ?1 AND result IS NOT NULL
         AND (?2 IS NULL OR json_extract(target,'$.process_profile_rev') = ?2)
         ORDER BY rowid DESC LIMIT 1",
        params![route_id, retained_profile_rev],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sql_error!())?
    .as_deref()
    .map(parse_definition)
    .transpose()
}

fn last_task_qualification(
    conn: &Connection,
    route_id: &str,
    task_id: &str,
) -> Result<Option<RouteQualification>> {
    conn.query_row(
        "SELECT result FROM route_qualifications
         WHERE route_id = ?1 AND task_id = ?2 AND result IS NOT NULL ORDER BY rowid DESC LIMIT 1",
        params![route_id, task_id],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sql_error!())?
    .as_deref()
    .map(parse_definition)
    .transpose()
}

fn seed_retained_profiles(tx: &Transaction<'_>, routes: &mut RoutesDefinition) -> Result<()> {
    let mut statement = tx
        .prepare(
            "SELECT profile, harness, profile_snapshot FROM agents WHERE observe_only = 0
         AND (capacity_generation IS NOT NULL OR (archived = 0 AND native_ref IS NOT NULL))
         ORDER BY updated_at DESC, id DESC",
        )
        .map_err(sql_error!())?;
    let agents = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(sql_error!())?;
    for agent in agents {
        let (profile, harness, snapshot) = agent.map_err(sql_error!())?;
        if !core::api::is_supported_harness(&harness) {
            continue;
        }
        let snapshot = decode_json(&snapshot)?;
        let account = snapshot["account"].as_str();
        let scope = match account {
            Some(account) => format!("account:{account}"),
            None => format!("profile:{profile}"),
        };
        let max_live = snapshot["capacity_scopes"].as_array().and_then(|scopes| {
            scopes
                .iter()
                .find(|bound| bound["scope"].as_str() == Some(scope.as_str()))
                .and_then(|bound| bound["max_live"].as_u64())
        });
        routes.seed_profile_route(
            &profile,
            &harness,
            profile_model(&snapshot),
            account,
            max_live,
        );
    }
    Ok(())
}

fn next_revision(current: i64) -> Result<i64> {
    current
        .checked_add(1)
        .ok_or_else(|| Error::new(ErrorCode::BadState, "definition revision overflow"))
}

fn insert_definition(
    tx: &Transaction<'_>,
    kind: &str,
    revision: i64,
    definition: &impl Serialize,
) -> Result<()> {
    let encoded = serde_json::to_string(definition)
        .map_err(|_| Error::new(ErrorCode::Invalid, "definition could not be serialized"))?;
    // Codec-1 rows decode straight into definition structs: a stored string
    // or other scalar would fence the kind, so fail the write, not later
    // reads. Codec-0 rows keep their legacy encodings for decode_accepted.
    // The insert trigger is the backstop for out-of-band writes; this names
    // the writer-side fault.
    if !is_json_object(&encoded) {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!("accepted {kind} revision {revision} must serialize to a JSON object"),
        ));
    }
    tx.execute(
        "INSERT INTO accepted_definitions(kind, revision, definition, codec_version)
         VALUES (?1, ?2, ?3, ?4)",
        params![kind, revision, encoded, DEFINITION_CODEC],
    )
    .map_err(sql_error!())?;
    Ok(())
}

fn is_json_object(encoded: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(encoded).is_ok_and(|value| value.is_object())
}

pub(super) fn accept_profile_routes_tx(
    tx: &Transaction<'_>,
    expected_rev: i64,
    definition: &RoutesDefinition,
) -> Result<()> {
    let current = revision(tx, ROUTES)?;
    if current != expected_rev {
        return Err(Error::new(
            ErrorCode::Conflict,
            "accepted routes changed during profile publication",
        ));
    }
    insert_definition(tx, ROUTES, next_revision(current)?, definition)
}

pub(super) fn routes_revision(conn: &Connection) -> Result<i64> {
    revision(conn, ROUTES)
}

fn revision(conn: &Connection, kind: &str) -> Result<i64> {
    conn.query_row(
        "SELECT COALESCE(MAX(revision), 0) FROM accepted_definitions WHERE kind = ?1",
        [kind],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

fn head<T: DeserializeOwned>(conn: &Connection, kind: &str) -> Result<(i64, Option<T>)> {
    let row: Option<(i64, String, i64)> = conn
        .query_row(
            "SELECT revision, definition, codec_version FROM accepted_definitions
         WHERE kind = ?1 ORDER BY revision DESC LIMIT 1",
            [kind],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    match row {
        Some((rev, raw, codec)) => Ok((rev, Some(decode_accepted(kind, rev, codec, &raw)?))),
        None => Ok((0, None)),
    }
}

pub(super) fn workflow_head(conn: &Connection) -> Result<(i64, Option<WorkflowDefinition>)> {
    head(conn, WORKFLOW)
}

fn at_revision<T: DeserializeOwned>(conn: &Connection, kind: &str, rev: i64) -> Result<T> {
    definition_at_revision(conn, kind, rev)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "accepted definition revision is missing",
        )
    })
}

pub(super) fn workflow_at_revision(
    conn: &Connection,
    rev: i64,
) -> Result<Option<WorkflowDefinition>> {
    definition_at_revision(conn, WORKFLOW, rev)
}

pub(super) fn route_at_binding(
    conn: &Connection,
    binding: &AcceptedRouteBinding,
) -> Result<Option<RouteDefinition>> {
    let definition: Option<RoutesDefinition> =
        definition_at_revision(conn, ROUTES, binding.routes_rev)?;
    Ok(definition.and_then(|routes| {
        routes
            .route
            .into_iter()
            .find(|route| route.id == binding.route_id)
    }))
}

pub(super) fn triggers_at_revision(
    conn: &Connection,
    rev: i64,
) -> Result<Option<TriggersDefinition>> {
    definition_at_revision(conn, TRIGGERS, rev)
}

pub(super) fn triggers_revision(conn: &Connection) -> Result<i64> {
    revision(conn, TRIGGERS)
}

fn definition_at_revision<T: DeserializeOwned>(
    conn: &Connection,
    kind: &str,
    rev: i64,
) -> Result<Option<T>> {
    let row: Option<(String, i64)> = conn
        .query_row(
            "SELECT definition, codec_version FROM accepted_definitions WHERE kind = ?1 AND revision = ?2",
            params![kind, rev],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    row.map(|(raw, codec)| decode_accepted(kind, rev, codec, &raw))
        .transpose()
}

const DEFINITION_CODEC: i64 = 1;
const DEFINITION_DECODE_LOCATION: &str = "store.definition.decode";

/// Decode failures are scoped to one accepted revision, including future codecs.
pub fn is_definition_decode_failure(error: &Error) -> bool {
    error.failure_where.as_deref() == Some(DEFINITION_DECODE_LOCATION)
}

fn decode_accepted<T: DeserializeOwned>(kind: &str, rev: i64, codec: i64, raw: &str) -> Result<T> {
    let decoded = match codec {
        DEFINITION_CODEC if kind != TRIGGERS => serde_json::from_str(raw).ok(),
        0 | DEFINITION_CODEC => serde_json::from_str(raw)
            .ok()
            .or_else(|| serde_json::from_value(legacy_definition(kind, raw)?).ok()),
        _ => None,
    };
    decoded.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            format!("Accepted {kind} revision {rev} (codec {codec}) could not be decoded. Owner can publish a compatible definition with {kind}.edit using expected_rev {rev}. For a pinned revision, use a release that supports that revision."),
        )
        .with_where(DEFINITION_DECODE_LOCATION)
    })
}

fn unwrap_legacy_json(value: &mut Value) -> Option<()> {
    if let Value::String(text) = value {
        *value = serde_json::from_str(text).ok()?;
    }
    Some(())
}

// Historical storage encoded route objects and, in some releases, whole
// definitions as JSON strings. Only known retired fields are removed. Unknown
// policy fields must never be silently ignored by a release that cannot apply them.
fn legacy_definition(kind: &str, raw: &str) -> Option<Value> {
    let mut value = serde_json::from_str(raw).ok()?;
    unwrap_legacy_json(&mut value)?;
    let object = value.as_object_mut()?;
    if kind == TRIGGERS {
        // Accepted revisions can still be pinned by a firing. Keep new edits strict.
        for trigger in object.get_mut("trigger")?.as_array_mut()? {
            if let Some(folder) = trigger.get_mut("folder") {
                folder.as_object_mut()?.remove("max_busy");
            }
        }
    } else if kind == ROUTES
        && let Some(routes) = object.get_mut("route")
    {
        unwrap_legacy_json(routes)?;
        for route in routes.as_array_mut()? {
            unwrap_legacy_json(route)?;
            route.as_object_mut()?.remove("turn_max_min");
        }
    } else if kind == WORKFLOW
        && let Some(limits) = object.get_mut("limits")
    {
        let limits = limits.as_object_mut()?;
        limits.remove("turn_max_min");
        limits.remove("tool_max_min");
    }
    Some(value)
}

fn parse_definition<T: DeserializeOwned>(encoded: &str) -> Result<T> {
    serde_json::from_str(encoded).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "accepted definition could not be decoded",
        )
    })
}

pub(super) fn routes(conn: &Connection) -> Result<RoutesGetResponse> {
    let (routes_rev, definition) = head(conn, ROUTES)?;
    Ok(RoutesGetResponse {
        routes_rev,
        definition,
    })
}

pub(super) fn require_routing_policy(conn: &Connection) -> Result<(i64, RoutesDefinition)> {
    let accepted = routes(conn)?;
    if revision(conn, WORKFLOW)? == 0 {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "no accepted workflow; Owner can use workflow.edit",
        ));
    }
    let routes = accepted.definition.ok_or_else(|| {
        Error::new(
            ErrorCode::ProfileError,
            "no accepted routes; Owner can use routes.edit",
        )
    })?;
    Ok((accepted.routes_rev, routes))
}

pub(super) fn resolve_current_route(
    conn: &Connection,
    agent: &Agent,
) -> Result<AcceptedRouteBinding> {
    let (rev, routes) = require_routing_policy(conn)?;
    resolve_route(conn, rev, &routes, agent)
}

/// An equivalent current route can authorize a start while the original
/// binding still identifies the retained session and its provider restrictions.
pub(super) fn current_agent_route_alias(
    conn: &Connection,
    agent: &Agent,
    original: &AcceptedRouteBinding,
) -> Result<Option<AcceptedRouteBinding>> {
    if revision(conn, ROUTES)? == original.routes_rev {
        return Ok(None);
    }
    let accepted = routes(conn)?;
    let Some(routes) = accepted.definition else {
        return Ok(None);
    };
    if routes
        .route
        .iter()
        .any(|route| route.id == original.route_id)
    {
        return Ok(None);
    }
    match resolve_route(conn, accepted.routes_rev, &routes, agent) {
        Ok(current) => Ok(Some(current)),
        Err(error) if matches!(error.code, ErrorCode::ProfileError | ErrorCode::Conflict) => {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub(super) fn legacy_account(routes: &RoutesDefinition, harness: &str, legacy: &str) -> String {
    routes
        .legacy_account
        .iter()
        .find(|entry| entry.harness == harness && entry.legacy_account == legacy)
        .map(|entry| entry.account.clone())
        .unwrap_or_else(|| default_legacy_account_id(harness, legacy))
}

pub(super) fn frozen_binding(agent: &Agent) -> Result<Option<AcceptedRouteBinding>> {
    agent
        .profile_snapshot
        .get(AcceptedRouteBinding::SNAPSHOT_FIELD)
        .map(|value| {
            serde_json::from_value(value.clone()).map_err(|_| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "Agent has an unreadable accepted route binding",
                )
            })
        })
        .transpose()
}

fn profile_model(snapshot: &Value) -> Option<&str> {
    snapshot["model"]
        .as_str()
        .or_else(|| snapshot["daemon_model"].as_str())
}

pub(super) fn resolve_route(
    conn: &Connection,
    routes_rev: i64,
    routes: &RoutesDefinition,
    agent: &Agent,
) -> Result<AcceptedRouteBinding> {
    let model = profile_model(&agent.profile_snapshot);
    // Authority changes have their own admission checks. The automatic probe
    // uses narrower authority while keeping the same executable and route.
    let frozen = frozen_binding(agent)?;
    let process_profile_rev = core::api::process_profile_revision(
        &agent.profile_snapshot,
        frozen
            .as_ref()
            .map(|binding| binding.process_profile_rev.as_str()),
    )?;
    let bind = |route: &RouteDefinition| AcceptedRouteBinding {
        route_id: route.id.clone(),
        routes_rev,
        harness: route.harness.clone(),
        verified_version: route.verified_version.clone(),
        model: if route.legacy_profile.is_some() {
            model.unwrap_or(NATIVE_DEFAULT_ROUTE_MODEL).to_owned()
        } else {
            route.model.clone()
        },
        account_id: route.account.clone(),
        process_profile_id: agent.profile.clone(),
        process_profile_rev: process_profile_rev.clone(),
    };
    if let Some(original) = frozen {
        if let Some(route) = routes
            .route
            .iter()
            .find(|route| route.id == original.route_id)
        {
            // An isolated provider probe can carry the qualified Task route
            // identity. Ordinary Agent bindings use their own profile digest.
            if agent.is_automatic_provider_probe()
                && original.harness == agent.harness
                && original.process_profile_id == agent.profile
                && model == Some(original.model.as_str())
                && let Some(record) = latest_qualification(conn, &route.id)?
                && record.refusal.is_none()
                && record.binding.target.matches_route(route)
                && record.binding.accepted_route(original.routes_rev).as_ref() == Some(&original)
            {
                return Ok(original);
            }
            if original.scope()? != bind(route).scope()? {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "accepted route changed since this Agent was bound; restore its compatible route with routes.edit or launch a new Agent",
                ));
            }
            return Ok(original);
        }
        let mut compatible = routes
            .route
            .iter()
            .filter(|route| match route.legacy_profile.as_deref() {
                Some(profile) => profile == agent.profile,
                None => model.is_some(),
            })
            .map(bind)
            .filter(|candidate| {
                candidate.harness == original.harness
                    && candidate.verified_version == original.verified_version
                    && candidate.model == original.model
                    && candidate.account_id == original.account_id
                    && candidate.process_profile_id == original.process_profile_id
                    && candidate.process_profile_rev == original.process_profile_rev
            });
        if let Some(current) = compatible.next()
            && compatible.next().is_none()
        {
            return Ok(current);
        }
        return Err(Error::new(
            ErrorCode::ProfileError,
            format!(
                "Agent's frozen route {} is absent and has no unique compatible replacement; Owner can restore the route with routes.edit or launch a new Agent",
                original.route_id
            ),
        ));
    }
    let retained_account = if agent.generation > 0 {
        load_agent_record(conn, parse_agent_id(&agent.id)?)?
            .and_then(|record| record.routing_account)
    } else {
        None
    };
    let legacy = retained_account.or_else(|| {
        agent
            .profile_snapshot
            .get("account")
            .and_then(Value::as_str)
            .map(|legacy| legacy_account(routes, &agent.harness, legacy))
    });
    let legacy_profile_account = legacy
        .clone()
        .unwrap_or_else(|| default_legacy_profile_account_id(&agent.harness, &agent.profile));
    let route_matches = |route: &&core::api::RouteDefinition| {
        route.harness == agent.harness
            && route.legacy_profile.is_none()
            && legacy
                .as_ref()
                .is_none_or(|account| route.account == *account)
    };
    let seeded = routes.route.iter().find(|route| {
        route.legacy_profile.as_deref() == Some(agent.profile.as_str())
            && route.harness == agent.harness
            && route.account == legacy_profile_account
    });
    let find = |id: &str, model: &str| {
        routes
            .route
            .iter()
            .filter(route_matches)
            .find(|route| route.id == id && route.model == model)
    };
    let scoped_route = |model| {
        let id = seeded_profile_route_id(
            &agent.harness,
            &agent.profile,
            &legacy_profile_account,
            model,
        );
        find(&id, model)
    };
    let route = model
        .and_then(|model| find(&agent.profile, model))
        .or(seeded)
        .or_else(|| model.and_then(scoped_route))
        .or_else(|| {
            let model = model?;
            let mut matching = routes.route.iter().filter(route_matches).filter(|route| {
                route.model == model && !core::api::is_scoped_profile_route_id(&route.id)
            });
            let first = matching.next()?;
            matching.next().is_none().then_some(first)
        })
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                format!(
                    "profile {} has no unambiguous accepted route; Owner can use routes.edit",
                    agent.profile
                ),
            )
        })?;
    Ok(bind(route))
}

const PROJECT_OWNER_POLICY_EDIT: &str = "project.owner_policy.edit";

fn owner_decision_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<core::api::ProjectOwnerDecision> {
    Ok(core::api::ProjectOwnerDecision {
        revision: core::api::ProjectOwnerDecisionRevision {
            project: row.get(0)?,
            registration_revision: row.get(1)?,
            decision_id: row.get(2)?,
            rev: row.get(3)?,
            recorded_at_ms: row.get(4)?,
        },
        document: row.get(5)?,
        words: row.get(6)?,
    })
}

impl Store {
    /// Read the grant and the latest revisions in one committed snapshot.
    /// Never fall back to an older registration, including after re-add.
    pub fn current_project_decisions(
        &self,
        principal: &str,
        request: &core::api::ProjectOwnerDecisionsCurrent,
    ) -> Result<core::api::ProjectOwnerDecisionPage> {
        use eliot_core::api::{PROJECT_DECISIONS_PAGE, ProjectOwnerDecisionPage};
        request.validate()?;
        let _snapshot = self.begin_projection()?;
        let (project, registration_revision) = if principal == "owner" {
            let id = request
                .project
                .as_deref()
                .ok_or_else(|| Error::invalid_field("project", "Owner must name a Project"))?;
            let project = self
                .get_project_registration(principal, id)?
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "Project registration was not found")
                })?;
            (project.id, project.revision)
        } else {
            let denied = || {
                Error::new(
                    ErrorCode::NotAllowed,
                    "Current decisions require an active local manager with decision access",
                )
            };
            let assignment =
                project_assignment::local_project_manager_on(&self.connection, principal)?
                    .filter(|a| request.project.as_ref().is_none_or(|id| id == &a.project))
                    .ok_or_else(denied)?;
            (
                assignment.project,
                assignment
                    .decision_registration_revision
                    .ok_or_else(denied)?,
            )
        };
        let mut stmt = self.connection.prepare_cached(
            "SELECT d.project,d.registration_revision,d.decision_id,d.revision,d.recorded_at_ms,d.document,d.words
             FROM project_owner_policy d
             WHERE d.project=?1 AND d.registration_revision=?2 AND d.decision_id>?3
               AND d.revision=(SELECT MAX(p.revision) FROM project_owner_policy p
                   WHERE p.project=d.project AND p.decision_id=d.decision_id)
             ORDER BY d.decision_id LIMIT ?4"
        ).map_err(sql_error!())?;
        let rows = stmt
            .query_map(
                params![
                    project,
                    registration_revision,
                    request.after.as_deref().unwrap_or(""),
                    PROJECT_DECISIONS_PAGE as i64 + 1
                ],
                owner_decision_row,
            )
            .map_err(sql_error!())?;
        let mut decisions = rows
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql_error!())?;
        let next_after = if decisions.len() > PROJECT_DECISIONS_PAGE {
            decisions.pop();
            decisions.last().map(|d| d.revision.decision_id.clone())
        } else {
            None
        };
        Ok(ProjectOwnerDecisionPage {
            project,
            registration_revision,
            decisions,
            next_after,
        })
    }

    /// Read exact historical evidence, not the current effective policy.
    /// The Owner can verify a citation even after deregistration.
    pub fn project_owner_decision_at(
        &self,
        principal: &str,
        project: &str,
        decision_id: &str,
        rev: i64,
    ) -> Result<Option<core::api::ProjectOwnerDecision>> {
        require_project_policy_owner(principal)?;
        core::api::validate_project_decision_id(decision_id)?;
        self.ensure_committed_reads()?;
        self.connection.query_row(
            "SELECT project,registration_revision,decision_id,revision,recorded_at_ms,document,words
             FROM project_owner_policy WHERE project=?1 AND decision_id=?2 AND revision=?3",
            params![project, decision_id, rev],
            owner_decision_row,
        ).optional().map_err(sql_error!())
    }

    /// Retain the Owner's words without publishing them in events or copying
    /// them into the mutation receipt. Manager readback is a separate contract.
    pub fn edit_project_owner_decision(
        &mut self,
        principal: &str,
        request: &core::api::ProjectOwnerDecisionEdit,
        policy: &core::SecretPolicy,
        now: i64,
    ) -> Result<core::api::ProjectOwnerDecisionRevision> {
        require_project_policy_owner(principal)?;
        request.validate()?;
        if [&request.words, &request.document].into_iter()
            .any(|text| policy.contains_text(text) || policy.contains_native_secret(text))
        {
            return Err(Error::new(ErrorCode::SecretInPayload, "Owner decision contains a credential"));
        }
        self.ensure_writer_healthy()?;
        let digest = canonical::digest_serializable(request)?;
        let tx = self.connection.transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if command_binding(&tx, &request.id)?.is_some() {
            return Err(Error::new(ErrorCode::IdConflict, "Owner decision edit id belongs to a command"));
        }
        if let Some((owner, method, previous, receipt)) = write_binding(&tx, &request.id)? {
            if owner != principal || method != PROJECT_OWNER_POLICY_EDIT || previous != digest {
                return Err(Error::new(ErrorCode::IdConflict, "Owner decision edit id is bound to another mutation"));
            }
            return parse_definition(&receipt);
        }
        validate_external_call_id(&tx, &request.id, now)?;
        let registered = projects::project_registration_tx(&tx, &request.project)?
            .is_some_and(|project| project.revision == request.registration_revision);
        if !registered {
            return Err(Error::new(ErrorCode::StaleRevision, "Owner decision requires the current Project registration"));
        }
        let current: Option<(i64, String)> = tx.query_row(
            "SELECT revision,document FROM project_owner_policy WHERE project=?1 AND decision_id=?2
             ORDER BY revision DESC LIMIT 1",
            params![request.project, request.decision_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional().map_err(sql_error!())?;
        let current_rev = current.as_ref().map_or(0, |(rev, _)| *rev);
        if current_rev != request.expected_rev {
            return Err(Error::new(ErrorCode::StaleRevision, "Owner decision revision changed"));
        }
        if current.is_some_and(|(_, document)| document != request.document) {
            return Err(Error::new(ErrorCode::Invalid, "Owner decision document is immutable"));
        }
        let rev = next_revision(current_rev)?;
        tx.execute(
            "INSERT INTO project_owner_policy(project,decision_id,revision,registration_revision,
                 recorded_at_ms,document,words) VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![request.project,request.decision_id,rev,request.registration_revision,now,
                request.document,request.words],
        ).map_err(sql_error!())?;
        let receipt = core::api::ProjectOwnerDecisionRevision {
            project: request.project.clone(), decision_id: request.decision_id.clone(),
            registration_revision: request.registration_revision, rev, recorded_at_ms: now,
        };
        insert_write_tx(&tx, &request.id, principal, PROJECT_OWNER_POLICY_EDIT,
            &digest, &encode_json(&receipt)?, now)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(receipt)
    }
}

fn require_project_policy_owner(principal: &str) -> Result<()> {
    if principal != "owner" {
        return Err(Error::new(ErrorCode::NotAllowed, "Owner decision requires the Owner"));
    }
    Ok(())
}

#[test]
fn owner_decision_preserves_words_and_original_registration_across_changes() {
    use crate::ProjectRegistrationInput;
    use eliot_core::api::ProjectOwnerDecisionEdit;
    crate::store_regression_tests::register_test_harness_metadata();
    let id = || ulid::Ulid::generate().to_string();
    let now = i64::try_from(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()).unwrap();
    let dir = std::env::temp_dir().join(format!("swarm-owner-policy-{}", id()));
    std::fs::create_dir(&dir).unwrap();
    let checkout = dir.to_string_lossy().into_owned();
    let path = dir.join("store.db");
    let mut store = Store::open(&path).unwrap();
    let mut project = ProjectRegistrationInput {
        id: "fixture".into(), checkout: checkout.clone(), repo_common_dir: checkout, git: None,
        profiles: vec!["first".into()], actions: vec!["launch".into()],
    };
    let first_registration = store.upsert_project_registration("owner", &project, now).unwrap().value.0;
    drop(store);
    // Preserve the original pre-233 fixture with a registered Project.
    // Unwind the empty 234 journal as well as its receipt so the migration
    // checker sees a continuous schema prefix.
    let prior = Connection::open(&path).unwrap();
    let journal: String = prior
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name='integration_steps'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let indexes: Vec<String> = prior
        .prepare(
            "SELECT sql FROM sqlite_schema WHERE tbl_name='integration_steps'
           AND type='index' AND sql IS NOT NULL ORDER BY name",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let legacy = journal.replace(",'checkpoint_branch'", "").replace(
        "kind NOT IN ('cleanup','checkpoint_branch')",
        "kind<>'cleanup'",
    );
    assert!(!legacy.contains("checkpoint_branch"));
    prior
        .execute_batch(&format!(
            "DROP TABLE integration_steps;{legacy};{}; DROP TABLE project_owner_policy;
         DELETE FROM schema_migrations WHERE version IN (233,234);",
            indexes.join(";"),
        ))
        .unwrap();
    drop(prior);
    let mut store = Store::open(&path).unwrap();

    let mut edit = ProjectOwnerDecisionEdit {
        id: id(), project: project.id.clone(), registration_revision: first_registration.revision,
        decision_id: id(), expected_rev: 0, document: "docs/swarm/backlog.md".into(),
        words: "  Точная формулировка владельца.\nВторая строка.\n".into(),
    };
    let first_edit = edit.clone();
    let policy = core::SecretPolicy::default();
    assert!(store.edit_project_owner_decision("agent:a1:1", &edit, &policy, now).is_err());
    let mut secret_edit = edit.clone();
    secret_edit.words = "fixture-test-secret-token".into();
    let known_secret = core::SecretPolicy::new(["fixture-test-secret-token"]);
    assert_eq!(store.edit_project_owner_decision("owner", &secret_edit, &known_secret, now).unwrap_err().code,
        ErrorCode::SecretInPayload);
    assert!(write_binding(&store.connection, &secret_edit.id).unwrap().is_none());
    let first = store.edit_project_owner_decision("owner", &edit, &policy, now).unwrap();
    assert_eq!(first.rev, 1);
    assert_eq!(first.recorded_at_ms, now);
    assert!(store.project_owner_decision_at("agent:a1:1", &edit.project, &edit.decision_id, 1).is_err());
    assert!(store.project_owner_decision_at("owner", "fixture:x", &edit.decision_id, 1).unwrap().is_none());

    project.profiles.push("second".into());
    let second_registration = store.upsert_project_registration("owner", &project, now + 1).unwrap().value.0;
    assert!(second_registration.revision > first_registration.revision);
    assert_eq!(store.edit_project_owner_decision("owner", &first_edit, &policy, now + 2).unwrap(), first);
    edit.expected_rev = 1;
    edit.words = "Уточнённое решение".into();
    assert_eq!(store.edit_project_owner_decision("owner", &edit, &policy, now + 2).unwrap_err().code,
        ErrorCode::IdConflict);
    edit.id = id();
    assert_eq!(store.edit_project_owner_decision("owner", &edit, &policy, now + 2).unwrap_err().code,
        ErrorCode::StaleRevision);
    edit.registration_revision = second_registration.revision;
    let second = store.edit_project_owner_decision("owner", &edit, &policy, now + 2).unwrap();
    assert_eq!(second.rev, 2);
    assert_eq!(second.registration_revision, second_registration.revision);

    let current = core::api::ProjectOwnerDecisionsCurrent {
        project: Some(project.id.clone()),
        after: None,
    };
    let page = store.current_project_decisions("owner", &current).unwrap();
    current.validate_response(&page).unwrap();
    assert_eq!(page.decisions.len(), 1);
    assert_eq!(page.decisions[0].revision, second);
    assert_eq!(page.decisions[0].words, edit.words);
    assert!(page.next_after.is_none());

    let first_row = store.project_owner_decision_at("owner", &edit.project, &edit.decision_id, 1)
        .unwrap().unwrap();
    assert_eq!(first_row.revision, first);
    assert_eq!(first_row.words, first_edit.words);
    let kept = write_binding(&store.connection, &first_edit.id).unwrap().unwrap().3;
    assert!(!kept.contains("Точная формулировка"));
    store.remove_project_registrations(&[project.id.clone()]).unwrap();
    let readded = store.upsert_project_registration("owner", &project, now + 3).unwrap().value.0;
    assert!(readded.revision > second_registration.revision);
    edit.id = id();
    edit.expected_rev = 2;
    assert_eq!(store.edit_project_owner_decision("owner", &edit, &policy, now + 4).unwrap_err().code,
        ErrorCode::StaleRevision);
    assert_eq!(store.project_owner_decision_at("owner", &project.id, &second.decision_id, 2)
        .unwrap().unwrap().revision, second);
    let empty = store.current_project_decisions("owner", &current).unwrap();
    assert_eq!(empty.registration_revision, readded.revision);
    assert!(empty.decisions.is_empty());
    edit.registration_revision = readded.revision;
    edit.expected_rev = 0;
    for _ in 0..=core::api::PROJECT_DECISIONS_PAGE {
        edit.id = id();
        edit.decision_id = id();
        store
            .edit_project_owner_decision("owner", &edit, &policy, now + 5)
            .unwrap();
    }
    let page = store.current_project_decisions("owner", &current).unwrap();
    current.validate_response(&page).unwrap();
    assert_eq!(page.decisions.len(), core::api::PROJECT_DECISIONS_PAGE);
    let next = core::api::ProjectOwnerDecisionsCurrent {
        after: page.next_after,
        ..current
    };
    let last = store.current_project_decisions("owner", &next).unwrap();
    next.validate_response(&last).unwrap();
    assert_eq!(last.decisions.len(), 1);
    assert!(last.next_after.is_none());
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}
