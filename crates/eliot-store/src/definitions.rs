//! Accepted configuration and its mutation receipts. Files are bootstrap input.

use super::*;
use eliot_core::AcceptedRouteBinding;
use eliot_core::api::{ConfigEditRequest, ConfigGetResponse, ExtensionConfig};
use eliot_core::api::{
    NATIVE_DEFAULT_ROUTE_MODEL, ReviewDefinition, RouteDefinition, RoutesDefinition,
    RoutesEditRequest, RoutesGetResponse, TriggerDefinition, TriggersDefinition,
    TriggersEditRequest, TriggersEditResponse, TriggersGetResponse, UNVERIFIED_ROUTE_VERSION,
    WorkflowDefinition, WorkflowEditRequest, WorkflowGetResponse, default_legacy_account_id,
    default_legacy_profile_account_id, seeded_profile_route_id,
};
use serde::{Serialize, de::DeserializeOwned};

const ROUTES: &str = "routes";
const WORKFLOW: &str = "workflow";
const TRIGGERS: &str = "triggers";
const CONFIG: &str = "config";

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
        let mut snapshot = self.scheduler_triggers()?;
        snapshot
            .checkpoints
            .retain(|c| c.trigger_id != core::api::REPAIR_TRIGGER);
        Ok(snapshot)
    }

    pub fn scheduler_triggers(&self) -> Result<TriggersGetResponse> {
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
        let events = Vec::new();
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
                }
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
                insert_definition(&tx, ROUTES, 1, &routes)?;
            }
        }
        commit_transaction(tx, &self.write_faulted)
    }
}

pub(super) fn route_current(conn: &Connection, binding: &AcceptedRouteBinding) -> Result<bool> {
    Ok(routes(conn)?.definition.is_some_and(|definition| {
        definition
            .route
            .iter()
            .any(|route| route.matches_binding(binding))
    }))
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
    // The insert trigger rejects non-objects; callers pass object structs.
    tx.execute(
        "INSERT INTO accepted_definitions(kind, revision, definition, codec_version)
         VALUES (?1, ?2, ?3, ?4)",
        params![kind, revision, encoded, DEFINITION_CODEC],
    )
    .map_err(sql_error!())?;
    Ok(())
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
        0 | DEFINITION_CODEC => serde_json::from_str(raw).ok().or_else(|| {
            if kind != TRIGGERS {
                return None;
            }
            // A firing can still pin a folder definition predating removal
            // of max_busy. Keep new edits and all other fields strict.
            let mut value: Value = serde_json::from_str(raw).ok()?;
            for trigger in value.get_mut("trigger")?.as_array_mut()? {
                if let Some(folder) = trigger.get_mut("folder") {
                    folder.as_object_mut()?.remove("max_busy");
                }
            }
            serde_json::from_value(value).ok()
        }),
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
    let mut definition: Option<RoutesDefinition> = definition;
    if let Some(routes) = definition.as_mut() {
        // Routes of a removed harness are not read, and their ids disappear
        // from kept fallbacks so the head still validates.
        routes
            .route
            .retain(|route| core::api::is_supported_harness(&route.harness));
        let kept: Vec<String> = routes.route.iter().map(|route| route.id.clone()).collect();
        for route in &mut routes.route {
            route.fallback.retain(|id| kept.contains(id));
        }
    }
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
        Err(error) if error.code == ErrorCode::ProfileError => Ok(None),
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
    // Authority changes have their own admission checks.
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
        verified_version: UNVERIFIED_ROUTE_VERSION.to_owned(),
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
            // Task profiles are bound before executable discovery fills in cmd.
            if (original.process_profile_rev != process_profile_rev
                && task_attempts::agent_task_scope_on(conn, parse_agent_id(&agent.id)?)?.is_some())
                && original.harness == agent.harness
                && original.process_profile_id == agent.profile
                && model == Some(original.model.as_str())
                && route.matches_binding(&original)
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
    /// Read the grant and the latest revision of each decision by project ID in one committed snapshot.
    /// Registration changes do not hide decisions.
    pub fn current_project_decisions(
        &self,
        principal: &str,
        request: &core::api::ProjectOwnerDecisionsCurrent,
    ) -> Result<core::api::ProjectOwnerDecisionPage> {
        use eliot_core::api::{PROJECT_DECISIONS_PAGE, ProjectOwnerDecisionPage};
        request.validate()?;
        let _snapshot = self.begin_projection()?;
        let project = if principal == "owner" {
            let id = request
                .project
                .as_deref()
                .ok_or_else(|| Error::invalid_field("project", "Owner must name a Project"))?;
            let project = self
                .get_project_registration(principal, id)?
                .ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, "Project registration was not found")
                })?;
            project.id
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
            assignment
                .read_decisions
                .then_some(assignment.project)
                .ok_or_else(denied)?
        };
        let mut stmt = self.connection.prepare_cached(
            "SELECT d.project,d.registration_revision,d.decision_id,d.revision,d.recorded_at_ms,d.document,d.words
             FROM project_owner_policy d
             WHERE d.project=?1 AND d.decision_id>?2
               AND d.revision=(SELECT MAX(p.revision) FROM project_owner_policy p
                   WHERE p.project=d.project AND p.decision_id=d.decision_id)
             ORDER BY d.decision_id LIMIT ?3"
        ).map_err(sql_error!())?;
        let rows = stmt
            .query_map(
                params![
                    project,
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
        if [&request.words, &request.document]
            .into_iter()
            .any(|text| policy.contains_native_secret(text))
        {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Owner decision contains a credential",
            ));
        }
        self.ensure_writer_healthy()?;
        let digest = canonical::digest_serializable(request)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error!())?;
        if command_binding(&tx, &request.id)?.is_some() {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "Owner decision edit id belongs to a command",
            ));
        }
        if let Some((owner, method, previous, receipt)) = write_binding(&tx, &request.id)? {
            if owner != principal || method != PROJECT_OWNER_POLICY_EDIT || previous != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "Owner decision edit id is bound to another mutation",
                ));
            }
            return parse_definition(&receipt);
        }
        validate_external_call_id(&tx, &request.id, now)?;
        let registered = projects::project_registration_tx(&tx, &request.project)?
            .is_some_and(|project| project.revision == request.registration_revision);
        if !registered {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Owner decision requires the current Project registration",
            ));
        }
        let current: Option<(i64, String)> = tx.query_row(
            "SELECT revision,document FROM project_owner_policy WHERE project=?1 AND decision_id=?2
             ORDER BY revision DESC LIMIT 1",
            params![request.project, request.decision_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional().map_err(sql_error!())?;
        let current_rev = current.as_ref().map_or(0, |(rev, _)| *rev);
        if current_rev != request.expected_rev {
            return Err(Error::new(
                ErrorCode::StaleRevision,
                "Owner decision revision changed",
            ));
        }
        if current.is_some_and(|(_, document)| document != request.document) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Owner decision document is immutable",
            ));
        }
        let rev = next_revision(current_rev)?;
        tx.execute(
            "INSERT INTO project_owner_policy(project,decision_id,revision,registration_revision,
                 recorded_at_ms,document,words) VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![
                request.project,
                request.decision_id,
                rev,
                request.registration_revision,
                now,
                request.document,
                request.words
            ],
        )
        .map_err(sql_error!())?;
        let receipt = core::api::ProjectOwnerDecisionRevision {
            project: request.project.clone(),
            decision_id: request.decision_id.clone(),
            registration_revision: request.registration_revision,
            rev,
            recorded_at_ms: now,
        };
        insert_write_tx(
            &tx,
            &request.id,
            principal,
            PROJECT_OWNER_POLICY_EDIT,
            &digest,
            &encode_json(&receipt)?,
            now,
        )?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(receipt)
    }
}

fn require_project_policy_owner(principal: &str) -> Result<()> {
    if principal != "owner" {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "Owner decision requires the Owner",
        ));
    }
    Ok(())
}

#[test]
fn owner_decision_preserves_words_and_original_registration_across_changes() {
    use crate::ProjectRegistrationInput;
    use eliot_core::api::ProjectOwnerDecisionEdit;
    crate::store_regression_tests::register_test_harness_metadata();
    let id = || ulid::Ulid::generate().to_string();
    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let checkout = dir.to_string_lossy().into_owned();
    let path = dir.join("store.db");
    let mut store = Store::open(&path).unwrap();
    let mut project = ProjectRegistrationInput {
        id: "fixture".into(),
        checkout: checkout.clone(),
        repo_common_dir: checkout,
        git: Some(core::api::ProjectGitView {
            publication: Some(core::api::ProjectGitPublicationView {
                remotes: [("origin".into(), "https://example.org/repo.git".into())].into(),
                ..Default::default()
            }),
        }),
        profiles: vec!["first".into()],
        actions: vec!["launch".into()],
        ..Default::default()
    };
    let first_registration = store
        .upsert_project_registration("owner", &project, now)
        .unwrap()
        .value
        .0;
    drop(store);
    let mut store = Store::open(&path).unwrap();

    assert!(
        !store
            .project_in_use(&project.id, &project.checkout)
            .unwrap()
    );
    let mut edit = ProjectOwnerDecisionEdit {
        id: id(),
        project: project.id.clone(),
        registration_revision: first_registration.revision,
        decision_id: id(),
        expected_rev: 0,
        document: "docs/swarm/backlog.md".into(),
        words: "  Точная формулировка владельца.\nВторая строка.\n".into(),
    };
    let first_edit = edit.clone();
    let policy = core::SecretPolicy::default();
    assert!(
        store
            .edit_project_owner_decision("agent:a1:1", &edit, &policy, now)
            .is_err()
    );
    let mut secret_edit = edit.clone();
    secret_edit.words = "fixture-test-secret-token".into();
    let known_secret = core::SecretPolicy::new(["fixture-test-secret-token"]);
    assert_eq!(
        store
            .edit_project_owner_decision("owner", &secret_edit, &known_secret, now)
            .unwrap_err()
            .code,
        ErrorCode::SecretInPayload
    );
    assert!(
        write_binding(&store.connection, &secret_edit.id)
            .unwrap()
            .is_none()
    );
    let first = store
        .edit_project_owner_decision("owner", &edit, &policy, now)
        .unwrap();
    assert_eq!(first.rev, 1);
    assert_eq!(first.recorded_at_ms, now);
    assert!(
        store
            .project_owner_decision_at("agent:a1:1", &edit.project, &edit.decision_id, 1)
            .is_err()
    );
    assert!(
        store
            .project_owner_decision_at("owner", "fixture:x", &edit.decision_id, 1)
            .unwrap()
            .is_none()
    );

    // The first reconciliation populates display settings over the old Git encoding.
    store
        .connection
        .execute(
            "UPDATE projects SET profiles='[ \"first\" ]',
         git=json_set(git,'$.fetch_remotes',json('[]'),'$.credential_helper',NULL)
         WHERE id=?1",
            [&project.id],
        )
        .unwrap();
    project.name = Some("Renamed".into());
    store
        .reconcile_project_registrations("owner", std::slice::from_ref(&project), now)
        .unwrap();
    let renamed = store
        .get_project_registration("owner", &project.id)
        .unwrap()
        .unwrap();
    assert_eq!(renamed.name, project.name);
    let current = core::api::ProjectOwnerDecisionsCurrent {
        project: Some(project.id.clone()),
        after: None,
    };
    let page = store.current_project_decisions("owner", &current).unwrap();
    assert_eq!(page.decisions.len(), 1);
    assert_eq!(page.decisions[0].revision, first);
    let other = ProjectRegistrationInput {
        id: "other".into(),
        checkout: dir.join("other").to_string_lossy().into_owned(),
        repo_common_dir: dir.join("other").to_string_lossy().into_owned(),
        profiles: vec!["first".into()],
        actions: vec!["launch".into()],
        ..Default::default()
    };
    let other_registration = store
        .upsert_project_registration("owner", &other, now)
        .unwrap()
        .value
        .0;
    let other_edit = ProjectOwnerDecisionEdit {
        id: id(),
        project: other.id.clone(),
        registration_revision: other_registration.revision,
        decision_id: id(),
        expected_rev: 0,
        document: "docs/swarm/backlog.md".into(),
        words: "Other project decision".into(),
    };
    store
        .edit_project_owner_decision("owner", &other_edit, &policy, now)
        .unwrap();
    let other_current = core::api::ProjectOwnerDecisionsCurrent {
        project: Some(other.id.clone()),
        after: None,
    };
    let other_page = store
        .current_project_decisions("owner", &other_current)
        .unwrap();
    assert_eq!(other_page.decisions.len(), 1);
    assert_eq!(other_page.decisions[0].revision.project, other.id);
    assert_eq!(
        store
            .current_project_decisions("owner", &current)
            .unwrap()
            .decisions
            .len(),
        1
    );

    project.profiles.push("second".into());
    let second_registration = store
        .upsert_project_registration("owner", &project, now + 1)
        .unwrap()
        .value
        .0;
    assert!(second_registration.revision > first_registration.revision);
    assert_eq!(
        crate::projects::publication_revision(&store.connection, &project.id).unwrap(),
        Some(first_registration.revision)
    );
    assert_eq!(
        store
            .edit_project_owner_decision("owner", &first_edit, &policy, now + 2)
            .unwrap(),
        first
    );
    edit.expected_rev = 1;
    edit.words = "Уточнённое решение".into();
    assert_eq!(
        store
            .edit_project_owner_decision("owner", &edit, &policy, now + 2)
            .unwrap_err()
            .code,
        ErrorCode::IdConflict
    );
    edit.id = id();
    assert_eq!(
        store
            .edit_project_owner_decision("owner", &edit, &policy, now + 2)
            .unwrap_err()
            .code,
        ErrorCode::StaleRevision
    );
    edit.registration_revision = second_registration.revision;
    let second = store
        .edit_project_owner_decision("owner", &edit, &policy, now + 2)
        .unwrap();
    assert_eq!(second.rev, 2);
    assert_eq!(second.registration_revision, second_registration.revision);

    let page = store.current_project_decisions("owner", &current).unwrap();
    current.validate_response(&page).unwrap();
    assert_eq!(page.decisions.len(), 1);
    assert_eq!(page.decisions[0].revision, second);
    assert_eq!(page.decisions[0].words, edit.words);
    assert!(page.next_after.is_none());

    let first_row = store
        .project_owner_decision_at("owner", &edit.project, &edit.decision_id, 1)
        .unwrap()
        .unwrap();
    assert_eq!(first_row.revision, first);
    assert_eq!(first_row.words, first_edit.words);
    let kept = write_binding(&store.connection, &first_edit.id)
        .unwrap()
        .unwrap()
        .3;
    assert!(!kept.contains("Точная формулировка"));
    store
        .remove_project_registrations(&[project.id.clone()])
        .unwrap();
    let readded = store
        .upsert_project_registration("owner", &project, now + 3)
        .unwrap()
        .value
        .0;
    assert!(readded.revision > second_registration.revision);
    edit.id = id();
    edit.expected_rev = 2;
    assert_eq!(
        store
            .edit_project_owner_decision("owner", &edit, &policy, now + 4)
            .unwrap_err()
            .code,
        ErrorCode::StaleRevision
    );
    assert_eq!(
        store
            .project_owner_decision_at("owner", &project.id, &second.decision_id, 2)
            .unwrap()
            .unwrap()
            .revision,
        second
    );
    let readded_page = store.current_project_decisions("owner", &current).unwrap();
    current.validate_response(&readded_page).unwrap();
    assert_eq!(readded_page.decisions.len(), 1);
    assert_eq!(readded_page.decisions[0].revision, second);
    assert_eq!(readded_page.decisions[0].words, edit.words);
    edit.registration_revision = readded.revision;
    edit.expected_rev = 0;
    for _ in 0..core::api::PROJECT_DECISIONS_PAGE {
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
    temp.close().unwrap();
}
