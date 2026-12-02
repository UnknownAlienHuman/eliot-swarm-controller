//! Accepted configuration and its mutation receipts. Files are bootstrap input.

use super::*;
use eliot_core::AcceptedRouteBinding;
use eliot_core::api::{
    BudgetDefinition, NATIVE_DEFAULT_ROUTE_MODEL, ReviewDefinition, RoutesDefinition,
    RoutesEditRequest, RoutesGetResponse, WorkflowDefinition, WorkflowEditRequest,
    WorkflowGetResponse, default_legacy_account_id, default_legacy_profile_account_id,
};
use serde::{Serialize, de::DeserializeOwned};

const ROUTES: &str = "routes";
const WORKFLOW: &str = "workflow";

/// The immutable inputs task.create copies under the Store writer guard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedWorkflowPolicy {
    pub workflow_rev: i64,
    pub budget: BudgetDefinition,
    pub review: ReviewDefinition,
}

impl Store {
    pub fn routes_definition(&self) -> Result<RoutesGetResponse> {
        self.ensure_committed_reads()?;
        routes(&self.connection)
    }

    pub fn workflow_definition(&self) -> Result<WorkflowGetResponse> {
        self.ensure_committed_reads()?;
        let (workflow_rev, definition) = head(&self.connection, WORKFLOW)?;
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
            budget: definition.budget,
            review: definition.review,
        })
    }

    pub fn edit_routes(
        &mut self,
        request: &RoutesEditRequest,
        now: i64,
    ) -> Result<RoutesGetResponse> {
        let rev = self.edit_definition(
            ROUTES,
            &request.id,
            request.expected_rev,
            &request.definition,
            now,
            |tx, revision, definition| {
                definition.validate()?;
                if revision == 1 {
                    capacity::migrate_account_bindings_tx(tx, definition)?;
                    provider_holds::migrate_route_holds_tx(tx, revision, definition)?;
                }
                Ok(())
            },
        )?;
        let definition = at_revision(&self.connection, ROUTES, rev)?;
        Ok(RoutesGetResponse {
            routes_rev: rev,
            definition: Some(definition),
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
            .map_err(sql_error)?;
        if command_binding(&tx, id)?.is_some() {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "definition edit id is already bound to a command",
            ));
        }
        ensure_no_digest_id(
            &tx,
            id,
            "definition edit id is already bound to a completion digest",
        )?;
        if let Some((principal, prior_method, prior_digest, revision)) = write_binding(&tx, id)? {
            if principal != "owner" || prior_method != method || prior_digest != digest {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "definition edit id is bound to another mutation",
                ));
            }
            return parse_definition(&revision);
        }
        validate_id_age(id, now)?;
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
        insert_write_tx(&tx, id, "owner", &method, &digest, &next.to_string(), now)
            .map_err(sql_error)?;
        commit_transaction(tx, &self.write_faulted)?;
        Ok(next)
    }

    pub fn bootstrap_definitions(
        &mut self,
        workflow: Option<&WorkflowDefinition>,
        routes: Option<RoutesDefinition>,
        seed_retained_routes: bool,
    ) -> Result<()> {
        if workflow.is_none() && routes.is_none() {
            return Ok(());
        }
        self.ensure_writer_healthy()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        if let Some(workflow) = workflow
            && revision(&tx, WORKFLOW)? == 0
        {
            workflow.validate()?;
            insert_definition(&tx, WORKFLOW, 1, workflow)?;
        }
        if let Some(mut routes) = routes
            && revision(&tx, ROUTES)? == 0
        {
            if seed_retained_routes {
                seed_retained_profiles(&tx, &mut routes)?;
            }
            routes.validate()?;
            capacity::migrate_account_bindings_tx(&tx, &routes)?;
            provider_holds::migrate_route_holds_tx(&tx, 1, &routes)?;
            insert_definition(&tx, ROUTES, 1, &routes)?;
        }
        commit_transaction(tx, &self.write_faulted)
    }
}

fn seed_retained_profiles(tx: &Transaction<'_>, routes: &mut RoutesDefinition) -> Result<()> {
    let mut statement = tx
        .prepare(
            "SELECT profile, harness, profile_snapshot FROM agents WHERE observe_only = 0
         AND (capacity_generation IS NOT NULL OR (archived = 0 AND native_ref IS NOT NULL))
         ORDER BY updated_at DESC, id DESC",
        )
        .map_err(sql_error)?;
    let agents = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(sql_error)?;
    for agent in agents {
        let (profile, harness, snapshot) = agent.map_err(sql_error)?;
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
        routes.seed_legacy_profile(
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
    tx.execute(
        "INSERT INTO accepted_definitions(kind, revision, definition) VALUES (?1, ?2, ?3)",
        params![kind, revision, encoded],
    )
    .map_err(sql_error)?;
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
    .map_err(sql_error)
}

fn head<T: DeserializeOwned>(conn: &Connection, kind: &str) -> Result<(i64, Option<T>)> {
    let row: Option<(i64, String)> = conn
        .query_row(
            "SELECT revision, definition FROM accepted_definitions
         WHERE kind = ?1 ORDER BY revision DESC LIMIT 1",
            [kind],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error)?;
    match row {
        Some((rev, raw)) => Ok((rev, Some(parse_definition(&raw)?))),
        None => Ok((0, None)),
    }
}

fn at_revision<T: DeserializeOwned>(conn: &Connection, kind: &str, rev: i64) -> Result<T> {
    let raw: String = conn
        .query_row(
            "SELECT definition FROM accepted_definitions WHERE kind = ?1 AND revision = ?2",
            params![kind, rev],
            |row| row.get(0),
        )
        .map_err(sql_error)?;
    parse_definition(&raw)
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

pub(super) fn require_current_route(conn: &Connection, agent: &Agent) -> Result<()> {
    let (rev, routes) = require_routing_policy(conn)?;
    resolve_route(rev, &routes, agent).map(|_| ())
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
    routes_rev: i64,
    routes: &RoutesDefinition,
    agent: &Agent,
) -> Result<AcceptedRouteBinding> {
    let frozen = frozen_binding(agent)?;
    let legacy = agent
        .profile_snapshot
        .get("account")
        .and_then(Value::as_str)
        .map(|legacy| legacy_account(routes, &agent.harness, legacy));
    let model = profile_model(&agent.profile_snapshot);
    let legacy_profile_account = legacy
        .clone()
        .unwrap_or_else(|| default_legacy_profile_account_id(&agent.harness, &agent.profile));
    let route_matches = |route: &&core::api::RouteDefinition| {
        route.harness == agent.harness
            && route.legacy_profile.is_none()
            && model.is_none_or(|model| route.model == model)
            && legacy
                .as_ref()
                .is_none_or(|account| route.account == *account)
    };
    let route = if let Some(binding) = &frozen {
        routes
            .route
            .iter()
            .find(|route| route.id == binding.route_id)
    } else {
        let seeded = routes.route.iter().find(|route| {
            route.legacy_profile.as_deref() == Some(agent.profile.as_str())
                && route.harness == agent.harness
                && route.account == legacy_profile_account
        });
        let named = routes
            .route
            .iter()
            .filter(route_matches)
            .find(|route| route.id == agent.profile);
        named.or(seeded).or_else(|| {
            let mut matching = routes.route.iter().filter(route_matches);
            let first = matching.next()?;
            matching.next().is_none().then_some(first)
        })
    }
    .ok_or_else(|| {
        Error::new(
            ErrorCode::ProfileError,
            format!(
                "profile {} has no unambiguous accepted route; Owner can use routes.edit",
                agent.profile
            ),
        )
    })?;
    // Authority changes have their own admission checks. The automatic probe
    // uses narrower authority while keeping the same executable and route.
    let snapshot = &agent.profile_snapshot;
    let process_profile_rev = canonical::digest(&json!([
        snapshot.get("cmd"),
        snapshot.get("pass_env"),
        snapshot.get("literal_env"),
        snapshot.get("native_route_identity"),
        snapshot.get("route_binding"),
        snapshot.get("setup"),
    ]))?;
    let process_profile_rev = core::api::inference::sha256_hex(&process_profile_rev);
    let current = AcceptedRouteBinding {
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
        process_profile_rev,
    };
    if let Some(original) = frozen {
        if original.scope()? != current.scope()? {
            return Err(Error::new(
                ErrorCode::Conflict,
                "accepted route changed since this Agent was bound",
            ));
        }
        return Ok(original);
    } else if model.is_none() && route.legacy_profile.is_none() {
        return Err(Error::new(
            ErrorCode::ProfileError,
            "accepted route requires an explicit matching profile model",
        ));
    }
    Ok(current)
}
