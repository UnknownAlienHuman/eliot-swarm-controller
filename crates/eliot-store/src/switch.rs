//! Switch orchestration uses only existing command rows and normal launch/handoff admission.
use super::*;
use eliot_core::ErrorCode;
use eliot_core::api::{
    HandoffReason, ORGANIZATION_CHANGED_KIND, OrgRowChange, OrganizationChangedEvent,
    ProjectAssignmentState, ProjectManagerIdentity, ReparentRequest, SwitchAgent, SwitchLaunch,
    SwitchRequest, SwitchResponse,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

mod automatic;
mod recovery;
pub use automatic::{
    AutomaticHandoff, HANDOFF_QUEUED, HANDOFF_SETTLED, HANDOFF_WAITING,
    PROVIDER_CYBER_POLICY_REFUSED,
};
pub(super) use automatic::{
    handoff_resume_refusal, provider_response_restored_event_tx,
    require_untransferred_handoff_lineage,
};
pub(super) use recovery::{
    has_releasable_switch_fence, owner_release_switch_fence_tx, release_rejected_switch_fence_tx,
};

const METHOD: &str = "swarm.switch";
const PROVIDER_FAILURE: &str = "provider_failure";
const PROVIDER_AUTHORITY: &str = "provider_authority";
// Decode historical reservations so the original switch worker can settle them.
const SESSION_GROWTH_AUTHORITY: &str = "session_growth_authority";
const OWNER_AUTOMATION: &str = "owner_automation";
const CONTINUATION: &str = "continuation";
const REQUESTED_BY: &str = "requested_by";
const TARGET_PROJECT: &str = "switch_target_project";
const PROVIDER_ROUTE_WITHHELD: ErrorCode = ErrorCode::ProviderRouteWithheld;

pub(super) fn advance_deleted_successor_chain_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE agent_successors SET successor =
                 (SELECT next.successor FROM agent_successors next
                  WHERE next.agent = agent_successors.successor)
             WHERE successor IN (SELECT id FROM deleted_agents)
               AND agent NOT IN (SELECT id FROM deleted_agents)
               AND EXISTS (SELECT 1 FROM agent_successors next
                           WHERE next.agent = agent_successors.successor)",
        [],
    )
}

pub(super) fn delete_agent_tree_successors_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM agent_successors WHERE agent IN (SELECT id FROM deleted_agents)",
        [],
    )
}

/// Release settled checkout ownership before pruning deletion evidence.
/// A root-keyed legacy fence needs the unique, positively stopped switch
/// proof for the same Agent, generation and working directory.
pub(super) fn release_deleted_checkout_owners_tx(
    tx: &Transaction<'_>,
    agents: &[Agent],
) -> Result<()> {
    let mut release = tx
        .prepare_cached(
            "DELETE FROM switch_checkout_owners
             WHERE checkout_key=?1 AND agent=?2 AND generation=?3 AND switch_command IS NULL",
        )
        .map_err(sql_error!())?;
    for agent in agents {
        if agent.observe_only || !matches!(agent.state, AgentState::Stopped | AgentState::Failed) {
            continue;
        }
        if let Some(workspace) = agent.workspace.as_deref() {
            let key = core::workspace_path_key(workspace);
            let owner = parse_agent_id(&agent.id)?;
            let exact = release
                .execute(params![key.as_ref(), owner, agent.generation])
                .map_err(sql_error!())?;
            if exact == 0
                && let Some(alternate) =
                    proven_legacy_checkout_key_tx(tx, agent, owner, workspace, &key)?
            {
                release
                    .execute(params![alternate, owner, agent.generation])
                    .map_err(sql_error!())?;
            }
        }
    }
    Ok(())
}

fn proven_legacy_checkout_key_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    owner: i64,
    cwd: &str,
    exact_key: &str,
) -> Result<Option<String>> {
    let candidates = tx
        .prepare_cached(
            "SELECT fence.checkout_key, fence.checkout_root, parent.id, stop.id
             FROM switch_checkout_owners fence
             JOIN commands stop ON stop.target=fence.agent AND stop.generation=fence.generation
             JOIN deleted_commands selected_stop ON selected_stop.id=stop.id
             JOIN commands parent ON parent.id=stop.parent_command
             JOIN deleted_commands selected_parent ON selected_parent.id=parent.id
             WHERE fence.agent=?1 AND fence.generation=?2 AND fence.switch_command IS NULL
               AND fence.checkout_key<>?3
               AND stop.verb='stop' AND stop.link_kind='switch' AND stop.ordinal=3 AND stop.state='applied'
               AND parent.method='swarm.switch' AND parent.verb='switch' AND parent.target IS NULL
               AND parent.principal='owner' AND parent.state='rejected'
               AND json_extract(parent.args,'$.from')=?4
               AND json_extract(parent.args,'$.from_generation')=?2
               AND json_extract(parent.args,'$.switch_source_stop_command')=stop.id
               AND json_extract(parent.args,'$.switch_source_checkout')=?5
               AND json_extract(parent.args,'$.switch_source_checkout_root')=fence.checkout_root
               AND json_extract(parent.args,'$.switch_source_checkout_key')=fence.checkout_key
               AND NOT EXISTS (SELECT 1 FROM switch_checkout_owners current
                               WHERE current.checkout_key=?3 OR
                                     (current.agent=?1 AND current.switch_command IS NOT NULL))
               AND NOT EXISTS (SELECT 1 FROM agent_successors successor
                               WHERE successor.agent=?1 AND successor.generation=?2)
             LIMIT 2",
        )
        .map_err(sql_error!())?
        .query_map(params![owner, agent.generation, exact_key, agent.id, cwd], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .map_err(sql_error!())?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())?;
    let [(key, root, parent, stop)] = candidates.as_slice() else {
        return Ok(None);
    };
    if !std::path::Path::new(root).is_absolute()
        || !std::path::Path::new(cwd).is_absolute()
        || core::workspace_path_key(root) != key.as_str()
        || !workspace::managed_path_contains(root, cwd)
        || !capacity::has_owned_exit_and_reader_drain_tx(tx, owner, agent.generation)?
    {
        return Ok(None);
    }
    let retained = match decode_switch(switch_parent(tx, parent)?.args) {
        Ok(retained) => retained,
        Err(_) => return Ok(None),
    };
    match require_switch_source_exit(tx, parent, stop, &retained.request) {
        Ok(()) => Ok(Some(key.clone())),
        Err(error)
            if matches!(
                error.code,
                ErrorCode::SourceIntegrity
                    | ErrorCode::ProcessCustodyUnproven
                    | ErrorCode::NotFound
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub type SwitchLiveCheckout = (String, i64, String, String);

pub struct SwitchReservation<'a> {
    pub owner_process: Option<&'a OwnerProcess>,
    pub source_checkout: Option<(&'a str, &'a str)>,
    pub live_checkouts: &'a [SwitchLiveCheckout],
}

pub struct SwitchLaunchCheckout<'a> {
    pub root: &'a str,
    pub key: &'a str,
    pub live_checkouts: &'a [SwitchLiveCheckout],
    pub source_clean: Option<bool>,
}

/// A resumed source must not race the successor after the switch has stopped it.
pub(super) fn require_no_active_checkout_switch(connection: &Connection, agent: i64) -> Result<()> {
    let active: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM switch_checkout_owners
         WHERE agent = ?1 AND switch_command IS NOT NULL)",
            [agent],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if active {
        return Err(Error::new(
            ErrorCode::Busy,
            "checkout is fenced by an unsettled switch",
        ));
    }
    Ok(())
}

/// Before a same-checkout switch settles, the successor link is not yet
/// committed. Its exact dispatched launch, retained switch and checkout fence
/// together prove the successor may start on the predecessor's managed ref.
pub(super) fn pending_same_checkout_successor(
    connection: &Connection,
    workspace: &str,
    source: i64,
    successor: i64,
    generation: i64,
) -> Result<bool> {
    let key = core::workspace_path_key(workspace);
    connection
        .query_row(
            "SELECT EXISTS(
               SELECT 1 FROM commands launch
               JOIN commands parent ON parent.id = launch.parent_command
               JOIN switch_checkout_owners fence ON fence.switch_command = parent.id
               WHERE launch.target = ?1 AND launch.generation = ?2
                 AND launch.verb = 'launch' AND launch.state = 'dispatched'
                 AND launch.link_kind = 'switch' AND launch.ordinal = 0
                 AND parent.method = 'swarm.switch' AND parent.verb = 'switch'
                 AND parent.state = 'dispatched'
                 AND json_extract(parent.args, '$.from') = ?3
                 AND json_extract(parent.args, '$.from_generation') = fence.generation
                 AND json_extract(parent.args, '$.switch_source_checkout_key') = ?4
                 AND json_extract(parent.args, '$.switch_target_checkout_key') = ?4
                 AND json_extract(parent.outcome, '$.launch_command') = launch.id
                 AND fence.checkout_key = ?4 AND fence.agent = ?5)",
            params![
                successor,
                generation,
                format_agent_id(source),
                key.as_ref(),
                source
            ],
            |row| row.get(0),
        )
        .map_err(sql_error!())
}

/// Refuse a new start while another live Agent owns this checkout. `None` is a
/// new launch; a resume supplies its existing Agent id.
pub(super) fn require_checkout_owner_tx(
    connection: &Connection,
    workspace: Option<&str>,
    agent: Option<i64>,
) -> Result<()> {
    let Some(workspace) = workspace else {
        return Ok(());
    };
    let workspace_key = core::workspace_path_key(workspace);
    let mut statement = connection
        .prepare_cached(
            "SELECT checkout_key, agent FROM switch_checkout_owners
             WHERE switch_command IS NULL",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (checkout_key, owner) = row.map_err(sql_error!())?;
        if Some(owner) == agent || !checkout_contains_workspace(&checkout_key, &workspace_key) {
            continue;
        }
        let Some(owner_agent) = load_agent_by_num(connection, owner)? else {
            continue;
        };
        let owner_is_live = !owner_agent.is_terminal()
            || handoff::session_exit_blocker(connection, &owner_agent)?.is_some();
        if owner_is_live {
            return Err(Error::new(
                ErrorCode::BadState,
                format!(
                    "canonical checkout is owned by Agent {}#{}",
                    owner_agent.id, owner_agent.generation
                ),
            ));
        }
    }
    Ok(())
}

fn checkout_contains_workspace(checkout_key: &str, workspace_key: &str) -> bool {
    if checkout_key == workspace_key {
        return true;
    }
    let checkout_root = checkout_key.trim_end_matches('/');
    if checkout_root.is_empty() {
        return workspace_key.starts_with('/');
    }
    workspace_key
        .strip_prefix(checkout_root)
        .is_some_and(|suffix| suffix.starts_with('/'))
}

pub(super) fn require_checkout_launch_tx(
    tx: &Transaction<'_>,
    id: &str,
    agent: i64,
    workspace: Option<&str>,
) -> Result<()> {
    let parent = switch_launch_parent(tx, id)?;
    if let Some(parent) = &parent {
        require_retained_switch_source_exit(tx, parent)?;
    }
    let Some(workspace) = workspace else {
        return Ok(());
    };
    let key = core::workspace_path_key(workspace);
    let mut statement = tx
        .prepare_cached(
            "SELECT checkout_key, switch_command FROM switch_checkout_owners
         WHERE switch_command IS NOT NULL",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql_error!())?;
    for row in rows {
        let (checkout, switch) = row.map_err(sql_error!())?;
        if parent.as_deref() != Some(&switch) && checkout_contains_workspace(&checkout, &key) {
            return Err(Error::new(
                ErrorCode::Busy,
                "checkout is fenced by an unsettled switch",
            ));
        }
    }
    if parent.is_none() {
        require_checkout_owner_tx(tx, Some(workspace), Some(agent))?;
    }
    Ok(())
}

fn switch_launch_parent(tx: &Connection, id: &str) -> Result<Option<String>> {
    let switch_parent: Option<(Option<String>, Option<String>)> = tx
        .query_row(
            "SELECT c.parent_command, p.state FROM commands c
             LEFT JOIN commands p ON p.id = c.parent_command
             WHERE c.id = ?1 AND c.link_kind = 'switch' AND c.ordinal = 0",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    match switch_parent {
        Some((Some(parent), Some(state))) if state == "dispatched" => Ok(Some(parent)),
        Some(_) => Err(Error::new(
            ErrorCode::BadState,
            "switch launch requires its dispatched parent",
        )),
        None => Ok(None),
    }
}
const SOURCE_STOP_COMMAND: &str = "switch_source_stop_command";
const SOURCE_CHECKOUT: &str = "switch_source_checkout";
const SOURCE_CHECKOUT_ROOT: &str = "switch_source_checkout_root";
const SOURCE_CHECKOUT_KEY: &str = "switch_source_checkout_key";
const TARGET_CHECKOUT_ROOT: &str = "switch_target_checkout_root";
const TARGET_CHECKOUT_KEY: &str = "switch_target_checkout_key";

/// Retained reason of a daemon-initiated continuation.
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub struct SwitchContinuation {
    pub reason: HandoffReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<core::ProviderRestrictionKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_since: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub withheld_fresh_session: bool,
}

#[derive(Clone, Copy)]
pub struct ProviderSwitchFailure {
    pub kind: core::ProviderRestrictionKind,
    pub authority: Option<[u8; 32]>,
}

impl ProviderSwitchFailure {
    pub fn require_authority(self, snapshot: &Value) -> Result<[u8; 32]> {
        let candidate = core::provider_switch_authority(snapshot)?;
        if Some(candidate) == self.authority {
            return Ok(candidate);
        }
        Err(Error::new(
            ErrorCode::NotAllowed,
            "automatic switch authority differs from the original launch",
        ))
    }

    /// A listed failover candidate keeps the source posture with its own
    /// account selectors; the frozen hash still anchors the source itself.
    pub fn require_failover_candidate(self, source: &Value, candidate: &Value) -> Result<()> {
        if core::provider_failover_authority_matches(source, candidate)? {
            return Ok(());
        }
        Err(Error::new(
            ErrorCode::NotAllowed,
            "automatic switch authority differs from the original launch",
        ))
    }
}

pub const PROVIDER_SWITCH_QUEUED: &str = "provider.failover_queued";
pub const PROVIDER_SWITCH_SETTLED: &str = "provider.failover_settled";

pub struct SwitchWork {
    pub request: SwitchRequest,
    pub plan: SwitchResponse,
    pub source_stop_command: Option<String>,
    pub source_checkout: Option<String>,
    pub source_checkout_root: Option<String>,
    pub source_checkout_key: Option<String>,
    pub provider_failure: Option<ProviderSwitchFailure>,
    pub profile_authority: Option<[u8; 32]>,
    pub owner_automation: bool,
    pub continuation: Option<SwitchContinuation>,
    /// The manager principal that requested this switch.
    pub requested_by: Option<String>,
    pub enters_assignment: bool,
}

/// Switch input prepared against the source generation and reserved payload.
pub struct PreparedSwitchBrief {
    pub(super) switch_id: String,
    provider_boundary: Option<i64>,
    pub(super) binding: Option<(String, String)>,
    pub(super) brief: handoff::brief::BuiltBrief,
    pub(super) enters_assignment: bool,
}

struct RetainedSwitch {
    request: SwitchRequest,
    source_stop_command: Option<String>,
    source_checkout: Option<String>,
    source_checkout_root: Option<String>,
    source_checkout_key: Option<String>,
    target_checkout_root: Option<String>,
    target_checkout_key: Option<String>,
    provider_failure: Option<ProviderSwitchFailure>,
    profile_authority: Option<[u8; 32]>,
    owner_automation: bool,
    continuation: Option<SwitchContinuation>,
    requested_by: Option<String>,
    target_project: Option<SwitchProject>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct SwitchProject {
    registration_revision: i64,
    assignment_epoch: i64,
    manager: Option<ProjectManagerIdentity>,
}

fn read_switch_project(
    conn: &Connection,
    project: &str,
) -> Result<(SwitchProject, core::api::ProjectRegistrationView)> {
    project_transfer::require_no_intent(conn, project)?;
    let registration = projects::project_registration_tx(conn, project)?.ok_or_else(|| {
        Error::new(
            ErrorCode::NotFound,
            format!("switch target project {project} was not found"),
        )
    })?;
    let assignment = project_assignment::read_assignment(conn, project)?;
    if assignment.manager.is_some() && assignment.state != ProjectAssignmentState::Active {
        return Err(Error::new(
            ErrorCode::BadState,
            "switch target manager is not active",
        ));
    }
    Ok((
        SwitchProject {
            registration_revision: registration.revision,
            assignment_epoch: assignment.epoch,
            manager: assignment.manager,
        },
        registration,
    ))
}

fn require_switch_project(
    conn: &Connection,
    request: &SwitchRequest,
    expected: Option<&SwitchProject>,
) -> Result<Option<Agent>> {
    let Some(project) = request.launch.project.as_deref() else {
        return Ok(None);
    };
    let (current, _) = read_switch_project(conn, project)?;
    // Pre-upgrade requests can still use a vacant project. They did not
    // authorize a manager binding and cannot acquire one during recovery.
    if expected.map_or(current.manager.is_some(), |binding| *binding != current) {
        return Err(Error::new(
            ErrorCode::StaleAssignment,
            "switch target project or manager changed",
        ));
    }
    match current.manager {
        Some(ProjectManagerIdentity::Local { agent, generation }) => {
            load_agent_by_num(conn, parse_agent_id(&agent)?)?
                .filter(|agent| agent.generation == generation && agent.project == project)
                .map(Some)
                .ok_or_else(|| {
                    Error::new(ErrorCode::StaleAssignment, "switch target manager changed")
                })
        }
        Some(ProjectManagerIdentity::Remote { .. }) => Err(Error::new(
            ErrorCode::Unsupported,
            "switch target manager is remote",
        )),
        None => Ok(None),
    }
}

fn require_assignment_launch_profile(
    registration: &core::api::ProjectRegistrationView,
    profile: Option<&str>,
) -> Result<()> {
    if profile.is_none_or(|profile| !registration.profiles.iter().any(|name| name == profile))
        || !registration.actions.iter().any(|action| action == "launch")
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "continuation into an assigned project requires a project-approved named profile",
        ));
    }
    Ok(())
}

fn malformed_switch() -> Error {
    Error::new(ErrorCode::SourceIntegrity, "switch request malformed")
}

fn take_switch_field<T: DeserializeOwned>(
    args: &mut serde_json::Map<String, Value>,
    field: &str,
) -> Result<Option<T>> {
    args.remove(field)
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| malformed_switch())
}

fn decode_switch(mut args: Value) -> Result<RetainedSwitch> {
    let args_map = args.as_object_mut().ok_or_else(malformed_switch)?;
    let failure = take_switch_field(args_map, PROVIDER_FAILURE)?;
    let authority = take_switch_field(args_map, PROVIDER_AUTHORITY)?;
    let profile_authority = take_switch_field(args_map, SESSION_GROWTH_AUTHORITY)?;
    let owner_automation = take_switch_field(args_map, OWNER_AUTOMATION)?.unwrap_or(false);
    let continuation = take_switch_field(args_map, CONTINUATION)?;
    let requested_by = take_switch_field(args_map, REQUESTED_BY)?;
    let source_stop_command = take_switch_field(args_map, SOURCE_STOP_COMMAND)?;
    let source_checkout = take_switch_field(args_map, SOURCE_CHECKOUT)?;
    let source_checkout_root = take_switch_field(args_map, SOURCE_CHECKOUT_ROOT)?;
    let source_checkout_key = take_switch_field(args_map, SOURCE_CHECKOUT_KEY)?;
    let target_checkout_root = take_switch_field(args_map, TARGET_CHECKOUT_ROOT)?;
    let target_checkout_key = take_switch_field(args_map, TARGET_CHECKOUT_KEY)?;
    let target_project = take_switch_field(args_map, TARGET_PROJECT)?;
    let request = serde_json::from_value(args).map_err(|_| malformed_switch())?;
    Ok(RetainedSwitch {
        request,
        source_stop_command,
        source_checkout,
        source_checkout_root,
        source_checkout_key,
        target_checkout_root,
        target_checkout_key,
        provider_failure: failure.map(|kind| ProviderSwitchFailure { kind, authority }),
        profile_authority,
        owner_automation,
        continuation,
        requested_by,
        target_project,
    })
}

/// The retained arguments and replay digest. A manager's request binds its
/// principal, so another caller cannot read it back by reusing the ID.
fn switch_args(principal: &str, request: &SwitchRequest) -> Result<(Value, Vec<u8>)> {
    let mut args = serde_json::to_value(request)
        .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode switch"))?;
    if principal != "owner" {
        args[REQUESTED_BY] = json!(principal);
    }
    let digest = canonical::digest(&args)?;
    Ok((args, digest))
}

fn require_switch_principal(principal: &str) -> Result<()> {
    if principal == "owner" || principal.starts_with("agent:") {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::NotAllowed,
            "only the Owner or a manager may switch Agents",
        ))
    }
}

/// A manager moves a worker in its own controlled scope to a profile or role,
/// in the worker's own worktree.
fn require_switch_caller(tx: &Connection, principal: &str, request: &SwitchRequest) -> Result<()> {
    if principal == "owner" {
        return Ok(());
    }
    let caller = hierarchy::parse_caller(tx, principal)?;
    let hierarchy::Caller::Agent { num, id, .. } = &caller else {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "switch caller is not a manager",
        ));
    };
    let manager = load_agent_by_num(tx, *num)?.ok_or_else(|| {
        Error::new(
            ErrorCode::StaleGeneration,
            "caller generation is not current",
        )
    })?;
    observer::require_controlled(&manager)?;
    let launch = &request.launch;
    if request.from == *id
        || launch.harness.is_some()
        || launch.model.is_some()
        || launch.effort.is_some()
        || launch.project.is_some()
        || launch.workspace.is_some()
        || launch.worktree.is_some()
        || launch.base.is_some()
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "a manager switches another worker to a profile or role in that worker's worktree",
        ));
    }
    let source = load_agent_by_num(tx, parse_agent_id(&request.from)?)?.ok_or_else(|| {
        Error::new(
            ErrorCode::NotAllowed,
            "command is outside the caller's scope",
        )
    })?;
    hierarchy::caller_may_command(tx, &caller, &source)
}

fn require_unwithheld_route(
    tx: &Connection,
    source: &Agent,
    successor: &Value,
    profile: Option<&str>,
    now: i64,
    continuation: Option<SwitchContinuation>,
) -> Result<()> {
    if let Some(continuation) = continuation.filter(|route| route.withheld_fresh_session) {
        if continuation.reason == HandoffReason::ProviderResponseWithheld
            && profile == Some(source.profile.as_str())
            && core::withheld_fresh_session_matches(&source.profile_snapshot, successor)
        {
            return Ok(());
        }
        return Err(Error::new(
            PROVIDER_ROUTE_WITHHELD,
            "fresh session requires the refusing preset, provider binding and model",
        ));
    }
    let withheld = automatic::withheld_provider_routes(tx, source, now)?;
    let route_withheld =
        core::provider_response_route_key(successor).is_some_and(|route| withheld.contains(&route));
    let profile_withheld = profile
        .is_some_and(|name| withheld.contains(&eliot_core::provider_profile_refusal_marker(name)));
    if route_withheld || profile_withheld {
        return Err(Error::new(
            PROVIDER_ROUTE_WITHHELD,
            "successor resolved to a provider route that withheld a response for this task",
        ));
    }
    Ok(())
}

fn withheld_switch_waiting_tx(
    tx: &Transaction<'_>,
    request: &SwitchRequest,
    reason: HandoffReason,
    kind: Option<core::ProviderRestrictionKind>,
    now: i64,
) -> Result<Event> {
    insert_daemon_event(
        tx,
        now,
        HANDOFF_WAITING,
        "handoff",
        Some(parse_agent_id(&request.from)?),
        Some(request.from_generation),
        json!({
            "reason": reason,
            "kind": kind,
            "switch_command": request.id,
            "message": "The selected preset withheld a response for this task. Review routing presets to continue.",
            "withheld_routes_blocked": true,
        }),
    )
}

pub(super) fn rejected_switch_waiting_tx(
    tx: &Transaction<'_>,
    command: &Command,
    outcome: Option<&Value>,
    now: i64,
) -> Result<Option<Event>> {
    let Some(outcome) = outcome else {
        return Ok(None);
    };
    let retained = decode_switch(command.args.clone())?;
    switch_failure_waiting_tx(
        tx,
        &retained.request,
        retained.continuation,
        retained.provider_failure,
        outcome,
        now,
    )
}

fn switch_failure_waiting_tx(
    tx: &Transaction<'_>,
    request: &SwitchRequest,
    continuation: Option<SwitchContinuation>,
    provider_failure: Option<ProviderSwitchFailure>,
    outcome: &Value,
    now: i64,
) -> Result<Option<Event>> {
    let reason_kind = continuation
        .map(|value| (value.reason, value.kind))
        .or_else(|| {
            provider_failure.map(|failure| (HandoffReason::ProviderHold, Some(failure.kind)))
        });
    if outcome["error"] == PROVIDER_ROUTE_WITHHELD.as_str() {
        let (reason, kind) = reason_kind.unwrap_or((HandoffReason::Routing, None));
        return withheld_switch_waiting_tx(tx, request, reason, kind, now).map(Some);
    }
    let Some(((reason, kind), message)) = reason_kind.zip(outcome["error_reason"].as_str()) else {
        return Ok(None);
    };
    insert_daemon_event(
        tx,
        now,
        HANDOFF_WAITING,
        "handoff",
        Some(parse_agent_id(&request.from)?),
        Some(request.from_generation),
        json!({
            "reason": reason,
            "kind": kind,
            "switch_command": request.id,
            "message": core::bound_chars(message, 512),
        }),
    )
    .map(Some)
}

/// The exact authority check for a successor nobody with Owner authority chose by hand.
fn require_handoff_bounds(
    tx: &Connection,
    source: &Agent,
    successor: &Value,
    workspace: Option<&str>,
    profile: Option<&str>,
    requested_by: Option<&str>,
) -> Result<()> {
    if let Some(reason) = core::handoff_authority_refusal(&source.profile_snapshot, successor) {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            format!("successor authority refused: {reason}"),
        ));
    }
    if workspace != source.workspace.as_deref() {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "a bounded handoff must keep the source worktree",
        ));
    }
    if let Some(principal) = requested_by {
        let caller = hierarchy::parse_caller(tx, principal)?;
        hierarchy::caller_may_command(tx, &caller, source)?;
        let hierarchy::Caller::Agent { num, .. } = caller else {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "switch caller is not a manager",
            ));
        };
        let manager = load_agent_by_num(tx, num)?.ok_or_else(|| {
            Error::new(
                ErrorCode::StaleGeneration,
                "caller generation is not current",
            )
        })?;
        let allowed = profile == Some(source.profile.as_str())
            || manager.profile_snapshot["child_profiles"]
                .as_array()
                .is_some_and(|names| names.iter().any(|name| name.as_str() == profile));
        if !allowed {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "successor profile is outside the manager's child profiles",
            ));
        }
    }
    Ok(())
}

/// One canonical checkout has one durable owner and at most one in-flight
/// switch. Both facts survive event retention and explicit path overrides.
fn switch_blocker(
    tx: &Connection,
    request: &SwitchRequest,
    checkout_key: Option<&str>,
) -> Result<Option<Error>> {
    let open: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM commands INDEXED BY commands_unsettled_created
             WHERE state IN ('accepted', 'queued', 'dispatched', 'unknown')
               AND verb = 'switch' AND method = ?1 AND id <> ?2
               AND json_extract(args, '$.from') = ?3
               AND json_extract(args, '$.from_generation') = ?4)",
            params![METHOD, request.id, request.from, request.from_generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if open {
        return Ok(Some(Error::new(
            ErrorCode::Busy,
            format!("Agent {} already has a switch in progress", request.from),
        )));
    }
    let source = load_agent_by_num(tx, parse_agent_id(&request.from)?)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "source Agent missing"))?;
    if source.generation != request.from_generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "source generation moved",
        ));
    }
    let source_num = parse_agent_id(&source.id)?;
    let successor: Option<i64> = tx
        .query_row(
            "SELECT successor FROM agent_successors WHERE agent = ?1 AND generation = ?2",
            params![source_num, source.generation],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    if let Some(successor) = successor {
        let detail = if load_agent_by_num(tx, successor)?.is_some() {
            format!(
                "Agent {} already handed this checkout to {}; switch that Agent instead",
                source.id,
                format_agent_id(successor)
            )
        } else {
            format!(
                "Agent {} already handed this checkout to a successor that was deleted; switch is not allowed",
                source.id
            )
        };
        return Ok(Some(Error::new(ErrorCode::BadState, detail)));
    }
    if let Some(checkout_key) = checkout_key
        && let Some((owner, generation, active_switch)) = checkout_fence(tx, checkout_key)?
        && (owner != source_num || active_switch.is_some())
    {
        return Ok(Some(Error::new(
            ErrorCode::BadState,
            format!(
                "canonical checkout is owned by {}#{}{}",
                format_agent_id(owner),
                generation,
                active_switch
                    .map(|id| format!(" under switch {id}"))
                    .unwrap_or_default()
            ),
        )));
    }
    Ok(None)
}

/// Retire only the settled legacy fence for this exact canonical root.
/// A completed root-delete receipt proves external cleanup and Store deletion;
/// missing Agent rows or a surviving predecessor link alone do not.
fn retire_deleted_root_checkout_fence_tx(
    tx: &Transaction<'_>,
    checkout_root: &str,
    checkout_key: &str,
) -> Result<()> {
    if !std::path::Path::new(checkout_root).is_absolute()
        || core::workspace_path_key(checkout_root) != checkout_key
    {
        return Ok(());
    }
    let Some((owner, generation, None)) = checkout_fence(tx, checkout_key)? else {
        return Ok(());
    };
    if load_agent_by_num(tx, owner)?.is_some()
        || agent_custody::custody_blocker_tx(tx, owner, true, None)?.is_some()
    {
        return Ok(());
    }
    tx.execute(
        "DELETE FROM switch_checkout_owners
         WHERE checkout_key=?1 AND agent=?2 AND generation=?3 AND switch_command IS NULL
           AND checkout_root=?5
           AND NOT EXISTS (
             SELECT 1 FROM switch_checkout_owners active
              WHERE active.agent=?2 AND active.switch_command IS NOT NULL)
           AND EXISTS (
             SELECT 1 FROM writes
              WHERE principal='owner' AND method='agent.delete'
                AND json_extract(result, '$.agent')=?4
                AND json_type(result, '$.deleted')='true'
                AND json_type(result, '$.affected')='integer'
                AND json_extract(result, '$.affected') >= 1)",
        params![
            checkout_key,
            owner,
            generation,
            format_agent_id(owner),
            checkout_root
        ],
    )
    .map_err(sql_error!())?;
    Ok(())
}

fn checkout_fence(
    connection: &Connection,
    checkout_key: &str,
) -> Result<Option<(i64, i64, Option<String>)>> {
    connection
        .query_row(
            "SELECT agent, generation, switch_command FROM switch_checkout_owners
             WHERE checkout_key = ?1",
            [checkout_key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(sql_error!())
}

fn live_workspace_inputs(connection: &Connection) -> Result<Vec<(String, i64, String)>> {
    let mut statement = connection
        .prepare_cached(
            "SELECT a.id, a.generation, a.workspace FROM agents a
             WHERE a.observe_only = 0 AND a.workspace IS NOT NULL
               AND EXISTS (
                   SELECT 1 FROM processes p
                   WHERE p.owner = 'agent:a' || a.id || '#' || a.generation
                     AND p.state IN ('running','unknown')
               ) ORDER BY a.id, a.generation",
        )
        .map_err(sql_error!())?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                format_agent_id(row.get::<_, i64>(0)?),
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(sql_error!())?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(sql_error!())
}

fn require_live_checkout_snapshot(
    tx: &Connection,
    snapshot: &[(String, i64, String, String)],
    checkout_key: &str,
    except_agent: &str,
) -> Result<()> {
    let current = live_workspace_inputs(tx)?;
    if current.len() != snapshot.len()
        || current.iter().any(|(agent, generation, workspace)| {
            !snapshot
                .iter()
                .any(|(known_agent, known_generation, known_workspace, _)| {
                    known_agent == agent
                        && known_generation == generation
                        && known_workspace == workspace
                })
        })
    {
        return Err(Error::new(
            ErrorCode::Busy,
            "live workspace custody changed during switch preflight; retry the switch",
        ));
    }
    for (agent, generation, workspace) in current {
        let key = snapshot
            .iter()
            .find(|(known_agent, known_generation, known_workspace, _)| {
                known_agent == &agent
                    && *known_generation == generation
                    && known_workspace == &workspace
            })
            .map(|(_, _, _, key)| key.as_str())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "live checkout identity is missing",
                )
            })?;
        if key == checkout_key && agent != except_agent {
            return Err(Error::new(
                ErrorCode::Busy,
                format!("canonical checkout has a competing live writer {agent}#{generation}"),
            ));
        }
    }
    Ok(())
}

fn claim_source_checkout(
    tx: &Transaction<'_>,
    checkout_key: &str,
    checkout_root: &str,
    source: &Agent,
    switch_id: &str,
    now: i64,
) -> Result<()> {
    let agent = parse_agent_id(&source.id)?;
    if let Some((owner, generation, active_switch)) = checkout_fence(tx, checkout_key)?
        && (owner != agent
            || active_switch
                .as_deref()
                .is_some_and(|active| active != switch_id))
    {
        return Err(Error::new(
            ErrorCode::BadState,
            format!(
                "canonical checkout is owned by {}#{}{}",
                format_agent_id(owner),
                generation,
                active_switch
                    .map(|id| format!(" under switch {id}"))
                    .unwrap_or_default()
            ),
        ));
    }
    tx.execute(
        "INSERT INTO switch_checkout_owners(checkout_key, checkout_root, agent, generation,
             switch_command, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(checkout_key) DO UPDATE SET checkout_root=excluded.checkout_root,
             agent=excluded.agent, generation=excluded.generation,
             switch_command=excluded.switch_command, updated_at=excluded.updated_at",
        params![
            checkout_key,
            checkout_root,
            agent,
            source.generation,
            switch_id,
            now
        ],
    )
    .map_err(sql_error!())?;
    Ok(())
}

fn transfer_switch_checkout_fences(
    tx: &Transaction<'_>,
    switch_id: &str,
    source_key: Option<&str>,
    target_key: &str,
    target_root: &str,
    destination: &Agent,
    now: i64,
) -> Result<()> {
    let changed = tx
        .execute(
            "UPDATE switch_checkout_owners SET checkout_root=?1, agent=?2, generation=?3,
                 switch_command=NULL, updated_at=?4
             WHERE checkout_key=?5 AND switch_command=?6",
            params![
                target_root,
                parse_agent_id(&destination.id)?,
                destination.generation,
                now,
                target_key,
                switch_id
            ],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "switch target checkout fence was not retained",
        ));
    }
    if source_key.is_some_and(|source_key| source_key != target_key) {
        tx.execute(
            "DELETE FROM switch_checkout_owners WHERE checkout_key=?1 AND switch_command=?2",
            params![source_key, switch_id],
        )
        .map_err(sql_error!())?;
    }
    Ok(())
}

fn retain_live_successor_checkout(
    tx: &Transaction<'_>,
    switch_id: &str,
    source_key: Option<&str>,
    target_key: &str,
    destination: &Agent,
    now: i64,
) -> Result<()> {
    tx.execute(
        "UPDATE switch_checkout_owners SET agent=?1, generation=?2, switch_command=NULL,
             updated_at=?3 WHERE checkout_key=?4 AND switch_command=?5",
        params![
            parse_agent_id(&destination.id)?,
            destination.generation,
            now,
            target_key,
            switch_id
        ],
    )
    .map_err(sql_error!())?;
    if source_key.is_some_and(|source_key| source_key != target_key) {
        tx.execute(
            "UPDATE switch_checkout_owners SET switch_command=NULL, updated_at=?1
             WHERE checkout_key=?2 AND switch_command=?3",
            params![now, source_key, switch_id],
        )
        .map_err(sql_error!())?;
    }
    Ok(())
}

fn release_switch_checkout_fences(
    tx: &Transaction<'_>,
    switch_id: &str,
    source_key: Option<&str>,
    target_key: Option<&str>,
    source: &Agent,
    now: i64,
) -> Result<()> {
    if let Some(target_key) = target_key
        && source_key != Some(target_key)
    {
        tx.execute(
            "DELETE FROM switch_checkout_owners WHERE checkout_key=?1 AND switch_command=?2",
            params![target_key, switch_id],
        )
        .map_err(sql_error!())?;
    }
    if let Some(source_key) = source_key {
        tx.execute(
            "UPDATE switch_checkout_owners SET agent=?1, generation=?2,
                 switch_command=NULL, updated_at=?3
             WHERE checkout_key=?4 AND switch_command=?5",
            params![
                parse_agent_id(&source.id)?,
                source.generation,
                now,
                source_key,
                switch_id
            ],
        )
        .map_err(sql_error!())?;
    }
    Ok(())
}

struct CheckoutFence<'a> {
    checkout_key: &'a str,
    switch_command: &'a str,
}

struct RejectedSourceCheckout<'a> {
    fence: CheckoutFence<'a>,
    agent: i64,
    generation: i64,
    updated_at: i64,
}

fn clear_rejected_source_checkout_fence_tx(
    tx: &Transaction<'_>,
    source: RejectedSourceCheckout<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "UPDATE switch_checkout_owners SET switch_command=NULL, updated_at=?1
         WHERE checkout_key=?2 AND switch_command=?3 AND agent=?4 AND generation=?5",
        params![
            source.updated_at,
            source.fence.checkout_key,
            source.fence.switch_command,
            source.agent,
            source.generation,
        ],
    )
}

fn delete_unstarted_target_checkout_fence_tx(
    tx: &Transaction<'_>,
    fence: CheckoutFence<'_>,
) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM switch_checkout_owners
             WHERE checkout_key=?1 AND switch_command=?2
               AND NOT EXISTS (
                   SELECT 1 FROM commands WHERE parent_command=?2 AND verb='launch'
                     AND state IN ('accepted','queued','dispatched','unknown','applied')
               )",
        params![fence.checkout_key, fence.switch_command],
    )
}

fn delete_switch_checkout_fences_tx(
    tx: &Transaction<'_>,
    switch_command: &str,
) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM switch_checkout_owners WHERE switch_command = ?1",
        [switch_command],
    )
}

fn require_switch_source_exit(
    tx: &Connection,
    switch_id: &str,
    stop_id: &str,
    request: &SwitchRequest,
) -> Result<()> {
    let stop = component(tx, switch_id, stop_id, 3)?.ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "switch source stop is not retained",
        )
    })?;
    if stop.verb != "stop"
        || stop.target.as_deref() != Some(request.from.as_str())
        || stop.generation != Some(request.from_generation)
        || stop.state != CommandState::Applied
    {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "switch source stop did not settle for the reserved generation",
        ));
    }
    let source = load_agent_by_num(tx, parse_agent_id(&request.from)?)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "source Agent missing"))?;
    if source.generation != request.from_generation
        || !source.is_terminal()
        || handoff::session_exit_blocker(tx, &source)?.is_some()
    {
        return Err(Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "switch requires committed process-family exit and native source drain proof",
        ));
    }
    Ok(())
}

fn require_retained_switch_source_exit(connection: &Connection, id: &str) -> Result<()> {
    let parent = switch_parent(connection, id)?;
    let retained = decode_switch(parent.args)?;
    let stop_id = retained.source_stop_command.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::ProcessCustodyUnproven,
            "switch has no reserved source stop",
        )
    })?;
    require_switch_source_exit(connection, id, stop_id, &retained.request)
}

fn continuation_directive(
    reason: HandoffReason,
    kind: Option<core::ProviderRestrictionKind>,
    source: &str,
    uncertain: bool,
) -> String {
    let why = match reason {
        HandoffReason::Request => format!("the work was moved from {source}"),
        HandoffReason::Routing => format!("routing moved the work from {source}"),
        HandoffReason::ProviderHold => format!(
            "{source} is on a provider {} hold",
            kind.map_or("quota", core::ProviderRestrictionKind::as_str)
        ),
        HandoffReason::ProviderResponseWithheld => "the provider withheld the response".to_owned(),
        HandoffReason::CyberPolicy => format!(
            "the provider refused the last {source} turn under its cyber policy; this session runs on an allowed route with a verified cyber access program"
        ),
        HandoffReason::SessionLost => format!("the {source} session was lost or failed"),
        HandoffReason::SessionBroken => {
            format!("the {source} native session reported broken history")
        }
    };
    let caution = if uncertain {
        "\nThe previous turn stopped partway. Do not repeat any of its steps until Git and the files show that step did not take effect."
    } else {
        "\nBefore repeating a step from an interrupted turn, check its effects in Git, the files and the Store."
    };
    format!(
        "Handoff brief: continue this task from its worktree. Why: {why}.{caution}\nYou now own this branch and its files as they are on disk, including uncommitted changes. The previous session and its context are gone. Git, the files and the Store facts below are the truth. The original task was written for the first session, so a step it limits to a first or earlier turn is already past. Read git status and git diff first, then finish the remaining work and commit at meaningful checkpoints on this branch. If the work is already complete, verify that and report it. Queued input, if any, arrives in separate messages after this one."
    )
}

fn reserve_switch_tx(
    tx: &Transaction<'_>,
    request: &SwitchRequest,
    mut args: Value,
    digest: &[u8],
    now: i64,
    live_checkout_snapshot: Option<&[(String, i64, String, String)]>,
    charge_switch: bool,
) -> Result<Change<SwitchResponse>> {
    let source = load_agent_by_num(tx, parse_agent_id(&request.from)?)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "source Agent missing"))?;
    if source.generation != request.from_generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "source generation moved",
        ));
    }
    // The replay digest binds the original caller payload. Capture current
    // routing and discovered SENDs only on the retained worker request.
    let selected =
        handoff::switch_transfer_commands(tx, &source, &request.commands, source.is_terminal())?;
    if let Some(project) = request.launch.project.as_deref() {
        let (binding, registration) = read_switch_project(tx, project)?;
        if binding.manager.is_some() {
            if !source.chat
                || !source.project_scope().is_empty()
                || source.parent.is_some()
                || hierarchy::count_children_tx(tx, parse_agent_id(&source.id)?)? != 0
                || !selected.is_empty()
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "continuing into an assignment requires a projectless root chat with no controlled children or transferable SENDs",
                ));
            }
            require_assignment_launch_profile(&registration, request.launch.profile.as_deref())?;
        }
        args[TARGET_PROJECT] = json!(binding);
    }
    args["commands"] = json!(selected);
    let source_checkout_root = args
        .get(SOURCE_CHECKOUT_ROOT)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| source.workspace.clone());
    let source_checkout_key = args
        .get(SOURCE_CHECKOUT_KEY)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| {
            source_checkout_root
                .as_deref()
                .map(|root| core::workspace_path_key(root).into_owned())
        });
    args[SOURCE_CHECKOUT] = json!(source.workspace);
    args[SOURCE_CHECKOUT_ROOT] = json!(source_checkout_root);
    args[SOURCE_CHECKOUT_KEY] = json!(source_checkout_key);
    if let Some(error) = switch_blocker(tx, request, source_checkout_key.as_deref())? {
        return Err(error);
    }
    if charge_switch && !Store::charge_switch_reservation_tx(tx, &source, &request.id, now)? {
        return Err(Error::new(
            ErrorCode::SwitchBudgetUnavailable,
            "the task continuation switch budget is exhausted or its previous reservation is unresolved",
        ));
    }
    if let (Some(checkout_key), Some(checkout_root)) = (
        source_checkout_key.as_deref(),
        source_checkout_root.as_deref(),
    ) {
        if let Some(snapshot) = live_checkout_snapshot {
            require_live_checkout_snapshot(tx, snapshot, checkout_key, &source.id)?;
        }
        claim_source_checkout(tx, checkout_key, checkout_root, &source, &request.id, now)?;
    }
    let value = SwitchResponse {
        id: request.id.clone(),
        from: request.from.clone(),
        from_generation: request.from_generation,
        state: CommandState::Accepted,
        launch_command: Ulid::generate().to_string(),
        handoff_command: Ulid::generate().to_string(),
        launch_state: None,
        created: None,
        handoff: None,
        error: None,
        error_reason: None,
        disposal_command: None,
        disposal_state: None,
        disposal_reason: None,
        routing: None,
        warning: None,
        next_action: "preparing_launch".into(),
    };
    for child_id in [
        value.launch_command.as_str(),
        value.handoff_command.as_str(),
    ] {
        if command_binding(tx, child_id)?.is_some()
            || write_exists(tx, child_id)?
            || digest_id_bound(tx, child_id)?
            || tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM switch_child_id_reservations WHERE id=?1)",
                    [child_id],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(sql_error!())?
        {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "generated switch child id is already reserved",
            ));
        }
    }
    let mut parent = SubmitCommand::new(&request.id, "switch");
    parent.args = args;
    let outcome = serde_json::to_value(&value)
        .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode switch result"))?;
    let event = admit_command(
        tx,
        &CommandInsert {
            method: METHOD,
            outcome: Some(&outcome),
            ..CommandInsert::targetless_admitted("owner", &parent, digest, now)
        },
        json!({"command_id":request.id,"verb":"switch"}),
    )?;
    tx.execute(
        "INSERT INTO switch_child_id_reservations(id,switch_command,kind) VALUES (?1,?2,'launch'),(?3,?2,'handoff')",
        params![value.launch_command, request.id, value.handoff_command],
    )
    .map_err(sql_error!())?;
    Ok(Change {
        value,
        events: vec![event],
    })
}

/// Reserve the ordinary switch with the terminal fact, before publication.
/// The only replayable task is the original input of this role attempt.
pub(super) fn reserve_provider_switch_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    terminal: &core::NativeEvent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if terminal.kind != "turn.completed"
        || terminal.data.get("provider_request_refused_before_work") != Some(&Value::Bool(true))
        || terminal.data.get("outcome").and_then(Value::as_str) != Some("failure")
        || agent.generation != 1
        || agent.chat
        || agent.project.is_empty()
        || agent.observe_only
        || agent.parent.is_some()
        || agent.state != AgentState::Idle
    {
        return Ok(());
    }
    let Some(remaining) = agent
        .profile_choice
        .as_ref()
        .and_then(|choice| choice.provider_failover.as_ref())
    else {
        return Ok(());
    };
    let Some(task) = terminal.data.get("command_id").and_then(Value::as_str) else {
        return Ok(());
    };
    let Ok(restriction) = serde_json::from_value::<core::ProviderRestriction>(
        terminal.data["provider_restriction"].clone(),
    ) else {
        return Ok(());
    };
    if restriction.kind == core::ProviderRestrictionKind::ModelRemoved
        || !provider_retry_allowed(tx, agent, task, None, None)?
    {
        return Ok(());
    }
    match handoff::quiescent(tx, agent, false) {
        Ok(()) => {}
        Err(error) if error.code == ErrorCode::Busy => return Ok(()),
        Err(error) => return Err(error),
    }
    let agent_num = parse_agent_id(&agent.id)?;
    if remaining.is_empty() {
        events.push(insert_daemon_event(
            tx,
            now,
            PROVIDER_SWITCH_SETTLED,
            "provider",
            Some(agent_num),
            Some(agent.generation),
            json!({"task_command":task, "kind":restriction.kind, "state":"exhausted"}),
        )?);
        return Ok(());
    }
    let request = SwitchRequest {
        id: Ulid::generate().to_string(),
        from: agent.id.clone(),
        from_generation: agent.generation,
        task_command: task.to_owned(),
        commands: Vec::new(),
        launch: SwitchLaunch::default(),
    };
    let checkout_key = agent.workspace.as_deref().map(core::workspace_path_key);
    if switch_blocker(tx, &request, checkout_key.as_deref())?.is_some() {
        return Ok(());
    }
    let mut args = serde_json::to_value(&request)
        .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode provider switch"))?;
    args[PROVIDER_FAILURE] = json!(restriction.kind);
    args[PROVIDER_AUTHORITY] = json!(core::provider_switch_authority(&agent.profile_snapshot)?);
    if agent
        .profile_choice
        .as_ref()
        .is_some_and(|choice| choice.owner_automation)
        || command_cause_tx(tx, task)?.is_some_and(|cause| cause.rule.is_some())
    {
        args[OWNER_AUTOMATION] = json!(true);
    }
    let digest = canonical::digest(&args)?;
    let change = match reserve_switch_tx(tx, &request, args, &digest, now, None, true) {
        Ok(change) => change,
        Err(error)
            if matches!(
                error.code.as_str(),
                "switch_budget_unavailable" | "fanout_limit"
            ) =>
        {
            events.push(insert_daemon_event(
                tx,
                now,
                PROVIDER_SWITCH_SETTLED,
                "provider",
                Some(agent_num),
                Some(agent.generation),
                json!({
                    "task_command": task,
                    "kind": restriction.kind,
                    "state": if error.code == ErrorCode::FanoutLimit { "input_scope_refused" } else { "budget_unavailable" },
                }),
            )?);
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    events.extend(change.events);
    events.push(insert_daemon_event(
        tx,
        now,
        PROVIDER_SWITCH_QUEUED,
        "provider",
        Some(agent_num),
        Some(agent.generation),
        json!({"switch_command":request.id, "task_command":task, "kind":restriction.kind}),
    )?);
    Ok(())
}

fn require_provider_retry(
    tx: &Connection,
    agent: &Agent,
    task: &str,
    stop: Option<&str>,
    stop_boundary: Option<i64>,
) -> Result<()> {
    if let Some(boundary) = stop_boundary
        && retention::coverage_pruned_through(tx)? > boundary
    {
        return Err(Error::new(
            ErrorCode::HistoryGap,
            "provider retry source evidence was pruned after STOP",
        ));
    }
    if !provider_retry_allowed(tx, agent, task, stop, stop_boundary)? {
        return Err(Error::new(
            ErrorCode::BadState,
            "provider retry source changed",
        ));
    }
    Ok(())
}

fn provider_retry_allowed(
    tx: &Connection,
    agent: &Agent,
    task: &str,
    stop: Option<&str>,
    stop_boundary: Option<i64>,
) -> Result<bool> {
    let num = parse_agent_id(&agent.id)?;
    tx.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM commands c
            JOIN commands p ON p.id=c.parent_command
            JOIN turns t ON t.agent=c.target AND t.generation=c.generation AND t.turn_id=c.turn_id
            WHERE c.id=?1 AND c.target=?2 AND c.generation=?3 AND c.principal='owner'
              AND c.verb='send' AND c.state='applied' AND c.ordinal=0
              AND ((c.link_kind='send' AND p.verb='launch' AND p.target=c.target
                  AND NOT EXISTS(SELECT 1 FROM json_each(p.args) field
                    JOIN json_each(?4) explicit ON explicit.value=field.key))
                OR (c.link_kind='handoff' AND p.method='swarm.handoff' AND EXISTS(
                    SELECT 1 FROM commands s
                    JOIN commands l ON l.parent_command=s.id AND l.ordinal=0 AND l.target=c.target
                    WHERE s.id=p.parent_command AND s.method='swarm.switch'
                      AND json_extract(s.args,'$.provider_failure') IS NOT NULL)))
              AND t.state='completed' AND t.outcome='failure' AND t.tool_calls=0
              AND t.final_text IS NULL
              AND NOT EXISTS(SELECT 1 FROM turns other_turn WHERE other_turn.agent=?2
                  AND other_turn.generation=?3 AND other_turn.turn_id<>t.turn_id)
              AND EXISTS(SELECT 1 FROM source_state ss WHERE ss.agent=?2 AND ss.generation=?3
                AND ss.source='stream'
                AND ss.state=CASE WHEN ?6 IS NULL THEN 'open' ELSE 'closed' END
                AND ss.health='ok'
                AND (ss.gap_id IS NULL OR (ss.gap_id=?7 AND EXISTS(
                    SELECT 1 FROM events ended WHERE ended.seq=ss.gap_seq AND ended.seq>?6
                      AND ended.agent=?2 AND ended.generation=?3 AND ended.kind='source.gap'
                      AND ended.source='daemon' AND json_extract(ended.data,'$.gap_id')=?7
                      AND json_extract(ended.data,'$.reason') IN (
                          'stop_exit_without_session_terminal',
                          'plugin_owner_closed_without_session_terminal'
                      )
                      AND EXISTS(SELECT 1 FROM events dispatched
                          WHERE dispatched.agent=?2 AND dispatched.generation=?3
                            AND dispatched.seq>?6 AND dispatched.seq<ended.seq
                            AND dispatched.kind='command.dispatched'
                            AND json_extract(dispatched.data,'$.command_id')=?5
                      ))))
                AND (?6 IS NULL OR NOT EXISTS(
                    SELECT 1 FROM events gap WHERE gap.agent=?2 AND gap.generation=?3
                      AND gap.seq>?6 AND gap.kind='source.gap' AND gap.seq IS NOT ss.gap_seq
                      AND json_extract(gap.data,'$.source')='stream')))
              AND NOT EXISTS(SELECT 1 FROM commands other WHERE other.target=?2 AND other.generation=?3
                AND other.id<>c.id AND other.id IS NOT ?5 AND other.verb<>'launch')
        )",
        params![task, num, agent.generation, encode_json(&core::PROVIDER_LAUNCH_OVERRIDE_FIELDS)?, stop, stop_boundary,
            format!("host-root-exit:{}:{}:stream", agent.id, agent.generation)],
        |row| row.get(0),
    ).map_err(sql_error!())
}

impl Store {
    /// Render and validate the exact successor input before either native effect.
    pub fn prepare_switch_brief(
        &self,
        id: &str,
        policy: &core::SecretPolicy,
        facts: &handoff::BriefFacts,
        now: i64,
    ) -> Result<PreparedSwitchBrief> {
        self.ensure_committed_reads()?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(sql_error!())?;
        let parent = switch_parent(&tx, id)?;
        if parent.state != CommandState::Dispatched {
            return Err(Error::new(
                ErrorCode::BadState,
                "switch is no longer preparing",
            ));
        }
        let retained = decode_switch(parent.args)?;
        let plan = stored_result(&parent.outcome)?;
        let request = &retained.request;
        let (source, _) = source_tx(&tx, request, self.hierarchy_limits, policy, true)?;
        let enters_assignment =
            require_switch_project(&tx, request, retained.target_project.as_ref())?.is_some();
        let (task, originals) = handoff::source_inputs(
            &tx,
            &source,
            &request.task_command,
            &request.commands,
            None,
            policy,
        )?;
        // The successor ID is allocated later. Reserve its widest legal wire
        // spelling, as well as the widest generation, before native effects.
        let handoff = request.handoff(&plan.handoff_command, "a9223372036854775807", i64::MAX);
        let provider = retained.provider_failure.is_some();
        let continue_work = !provider && request.launch.project.is_none();
        let binding = facts.task_command.clone().zip(facts.task_ref.clone());
        let brief = if provider && binding.is_none() && !facts.original_task_missing {
            let task = handoff::source_task(&tx, &source, &request.task_command, None)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "provider retry input is missing",
                    )
                })?;
            let text = input_before_owner_rules(&task).ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "provider retry input has no text",
                )
            })?;
            if policy.contains_text(text) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "retry input contains a known secret",
                ));
            }
            handoff::brief::validate_frame(&handoff, text)?;
            handoff::brief::BuiltBrief {
                text: text.to_owned(),
                ..Default::default()
            }
        } else {
            let directive = if provider {
                Some("Handoff brief: the provider refused the prior turn before work began. Continue the saved task in this worktree using the Git and Store facts below.".to_owned())
            } else if continue_work {
                let source_num = parse_agent_id(&source.id)?;
                let uncertain = handoff::last_turn_uncertain(&tx, source_num, source.generation)?
                    || has_unknown_gate(&tx, source_num)?;
                let reason = retained.continuation.map_or(
                    if request.launch.role.is_some() {
                        HandoffReason::Routing
                    } else {
                        HandoffReason::Request
                    },
                    |value| value.reason,
                );
                Some(continuation_directive(
                    reason,
                    retained.continuation.and_then(|value| value.kind),
                    &source.profile,
                    uncertain,
                ))
            } else {
                None
            };
            handoff::brief::build(
                &tx,
                &handoff,
                task.as_ref(),
                policy,
                handoff::brief::BriefInput {
                    saved_context: None,
                    transferred: &originals,
                    facts: Some(facts),
                    directive: directive.as_deref(),
                    input_principal: None,
                    restart: false,
                    now,
                },
            )?
        };
        let provider_boundary = if provider {
            require_provider_retry(
                &tx,
                &source,
                &request.task_command,
                retained.source_stop_command.as_deref(),
                None,
            )?;
            // A planned STOP can add its own terminal gap. Keep a boundary
            // to distinguish it from any loss of native retry evidence.
            Some(self.high_water()?)
        } else {
            None
        };
        Ok(PreparedSwitchBrief {
            switch_id: id.to_owned(),
            provider_boundary,
            binding,
            brief,
            enters_assignment,
        })
    }

    pub fn accepted_provider_switches(&self, after: &str) -> Result<Vec<String>> {
        self.ensure_committed_reads()?;
        let mut statement = self
            .connection
            .prepare(
                "SELECT id FROM commands WHERE state='accepted' AND verb='switch' AND method=?1
                 AND (json_extract(args,'$.provider_failure') IS NOT NULL
                      OR json_extract(args,'$.continuation') IS NOT NULL) AND id > ?2
                 ORDER BY id LIMIT 64",
            )
            .map_err(sql_error!())?;
        let rows = statement
            .query_map(params![METHOD, after], |row| row.get(0))
            .map_err(sql_error!())?;
        rows.collect::<rusqlite::Result<_>>().map_err(sql_error!())
    }

    pub fn replay_switch(
        &self,
        principal: &str,
        request: &SwitchRequest,
    ) -> Result<Option<SwitchResponse>> {
        self.ensure_committed_reads()?;
        request.validate()?;
        require_switch_principal(principal)?;
        // A retained receipt is replayable only for the same live requester
        // generation. This preserves exact same-id retry while preventing a
        // superseded Agent token from reading it back.
        hierarchy::parse_caller(&self.connection, principal)?;
        let (_, digest) = switch_args(principal, request)?;
        replay_on(&self.connection, "owner", request, &digest)
    }

    /// Authorize a fresh switch before the Router inspects any source
    /// workspace or snapshots live checkout paths. Reservation repeats this
    /// check transactionally to close the race with scope changes.
    pub fn authorize_switch_caller(&self, principal: &str, request: &SwitchRequest) -> Result<()> {
        self.ensure_committed_reads()?;
        request.validate()?;
        require_switch_principal(principal)?;
        require_switch_caller(&self.connection, principal, request)
    }

    /// Current non-observer writer workspaces. Router resolves each path to
    /// its canonical Git checkout before switch reservation or launch.
    pub fn switch_live_workspace_inputs(&self) -> Result<Vec<(String, i64, String)>> {
        self.ensure_committed_reads()?;
        live_workspace_inputs(&self.connection)
    }

    /// Retain both child identities before any profile/auth/Git/native preparation.
    pub fn reserve_switch(
        &mut self,
        principal: &str,
        request: &SwitchRequest,
        policy: &core::SecretPolicy,
        reservation: SwitchReservation<'_>,
        now: i64,
    ) -> Result<Change<SwitchResponse>> {
        let SwitchReservation {
            owner_process,
            source_checkout,
            live_checkouts,
        } = reservation;
        if let Some(value) = self.replay_switch(principal, request)? {
            return Ok(Change {
                value,
                events: Vec::new(),
            });
        }
        self.ensure_writer_healthy()?;
        let result = (|| {
            let (mut args, digest) = switch_args(principal, request)?;
            if let Some((root, key)) = source_checkout {
                args[SOURCE_CHECKOUT_ROOT] = json!(root);
                args[SOURCE_CHECKOUT_KEY] = json!(key);
            }
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            if let Some(value) = replay_on(&tx, "owner", request, &digest)? {
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(Change {
                    value,
                    events: Vec::new(),
                });
            }
            validate_id_age(&request.id, now)?;
            if policy.contains_value(&args) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "switch contains a known secret",
                ));
            }
            if encode_json(&args)?.len() > MAX_EVENT_BYTES {
                return Err(Error::new(
                    ErrorCode::FrameTooLarge,
                    "switch exceeds command budget",
                ));
            }
            require_switch_caller(&tx, principal, request)?;
            source_tx(&tx, request, self.hierarchy_limits, policy, false)?;
            if principal == "owner"
                && let Some((root, key)) = source_checkout
            {
                retire_deleted_root_checkout_fence_tx(&tx, root, key)?;
            }
            let mut change = reserve_switch_tx(
                &tx,
                request,
                args,
                &digest,
                now,
                Some(live_checkouts),
                principal != "owner",
            )?;
            annotate_owner_events(&tx, &mut change.events, owner_process)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(change)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Claim one worker once. Retries are readback, not continuation or another launch.
    pub fn start_switch(&mut self, id: &str, now: i64) -> Result<Change<Option<SwitchWork>>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let command = switch_parent(&tx, id)?;
            if command.state != CommandState::Accepted {
                return Ok(Change {
                    value: None,
                    events: Vec::new(),
                });
            }
            let mut events = Vec::new();
            let value = stored_result(&command.outcome)?;
            if !switch_child_id_reserved(&tx, &value.launch_command, "launch", id)?
                || !switch_child_id_reserved(&tx, &value.handoff_command, "handoff", id)?
            {
                let error = Error::new(
                    ErrorCode::IdConflict,
                    "legacy switch child id was already bound before reservation recovery",
                );
                let mut rejected = value;
                rejected.error = Some(error.code.as_str().to_owned());
                rejected.error_reason = Some(error.message.to_string());
                rejected.state = CommandState::Rejected;
                rejected.next_action.clear();
                let outcome = serde_json::to_value(&rejected)
                    .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode switch result"))?;
                let settled = Self::settle_command_tx(
                    &tx,
                    id,
                    CommandState::Rejected,
                    Some(outcome),
                    now,
                    false,
                )?;
                Self::settle_automatic_handoff_attempt_tx(&tx, id, CommandState::Rejected, now)?;
                recovery::release_rejected_switch_fence_tx(&tx, &command, now)?;
                events.extend(settled.events);
                commit_transaction(tx, &self.write_faulted)?;
                return Ok(Change {
                    value: None,
                    events,
                });
            }
            let RetainedSwitch {
                request,
                source_stop_command: _,
                source_checkout,
                source_checkout_root,
                source_checkout_key,
                target_checkout_root: _,
                target_checkout_key: _,
                provider_failure,
                profile_authority,
                owner_automation,
                continuation,
                requested_by,
                target_project,
            } = decode_switch(command.args)?;
            let enters_assignment = target_project
                .as_ref()
                .is_some_and(|binding| binding.manager.is_some());
            let owner_automation = owner_automation
                || continuation.is_some()
                || requested_by.is_some()
                || profile_authority.is_some()
                || command_cause_tx(&tx, id)?.is_some_and(|cause| cause.rule.is_some())
                || (provider_failure.is_some()
                    && command_cause_tx(&tx, &request.task_command)?
                        .is_some_and(|cause| cause.rule.is_some()))
                || tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM events
                      WHERE agent=?1 AND generation=?2
                        AND kind='x.user.agent.attention_step'
                        AND json_extract(data,'$.step')='switch_for_session_growth'
                        AND json_extract(data,'$.command_id')=?3)",
                        params![parse_agent_id(&request.from)?, request.from_generation, id],
                        |row| row.get::<_, bool>(0),
                    )
                    .map_err(sql_error!())?;
            let source = load_agent_by_num(&tx, parse_agent_id(&request.from)?)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "source Agent missing"))?;
            if source.generation != request.from_generation {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "source generation moved",
                ));
            }
            if source.workspace != source_checkout {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "source canonical checkout changed after switch reservation",
                ));
            }
            if let (Some(root), Some(key)) = (
                source_checkout_root.as_deref(),
                source_checkout_key.as_deref(),
            ) {
                if core::workspace_path_key(root) != key {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "reserved source checkout key does not match its canonical root",
                    ));
                }
                let source_num = parse_agent_id(&source.id)?;
                if checkout_fence(&tx, key)?.is_none_or(|(owner, generation, active)| {
                    owner != source_num
                        || generation != source.generation
                        || active.as_deref() != Some(id)
                }) {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "source checkout ownership changed after reservation",
                    ));
                }
            }
            let source_stop_command = Ulid::generate().to_string();
            let mut stop = SubmitCommand::new(&source_stop_command, "stop");
            stop.target = Some(source.id.clone());
            stop.expected_generation = Some(source.generation);
            stop.args = json!({"force": true});
            let admitted = admission::submit_tx(
                &tx,
                "owner",
                stop,
                None,
                now,
                self.hierarchy_limits,
                self.capacity_policy.as_deref(),
            )?;
            record_switch_source_stop(&tx, &source_stop_command, id).map_err(sql_error!())?;
            link_switch_source_stop(&tx, id, &source_stop_command).map_err(sql_error!())?;
            events.extend(admitted.events);
            update_command_state(
                &tx,
                id,
                CommandState::Dispatched,
                command.outcome.as_ref(),
                None,
                now,
            )?;
            events.push(insert_daemon_command_event(
                &tx,
                now,
                "command.dispatched",
                None,
                None,
                id,
                json!({"component":"switch_orchestration"}),
            )?);
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change {
                value: Some(SwitchWork {
                    request,
                    plan: value,
                    source_stop_command: Some(source_stop_command),
                    source_checkout,
                    source_checkout_root,
                    source_checkout_key,
                    provider_failure,
                    profile_authority,
                    owner_automation,
                    continuation,
                    requested_by,
                    enters_assignment,
                }),
                events,
            })
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn switch_launch_ready(&self, id: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        let value = result_on(&self.connection, id)?;
        let Some(launch) = load_command(&self.connection, &value.launch_command)? else {
            return Ok(false);
        };
        if launch.state != CommandState::Applied {
            return Ok(false);
        }
        match ready_destination_tx(&self.connection, &launch) {
            Ok(_) => Ok(true),
            Err(error) if error.code == ErrorCode::Internal => Err(error),
            Err(_) => Ok(false),
        }
    }

    /// Whether the reserved source stop completed with exact process-family
    /// exit and native source-drain proof for this switch generation.
    pub fn switch_source_exit_proven(&self, id: &str) -> Result<bool> {
        self.ensure_committed_reads()?;
        match require_retained_switch_source_exit(&self.connection, id) {
            Ok(()) => Ok(true),
            Err(error) if error.code == ErrorCode::ProcessCustodyUnproven => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub fn check_switch_source_for_launch(&self, brief: &PreparedSwitchBrief) -> Result<()> {
        self.ensure_committed_reads()?;
        let id = &brief.switch_id;
        let parent = switch_parent(&self.connection, id)?;
        let retained = decode_switch(parent.args)?;
        let stop = retained.source_stop_command.as_deref().ok_or_else(|| {
            Error::new(
                ErrorCode::ProcessCustodyUnproven,
                "switch has no reserved source stop",
            )
        })?;
        require_switch_source_exit(&self.connection, id, stop, &retained.request)?;
        if let Some(boundary) = brief.provider_boundary {
            let source =
                load_agent_by_num(&self.connection, parse_agent_id(&retained.request.from)?)?
                    .ok_or_else(|| Error::new(ErrorCode::NotFound, "source Agent missing"))?;
            require_provider_retry(
                &self.connection,
                &source,
                &retained.request.task_command,
                Some(stop),
                Some(boundary),
            )?;
        }
        Ok(())
    }

    pub fn switch_result(&self, id: &str) -> Result<SwitchResponse> {
        self.ensure_committed_reads()?;
        result_on(&self.connection, id)
    }

    /// Same transaction as normal launch allocation, capacity/workspace reservation and child link.
    pub fn admit_switch_launch(
        &mut self,
        brief: &PreparedSwitchBrief,
        mut submission: CommandSubmission,
        preparation: Option<WorkspacePreparationInput>,
        checkout: SwitchLaunchCheckout<'_>,
        policy: &core::SecretPolicy,
        now: i64,
    ) -> Result<Admission> {
        let id = brief.switch_id.as_str();
        let SwitchLaunchCheckout {
            root: target_checkout_root,
            key: target_checkout_key,
            live_checkouts: live_checkout_snapshot,
            source_clean: source_checkout_clean,
        } = checkout;
        self.ensure_writer_healthy()?;
        let generated_target = preparation
            .as_ref()
            .is_some_and(|input| input.generated.is_some());
        let result = (|| {
            let request = &mut submission.request;
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let parent = switch_parent(&tx, id)?;
            let plan = stored_result(&parent.outcome)?;
            if parent.state != CommandState::Dispatched
                || request.id != plan.launch_command
                || request.verb != "launch"
                || request.args.get("text").is_some()
                || request.args.get("prompt").is_some()
                || request.args.get("parent").is_some()
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "switch launch binding or phase differs",
                ));
            }
            let mut retained_args = parent.args.clone();
            let RetainedSwitch {
                request: source,
                source_stop_command,
                source_checkout,
                source_checkout_root,
                source_checkout_key,
                provider_failure,
                profile_authority,
                owner_automation,
                continuation,
                requested_by,
                target_project,
                ..
            } = decode_switch(parent.args.clone())?;
            let (agent, target) = source_tx(&tx, &source, self.hierarchy_limits, policy, true)?;
            if let Some(reason) = request.args.get("no_policy")
                && (target
                    .as_ref()
                    .is_some_and(|registration| registration.id != agent.project)
                    || !agent
                        .policy_opt_out_reason
                        .as_deref()
                        .is_some_and(|retained| reason.as_str() == Some(retained)))
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "switch can only carry the source project's existing policy opt-out",
                ));
            }
            let manager = require_switch_project(&tx, &source, target_project.as_ref())?;
            if manager.is_some() != brief.enters_assignment {
                return Err(Error::new(
                    ErrorCode::StaleAssignment,
                    "switch brief target assignment changed",
                ));
            }
            if agent.workspace != source_checkout {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "source canonical checkout changed after switch reservation",
                ));
            }
            let source_checkout_key = source_checkout_key.as_deref().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "switch source checkout identity is missing",
                )
            })?;
            let source_checkout_root = source_checkout_root.as_deref().ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "switch source checkout root is missing",
                )
            })?;
            if core::workspace_path_key(source_checkout_root) != source_checkout_key {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "reserved source checkout key does not match its canonical root",
                ));
            }
            let source_num = parse_agent_id(&agent.id)?;
            if checkout_fence(&tx, source_checkout_key)?.is_none_or(
                |(owner, generation, active)| {
                    owner != source_num
                        || generation != agent.generation
                        || active.as_deref() != Some(id)
                },
            ) {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "source checkout ownership changed before launch admission",
                ));
            }
            let source_stop = source_stop_command.as_deref().ok_or_else(|| {
                Error::new(
                    ErrorCode::ProcessCustodyUnproven,
                    "switch has no reserved source stop command",
                )
            })?;
            let before_stop = continuation.is_some() || provider_failure.is_some();
            if before_stop {
                let stop = component(&tx, id, source_stop, 3)?;
                if !stop.is_some_and(|stop| {
                    stop.verb == "stop"
                        && stop.state == CommandState::Accepted
                        && stop.target.as_deref() == Some(agent.id.as_str())
                        && stop.generation == Some(agent.generation)
                }) {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "switch source Stop changed before launch admission",
                    ));
                }
            } else {
                require_switch_source_exit(&tx, id, source_stop, &source)?;
            }
            if continuation.is_some()
                || requested_by.is_some()
                || provider_failure.is_some()
                || profile_authority.is_some()
            {
                require_unwithheld_route(
                    &tx,
                    &agent,
                    &request.args["profile_snapshot"],
                    request.args.get("profile").and_then(Value::as_str),
                    now,
                    continuation,
                )?;
            }
            if continuation.is_some() || requested_by.is_some() {
                require_handoff_bounds(
                    &tx,
                    &agent,
                    &request.args["profile_snapshot"],
                    request.args.get("workspace").and_then(Value::as_str),
                    request.args.get("profile").and_then(Value::as_str),
                    requested_by.as_deref(),
                )?;
            }
            if let Some(held_since) = continuation.and_then(|value| value.held_since)
                && !automatic::hold_is_current(&tx, &agent, held_since)?
            {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "the provider hold changed before the handoff",
                ));
            }
            if let Some(failure) = provider_failure {
                let boundary = brief.provider_boundary.ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "provider retry has no frozen source boundary",
                    )
                })?;
                require_provider_retry(
                    &tx,
                    &agent,
                    &source.task_command,
                    Some(source_stop),
                    (!before_stop).then_some(boundary),
                )?;
                failure.require_authority(&agent.profile_snapshot)?;
                failure.require_failover_candidate(
                    &agent.profile_snapshot,
                    &request.args["profile_snapshot"],
                )?;
                let selected = request.args.get("profile").and_then(Value::as_str);
                if !agent
                    .profile_choice
                    .as_ref()
                    .and_then(|choice| choice.provider_failover.as_ref())
                    .is_some_and(|remaining| {
                        remaining.iter().any(|name| Some(name.as_str()) == selected)
                    })
                {
                    return Err(Error::new(
                        ErrorCode::BadState,
                        "provider switch selection is outside the frozen continuation list",
                    ));
                }
            }
            let requested = serde_json::to_value(&source.launch)
                .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode switch selectors"))?;
            for key in [
                "profile", "harness", "model", "effort", "auth", "cmd", "worktree", "base",
            ] {
                if let Some(value) = requested.get(key).filter(|value| !value.is_null())
                    && request.args.get(key) != Some(value)
                {
                    return Err(Error::new(
                        ErrorCode::IdConflict,
                        "prepared launch differs from reserved selectors",
                    ));
                }
            }

            if request.args.get("project").and_then(Value::as_str) != Some(agent.project_scope()) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "switch launch must keep the source project",
                ));
            }
            // Continue-in-project keeps the source authorization scope above
            // and additionally binds the resolved execution registration: the
            // prepared launch must carry the target the worker verified, at
            // the revision it verified, or a mismatched workspace or a
            // revoked registration refuses inside this transaction.
            if let Some(registration) = target {
                if request
                    .args
                    .get("registered_project")
                    .and_then(Value::as_str)
                    != Some(registration.id.as_str())
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "switch target project differs from prepared registration",
                    ));
                }
                let revision = request
                    .args
                    .get(core::api::SWITCH_PROJECT_REVISION_ARG)
                    .and_then(Value::as_i64);
                if revision != Some(registration.revision) {
                    return Err(Error::new(
                        ErrorCode::StaleAssignment,
                        "switch target registration changed",
                    ));
                }
                if manager.is_some() {
                    require_assignment_launch_profile(
                        &registration,
                        source.launch.profile.as_deref(),
                    )?;
                    if preparation.is_none() {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            "continuation requires a prepared worktree",
                        ));
                    }
                }
                // The frozen checkout admitted here must already be the
                // target registration's checkout: a changed registration or
                // a preparation from another repository refuses before any
                // workspace row or Agent is created.
                if request.args.get("workspace").and_then(Value::as_str)
                    != Some(registration.checkout.as_str())
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "switch workspace differs from its target registration",
                    ));
                }
                if let Some(input) = preparation.as_ref()
                    && (input.repo_path != registration.checkout
                        || input.repo_common_dir != registration.repo_common_dir
                        || input.project != registration.checkout)
                {
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "switch workspace preparation differs from its target registration",
                    ));
                }
                if let Some(preparation) = request.args.get("workspace_preparation") {
                    let repo_path = preparation.get("repo_path").and_then(Value::as_str);
                    let repo_common_dir =
                        preparation.get("repo_common_dir").and_then(Value::as_str);
                    let preparation_project = preparation.get("project").and_then(Value::as_str);
                    if repo_path != Some(registration.checkout.as_str())
                        || repo_common_dir != Some(registration.repo_common_dir.as_str())
                        || preparation_project != Some(registration.checkout.as_str())
                    {
                        return Err(Error::new(
                            ErrorCode::NotAllowed,
                            "switch workspace preparation differs from its target registration",
                        ));
                    }
                }
            } else if request
                .args
                .get("registered_project")
                .and_then(Value::as_str)
                .is_some_and(|project| project != agent.project)
                || (agent.project != agent.project_scope()
                    && request
                        .args
                        .get("registered_project")
                        .and_then(Value::as_str)
                        != Some(agent.project.as_str()))
            {
                // An ordinary switch preserves both the execution project and
                // the authorization scope.
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "switch must keep the source execution project",
                ));
            }
            if load_command(&tx, &request.id)?.is_some()
                && component(&tx, id, &request.id, 0)?.is_none()
            {
                return Err(Error::new(
                    ErrorCode::IdConflict,
                    "reserved launch id occupied by another command",
                ));
            }
            if let Some(manager) = &manager {
                request.args["project"] = json!(manager.project_scope());
                request.args["parent"] = json!(manager.id);
                request.args["assignment_epoch"] = json!(
                    target_project
                        .as_ref()
                        .map(|binding| binding.assignment_epoch)
                );
                request
                    .args
                    .as_object_mut()
                    .expect("validated launch args")
                    .remove(core::api::SWITCH_BLANK_SCOPE_ARG);
            }
            // Roll back the launch, worktree reservation and capacity together
            // on any refusal before commit. Git creation follows admission.
            consume_switch_child_id(&tx, id, &request.id, "launch")?;
            let admission = admission::submit_switch_launch_tx(
                &tx,
                submission,
                preparation,
                now,
                self.hierarchy_limits,
                self.capacity_policy.as_deref(),
                before_stop.then_some((source_num, agent.generation)),
            )?;
            let target_num =
                parse_agent_id(admission.command.target.as_deref().ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "switch launch Agent is missing")
                })?)?;
            let target_agent = load_agent_by_num(&tx, target_num)?.ok_or_else(|| {
                Error::new(ErrorCode::SourceIntegrity, "switch launch Agent is missing")
            })?;
            let explicit_owner_profile = requested_by.is_none()
                && profile_authority.is_none()
                && continuation.is_none()
                && provider_failure.is_none()
                && !owner_automation
                && source.launch.profile.is_some();
            if explicit_owner_profile {
                let withheld = automatic::withheld_provider_evidence(&tx, &agent, now)?;
                let profile = &target_agent.profile;
                let route = core::provider_response_route_key(&target_agent.profile_snapshot);
                let profile_marker = core::provider_profile_refusal_marker(profile);
                if let Some(evidence) = withheld.iter().find(|evidence| {
                    Some(&evidence.route) == route.as_ref() || evidence.route == profile_marker
                }) {
                    let mut plan = stored_result(&parent.outcome)?;
                    plan.warning = Some(core::api::SwitchWarning {
                        code: core::api::SwitchWarningCode::ProviderRouteWithheld,
                        profile: profile.clone(),
                        evidence_seq: evidence.event_seq,
                        expires_at: evidence.expires_at,
                    });
                    set_command_outcome(
                        &tx,
                        &encode_json(&serde_json::to_value(plan).map_err(|_| {
                            Error::new(ErrorCode::Internal, "cannot encode switch warning")
                        })?)?,
                        id,
                    )
                    .map_err(sql_error!())?;
                }
            }
            let (actual_checkout_root, actual_checkout_key) = if generated_target {
                let root = target_agent.workspace.clone().ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "generated switch checkout is missing",
                    )
                })?;
                let key = core::workspace_path_key(&root).into_owned();
                (root, key)
            } else {
                (
                    target_checkout_root.to_owned(),
                    target_checkout_key.to_owned(),
                )
            };
            let same_checkout = source_checkout_key == actual_checkout_key.as_str();
            if !same_checkout && !brief.enters_assignment && source_checkout_clean != Some(true) {
                return Err(Error::new(
                    ErrorCode::Dirty,
                    "switch to a different checkout requires a fully verified clean source worktree",
                ));
            }
            require_live_checkout_snapshot(
                &tx,
                live_checkout_snapshot,
                &actual_checkout_key,
                &agent.id,
            )?;
            claim_source_checkout(
                &tx,
                &actual_checkout_key,
                &actual_checkout_root,
                &agent,
                id,
                now,
            )?;
            retained_args[TARGET_CHECKOUT_ROOT] = json!(actual_checkout_root);
            retained_args[TARGET_CHECKOUT_KEY] = json!(actual_checkout_key);
            set_switch_checkout_args(&tx, &encode_json(&retained_args)?, id)
                .map_err(sql_error!())?;
            link_switch_launch(&tx, id, &plan.launch_command).map_err(sql_error!())?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(admission)
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Commit the H2 transfer, or roll back H2 and admit ordinary disposal of
    /// the exact unused successor after a definite refusal.
    pub fn finish_switch(
        &mut self,
        id: &str,
        policy: &core::SecretPolicy,
        brief: &PreparedSwitchBrief,
        now: i64,
    ) -> Result<Change<SwitchResponse>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let parent = switch_parent(&tx, id)?;
            if parent.state != CommandState::Dispatched {
                let value = result_on(&tx, id)?;
                return Ok(Change {
                    value,
                    events: Vec::new(),
                });
            }
            if brief.switch_id != id {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "the frozen brief belongs to another switch",
                ));
            }
            let RetainedSwitch {
                request,
                source_stop_command,
                source_checkout_key,
                target_checkout_root,
                target_checkout_key,
                provider_failure,
                profile_authority,
                continuation,
                requested_by,
                target_project,
                ..
            } = decode_switch(parent.args)?;
            let handoff_reason = continuation.map_or(
                if request.launch.role.is_some() {
                    HandoffReason::Routing
                } else {
                    HandoffReason::Request
                },
                |value| value.reason,
            );
            let mut uncertain = false;
            let plan = stored_result(&parent.outcome)?;
            let launch = component(&tx, id, &plan.launch_command, 0)?
                .ok_or_else(|| Error::new(ErrorCode::BadState, "switch launch not admitted"))?;
            let mut events = Vec::new();
            let mut state = CommandState::Failed;
            let error;
            let mut disposal = None;
            let transfer: Result<handoff::HandoffAdmission> = if launch.state
                == CommandState::Applied
            {
                tx.execute_batch("SAVEPOINT switch_transfer")
                    .map_err(sql_error!())?;
                (|| {
                    let destination = ready_destination_tx(&tx, &launch)?;
                    let handoff = request.handoff(
                        &plan.handoff_command,
                        &destination.id,
                        destination.generation,
                    );
                    let (source, _) =
                        source_tx(&tx, &request, self.hierarchy_limits, policy, true)?;
                    let manager = require_switch_project(&tx, &request, target_project.as_ref())?;
                    if manager.is_some() != brief.enters_assignment
                        || manager.as_ref().is_some_and(|manager| {
                            destination.parent.as_deref() != Some(manager.id.as_str())
                                || destination.root != manager.id
                                || destination.project != manager.project
                                || destination.project_scope() != manager.project_scope()
                        })
                    {
                        return Err(Error::new(
                            ErrorCode::StaleAssignment,
                            "switch successor is outside the reserved assignment",
                        ));
                    }
                    if continuation.is_some()
                        || requested_by.is_some()
                        || provider_failure.is_some()
                        || profile_authority.is_some()
                    {
                        require_unwithheld_route(
                            &tx,
                            &source,
                            &destination.profile_snapshot,
                            Some(destination.profile.as_str()),
                            now,
                            continuation,
                        )?;
                    }
                    if let Some(failure) = provider_failure {
                        let stop = source_stop_command.as_deref().ok_or_else(|| {
                            Error::new(
                                ErrorCode::SourceIntegrity,
                                "provider switch has no reserved source stop",
                            )
                        })?;
                        require_switch_source_exit(&tx, id, stop, &request)?;
                        let boundary = brief.provider_boundary.ok_or_else(|| {
                            Error::new(
                                ErrorCode::SourceIntegrity,
                                "provider retry has no frozen source boundary",
                            )
                        })?;
                        require_provider_retry(
                            &tx,
                            &source,
                            &request.task_command,
                            Some(stop),
                            Some(boundary),
                        )?;
                        failure.require_authority(&source.profile_snapshot)?;
                        failure.require_failover_candidate(
                            &source.profile_snapshot,
                            &destination.profile_snapshot,
                        )?;
                    }
                    if continuation.is_some() || requested_by.is_some() {
                        require_handoff_bounds(
                            &tx,
                            &source,
                            &destination.profile_snapshot,
                            destination.workspace.as_deref(),
                            Some(destination.profile.as_str()),
                            requested_by.as_deref(),
                        )?;
                    }
                    let source_num = parse_agent_id(&request.from)?;
                    uncertain =
                        handoff::last_turn_uncertain(&tx, source_num, request.from_generation)?
                            || has_unknown_gate(&tx, source_num)?;
                    consume_switch_child_id(&tx, id, &plan.handoff_command, "handoff")?;
                    let change = handoff::handoff_tx(
                        &tx,
                        "owner",
                        &handoff,
                        policy,
                        now,
                        self.hierarchy_limits,
                        handoff::HandoffInput::Switch(brief),
                    )?;
                    // Assignment entries carry only the Owner's brief. Full
                    // continuations also carry Work Task and history lineage.
                    if !brief.enters_assignment {
                        super::work_truth::inherit_work_task_tx(
                            &tx,
                            &source,
                            &destination,
                            &change.value.transfers,
                            now,
                        )?;
                        Store::transfer_handoff_lineage_tx(&tx, &source, &destination)?;
                    }
                    coordination::close_retired_workspace_resume_waits_tx(
                        &tx,
                        Some(source_num),
                        now,
                    )?;
                    let target_root = target_checkout_root.as_deref().ok_or_else(|| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "switch target checkout root is missing",
                        )
                    })?;
                    let target_key = target_checkout_key.as_deref().ok_or_else(|| {
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "switch target checkout key is missing",
                        )
                    })?;
                    transfer_switch_checkout_fences(
                        &tx,
                        id,
                        source_checkout_key.as_deref(),
                        target_key,
                        target_root,
                        &destination,
                        now,
                    )?;
                    link_switch_handoff(&tx, id, &plan.handoff_command).map_err(sql_error!())?;
                    // The continuation rides the existing overlay: B's
                    // link records the source it continues. Plain text,
                    // never a foreign key, so deleting the source
                    // afterwards cannot fault the Store writer.
                    let created = parse_agent_id(&destination.id)?;
                    // A same-checkout switch transfers checkout ownership.
                    // A brief-only assignment has no history lineage, so it
                    // also needs this durable one-successor fence.
                    let same_checkout = source_checkout_key
                        .as_deref()
                        .zip(target_checkout_key.as_deref())
                        .is_some_and(|(source, target)| source == target);
                    if same_checkout || brief.enters_assignment {
                        db!(tx.execute(
                            "INSERT OR REPLACE INTO agent_successors(agent, generation, successor)
                             VALUES (?1, ?2, ?3)",
                            params![source_num, request.from_generation, created],
                        ));
                        super::restart_queue::close_resolved_update_stop_waits_tx(
                            &tx,
                            Some(source_num),
                            now,
                        )?;
                    }
                    coordination::sync_owner_wait_tx(
                        &tx,
                        &format!("handoff:agent:{}:{}", request.from, request.from_generation),
                        None,
                        now,
                    )?;
                    // An existing row (a menu write raced the handoff)
                    // moves to a new revision like any overlay write, so
                    // a menu that read it before the switch is refused.
                    db!(chat_organization::record_chat_continuation_tx(
                        &tx,
                        chat_organization::ChatContinuation {
                            agent: created,
                            continued_from: &request.from,
                        },
                    ));
                    // The event names B's row as this write left it, so a
                    // loaded sidebar refreshes B by id at its revision.
                    let (organization, tags, revision) =
                        organization::agent_organization(&tx, created)?;
                    let organization_change = OrganizationChangedEvent {
                        id: id.to_owned(),
                        method: METHOD.to_owned(),
                        rows: vec![OrgRowChange {
                            agent: format_agent_id(created),
                            organization,
                            tags,
                            revision: revision.ok_or_else(|| {
                                Error::new(ErrorCode::Internal, "switch overlay row is missing")
                            })?,
                        }],
                    };
                    organization_change.validate()?;
                    let mut change = change;
                    change.events.push(insert_daemon_event(
                        &tx,
                        now,
                        ORGANIZATION_CHANGED_KIND,
                        "organization",
                        None,
                        None,
                        serde_json::to_value(&organization_change).map_err(|_| {
                            Error::new(ErrorCode::Internal, "cannot encode organization event")
                        })?,
                    )?);
                    // B takes A's place under A's live manager.
                    if let Some(parent_id) = source.parent.as_deref()
                        && let Some(manager) = load_agent_by_num(&tx, parse_agent_id(parent_id)?)?
                        && !manager.is_terminal()
                    {
                        let moved = reparent::reparent_tx(
                            &tx,
                            &ReparentRequest {
                                id: plan.handoff_command.clone(),
                                agent: Some(destination.id.clone()),
                                children_of: None,
                                expected_generation: destination.generation,
                                parent: manager.id.clone(),
                                parent_generation: manager.generation,
                            },
                            self.hierarchy_limits,
                            now,
                            true,
                        )?;
                        change.events.extend(moved.events);
                    }
                    Ok(change)
                })()
            } else {
                let detail = launch
                    .outcome
                    .as_ref()
                    .and_then(|outcome| outcome.get("message"))
                    .and_then(Value::as_str)
                    .filter(|message| !message.is_empty());
                let code = launch
                    .outcome
                    .as_ref()
                    .and_then(|outcome| outcome.get("code").or_else(|| outcome.get("reason")))
                    .and_then(Value::as_str)
                    .filter(|code| !code.is_empty());
                let diagnostic = format!(
                    "successor launch {} {}{}{}",
                    launch.id,
                    launch.state.as_str(),
                    code.map_or(String::new(), |code| format!(" ({code})")),
                    detail.map_or(String::new(), |message| format!(": {message}")),
                );
                Err(Error::new(
                    if matches!(
                        launch.state,
                        CommandState::Accepted
                            | CommandState::Queued
                            | CommandState::Dispatched
                            | CommandState::Unknown
                    ) {
                        ErrorCode::Unknown
                    } else {
                        ErrorCode::LaunchNotReady
                    },
                    diagnostic,
                ))
            };
            let mut disposal_reason = None;
            match transfer {
                Ok(change) => {
                    tx.execute_batch("RELEASE switch_transfer")
                        .map_err(sql_error!())?;
                    events.extend(change.events);
                    state = CommandState::Applied;
                    error = None;
                }
                Err(refusal) => {
                    if launch.state == CommandState::Applied {
                        // A successful rollback proves even an internal H2 failure had no transfer effect.
                        tx.execute_batch("ROLLBACK TO switch_transfer; RELEASE switch_transfer")
                            .map_err(sql_error!())?;
                    }
                    if refusal.code == ErrorCode::Unknown {
                        state = CommandState::Unknown;
                    } else if let Some(destination) = launch_destination_tx(&tx, &launch)?
                        && switch_successor_needs_stop(&tx, &destination)?
                    {
                        if switch_successor_has_input(&tx, &destination)? {
                            disposal_reason = Some(
                                "Successor has a SEND or turn. Its session was left running."
                                    .to_owned(),
                            );
                        } else {
                            let mut stop = SubmitCommand::new(Ulid::generate().to_string(), "stop");
                            stop.target = Some(destination.id);
                            stop.expected_generation = Some(destination.generation);
                            stop.args = json!({"force": true});
                            let admitted = admission::submit_tx(
                                &tx,
                                "owner",
                                stop,
                                None,
                                now,
                                self.hierarchy_limits,
                                self.capacity_policy.as_deref(),
                            )?;
                            link_switch_disposal(&tx, id, &admitted.command.id)
                                .map_err(sql_error!())?;
                            events.extend(admitted.events);
                            disposal = Some(admitted.command);
                        }
                    }
                    if refusal.code != ErrorCode::Unknown && disposal.is_none() {
                        if disposal_reason.is_some() {
                            if let Some(destination) = launch_destination_tx(&tx, &launch)? {
                                let target_key =
                                    target_checkout_key.as_deref().ok_or_else(|| {
                                        Error::new(
                                            ErrorCode::SourceIntegrity,
                                            "switch target checkout key is missing",
                                        )
                                    })?;
                                retain_live_successor_checkout(
                                    &tx,
                                    id,
                                    source_checkout_key.as_deref(),
                                    target_key,
                                    &destination,
                                    now,
                                )?;
                            }
                        } else if let Some(source) =
                            load_agent_by_num(&tx, parse_agent_id(&request.from)?)?
                        {
                            release_switch_checkout_fences(
                                &tx,
                                id,
                                source_checkout_key.as_deref(),
                                target_checkout_key.as_deref(),
                                &source,
                                now,
                            )?;
                        }
                    }
                    error = Some(refusal);
                }
            }
            let mut value = result_on(&tx, id)?;
            if let Some(error) = &error {
                set_switch_error(&mut value, error, policy);
            }
            value.state = state;
            value.disposal_reason = disposal_reason;
            if let Some(disposal) = disposal {
                value.disposal_command = Some(disposal.id);
                value.disposal_state = Some(disposal.state);
            }
            value.next_action = switch_next_action(&value).into();
            // H2 owns the full transfer result; keep only its fixed reference here.
            value.handoff = None;
            let outcome = serde_json::to_value(&value)
                .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode switch result"))?;
            update_command_state(&tx, id, state, Some(&outcome), None, now)?;
            Store::settle_automatic_handoff_attempt_tx(&tx, id, state, now)?;
            events.push(insert_daemon_command_event(
                &tx, now, &format!("command.{}",state.as_str()), None, None, id,
                json!({"launch_command":plan.launch_command,"handoff_command":plan.handoff_command,
                    "error":value.error,"reason":value.error_reason,"disposal_command":value.disposal_command}),
            )?);
            let value = result_on(&tx, id)?;
            if let Some(failure) = provider_failure {
                let kind = failure.kind;
                events.push(insert_daemon_event(
                    &tx, now, PROVIDER_SWITCH_SETTLED, "provider",
                    Some(parse_agent_id(&request.from)?), Some(request.from_generation),
                    json!({
                        "switch_command": id,
                        "task_command": request.task_command,
                        "kind": kind,
                        "continued_to": value.created.as_ref().filter(|_| state == CommandState::Applied).map(|agent| &agent.agent),
                        "profile": launch.args.get("profile"),
                        "retry_command": value.handoff.as_ref().map(|handoff| &handoff.brief_command),
                        "error": value.error,
                        "state": state,
                    }),
                )?);
            } else {
                let mut settled_data = json!({
                    "switch_command": id,
                    "task_command": request.task_command,
                    "reason": handoff_reason,
                    "kind": continuation.and_then(|value| value.kind),
                    "requested_by": requested_by,
                    "continued_to": value.created.as_ref()
                        .filter(|_| state == CommandState::Applied)
                        .map(|agent| &agent.agent),
                    "profile": launch.args.get("profile"),
                    "uncertain": uncertain && state == CommandState::Applied,
                    "error": value.error,
                    "state": state,
                });
                if handoff_reason == HandoffReason::ProviderResponseWithheld
                    && state == CommandState::Applied
                    && let Some(created) = value.created.as_ref()
                    && let Some(destination) =
                        load_agent_by_num(&tx, parse_agent_id(&created.agent)?)?
                {
                    settled_data["message"] = json!(format!(
                        "Provider withheld the response; switched to {}",
                        destination.profile
                    ));
                }
                events.push(insert_daemon_event(
                    &tx,
                    now,
                    HANDOFF_SETTLED,
                    "handoff",
                    Some(parse_agent_id(&request.from)?),
                    Some(request.from_generation),
                    settled_data,
                )?);
            }
            if state != CommandState::Applied
                && value.disposal_reason.is_none()
                && let Some(event) = switch_failure_waiting_tx(
                    &tx,
                    &request,
                    continuation,
                    provider_failure,
                    &outcome,
                    now,
                )?
            {
                events.push(event);
            }
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change { value, events })
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    pub fn fail_switch_preparation(
        &mut self,
        id: &str,
        error: &Error,
        policy: &core::SecretPolicy,
        now: i64,
    ) -> Result<Change<Command>> {
        self.ensure_writer_healthy()?;
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql_error!())?;
            let parent = switch_parent(&tx, id)?;
            if !matches!(
                parent.state,
                CommandState::Accepted | CommandState::Queued | CommandState::Dispatched
            ) {
                return Ok(Change {
                    value: parent,
                    events: Vec::new(),
                });
            }
            let retained = decode_switch(parent.args)?;
            let source_num = parse_agent_id(&retained.request.from)?;
            let mut events = Vec::new();
            let plan = stored_result(&parent.outcome)?;
            let launch_clear = match component(&tx, id, &plan.launch_command, 0)? {
                Some(launch) => recovery::cancel_unstarted_switch_launch(
                    &tx,
                    &launch,
                    "switch_preparation_refused",
                    now,
                    &mut events,
                )?,
                None => true,
            };
            if let Some(source) = load_agent_by_num(&tx, source_num)? {
                let stop = retained
                    .source_stop_command
                    .as_deref()
                    .map(|stop_id| component(&tx, id, stop_id, 3))
                    .transpose()?
                    .flatten();
                let pending = stop.as_ref().filter(|stop| {
                    stop.state == CommandState::Accepted
                        && stop.verb == "stop"
                        && stop.target.as_deref() == Some(source.id.as_str())
                        && stop.generation == Some(source.generation)
                });
                let stop_settled = stop.as_ref().is_none_or(|stop| stop.state.is_terminal());
                let exit_proven = stop.as_ref().is_none_or(|stop| {
                    stop.state != CommandState::Applied
                        || handoff::session_exit_blocker(&tx, &source)
                            .is_ok_and(|blocker| blocker.is_none())
                });
                if launch_clear && (pending.is_some() || (stop_settled && exit_proven)) {
                    if let Some(stop) = pending {
                        cancel_pending_command_tx(
                            &tx,
                            source_num,
                            source.generation,
                            &stop.id,
                            "switch_preparation_refused",
                            now,
                            &mut events,
                        )?;
                    }
                    release_switch_checkout_fences(
                        &tx,
                        id,
                        retained.source_checkout_key.as_deref(),
                        retained.target_checkout_key.as_deref(),
                        &source,
                        now,
                    )?;
                }
            }
            let mut value = result_on(&tx, id)?;
            set_switch_error(&mut value, error, policy);
            value.state = CommandState::Rejected;
            value.next_action.clear();
            value.routing = error.routing.clone();
            let outcome = serde_json::to_value(value)
                .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode switch result"))?;
            let change = Self::settle_command_tx(
                &tx,
                id,
                CommandState::Rejected,
                Some(outcome),
                now,
                false,
            )?;
            events.extend(change.events);
            Self::settle_automatic_handoff_attempt_tx(&tx, id, CommandState::Rejected, now)?;
            commit_transaction(tx, &self.write_faulted)?;
            Ok(Change {
                value: change.value,
                events,
            })
        })();
        self.fault_on_persistence_error(&result);
        result
    }

    /// Latest exact provider switch fact for this attempt, including
    /// queueing. The literals ride the partial index so an absent switch
    /// proves nothing over the Agent's wider journal.
    pub fn provider_switch_event(
        &self,
        agent: &str,
        generation: i64,
        task: Option<&str>,
    ) -> Result<Option<Event>> {
        self.ensure_committed_reads()?;
        let row = self
            .connection
            .query_row(
                "SELECT seq, ts, kind, agent, generation, source, native_id, data, subject, cause
             FROM events INDEXED BY events_diagnose_failover
             WHERE agent=?1 AND generation=?2
               AND kind IN ('provider.failover_queued', 'provider.failover_settled')
               AND (?3 IS NULL OR json_extract(data,'$.task_command')=?3)
             ORDER BY seq DESC LIMIT 1",
                params![parse_agent_id(agent)?, generation, task],
                event_record_from_row,
            )
            .optional()
            .map_err(sql_error!())?;
        row.map(event_from_record).transpose()
    }
}

fn set_switch_error(value: &mut SwitchResponse, error: &Error, policy: &core::SecretPolicy) {
    value.error = Some(core::bound_chars(
        &policy.redact_text(error.code.as_str()),
        128,
    ));
    value.error_reason = Some(core::bound_chars(&policy.redact_text(&error.message), 512));
}

fn replay_on(
    connection: &Connection,
    principal: &str,
    request: &SwitchRequest,
    digest: &[u8],
) -> Result<Option<SwitchResponse>> {
    if let Some((p, m, d)) = command_binding(connection, &request.id)? {
        if p != principal || m != METHOD || d != digest {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "switch id has another binding",
            ));
        }
        let result = result_on(connection, &request.id)?;
        request.validate_response(&result)?;
        return Ok(Some(result));
    }
    if write_exists(connection, &request.id)? || digest_id_bound(connection, &request.id)? {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "switch id used by another write",
        ));
    }
    Ok(None)
}

fn switch_parent(connection: &Connection, id: &str) -> Result<Command> {
    let parent = load_command(connection, id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "switch missing"))?;
    if parent.method != METHOD || parent.verb != "switch" || parent.principal != "owner" {
        return Err(Error::new(ErrorCode::BadState, "not an Owner switch"));
    }
    Ok(parent)
}

fn stored_result(outcome: &Option<Value>) -> Result<SwitchResponse> {
    serde_json::from_value(
        outcome
            .clone()
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "switch plan missing"))?,
    )
    .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "switch plan malformed"))
}

fn component(
    connection: &Connection,
    parent: &str,
    id: &str,
    ordinal: i64,
) -> Result<Option<Command>> {
    let linked: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM commands WHERE id=?1 AND parent_command=?2 AND link_kind='switch' AND ordinal=?3)",params![id,parent,ordinal],|row|row.get(0)).map_err(sql_error!())?;
    if linked {
        load_command(connection, id)
    } else {
        Ok(None)
    }
}

pub(super) fn switch_child_id_reserved(
    tx: &Connection,
    id: &str,
    kind: &str,
    switch_id: &str,
) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM switch_child_id_reservations r
         JOIN commands s ON s.id=r.switch_command
         WHERE r.id=?1 AND r.kind=?2 AND r.switch_command=?3 AND s.method='swarm.switch'
           AND s.verb='switch' AND s.principal='owner'
           AND json_extract(s.outcome, CASE r.kind WHEN 'launch' THEN '$.launch_command' ELSE '$.handoff_command' END)=r.id)",
        params![id, kind, switch_id],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

fn delete_rejected_switch_child_reservations_tx(tx: &Transaction<'_>) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM switch_child_id_reservations
                 WHERE EXISTS (
                    SELECT 1 FROM commands parent WHERE parent.id=switch_command
                      AND parent.method='swarm.switch' AND parent.state='rejected'
                 )",
        [],
    )
}

fn delete_switch_child_reservations_tx(
    tx: &Transaction<'_>,
    switch_command: &str,
) -> rusqlite::Result<usize> {
    tx.execute(
        "DELETE FROM switch_child_id_reservations WHERE switch_command=?1",
        [switch_command],
    )
}

fn consume_switch_child_id(
    tx: &Connection,
    switch_id: &str,
    child_id: &str,
    kind: &str,
) -> Result<()> {
    let changed = tx
        .execute(
            "DELETE FROM switch_child_id_reservations
         WHERE id=?1 AND switch_command=?2 AND kind=?3",
            params![child_id, switch_id, kind],
        )
        .map_err(sql_error!())?;
    if changed != 1 {
        let ordinal = if kind == "launch" { 0 } else { 1 };
        if component(tx, switch_id, child_id, ordinal)?.is_none() {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "switch child id reservation is missing",
            ));
        }
    }
    Ok(())
}

/// Check the exact unused successor again when its reserved stop dispatches.
/// An Owner may have admitted input to B after the refusal was committed.
pub(super) fn require_unused_switch_successor(
    tx: &Transaction<'_>,
    stop_id: &str,
    agent: &Agent,
) -> Result<()> {
    let switch_id: Option<String> = tx
        .query_row(
            "SELECT parent_command FROM commands WHERE id=?1 AND link_kind='switch' AND ordinal=2",
            [stop_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error!())?;
    let Some(switch_id) = switch_id else {
        return Ok(());
    };
    let parent = switch_parent(tx, &switch_id)?;
    let receipt = stored_result(&parent.outcome)?;
    if parent.state != CommandState::Failed || receipt.disposal_command.as_deref() != Some(stop_id)
    {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "switch successor stop does not match the refusal",
        ));
    }
    let launch = component(tx, &switch_id, &receipt.launch_command, 0)?
        .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "switch launch is not retained"))?;
    let destination = launch_destination_tx(tx, &launch)?;
    if destination.as_ref().is_none_or(|destination| {
        destination.id != agent.id || destination.generation != agent.generation
    }) {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "switch successor generation moved",
        ));
    }
    if switch_successor_has_input(tx, agent)? {
        return Err(Error::new(
            ErrorCode::BadState,
            "Successor has a SEND or turn. Its session was left running.",
        ));
    }
    Ok(())
}

pub(super) fn refresh_disposal_parent_tx(
    tx: &Transaction<'_>,
    command_id: &str,
    state: CommandState,
    now: i64,
) -> Result<()> {
    refresh_disposal_parent_command(tx, command_id, state, now).map_err(sql_error!())?;
    if state == CommandState::Applied {
        let switch_id: Option<String> = tx
            .query_row(
                "SELECT parent_command FROM commands
                 WHERE id=?1 AND link_kind='switch' AND ordinal=2",
                [command_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some(switch_id) = switch_id {
            let parent = switch_parent(tx, &switch_id)?;
            let retained = decode_switch(parent.args)?;
            if let Some(source) = load_agent_by_num(tx, parse_agent_id(&retained.request.from)?)? {
                release_switch_checkout_fences(
                    tx,
                    &switch_id,
                    retained.source_checkout_key.as_deref(),
                    retained.target_checkout_key.as_deref(),
                    &source,
                    now,
                )?;
            }
        }
    }
    if matches!(
        state,
        CommandState::Applied
            | CommandState::Failed
            | CommandState::Rejected
            | CommandState::Cancelled
    ) {
        let switch_id: Option<String> = tx
            .query_row(
                "SELECT parent_command FROM commands
                 WHERE id=?1 AND link_kind='switch' AND ordinal=3",
                [command_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error!())?;
        if let Some(switch_id) = switch_id {
            let parent = switch_parent(tx, &switch_id)?;
            if parent.state == CommandState::Rejected {
                let retained = decode_switch(parent.args)?;
                if let Some(source) =
                    load_agent_by_num(tx, parse_agent_id(&retained.request.from)?)?
                {
                    let exit_proven = state != CommandState::Applied
                        || handoff::session_exit_blocker(tx, &source)?.is_none();
                    if exit_proven {
                        release_switch_checkout_fences(
                            tx,
                            &switch_id,
                            retained.source_checkout_key.as_deref(),
                            retained.target_checkout_key.as_deref(),
                            &source,
                            now,
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn result_on(connection: &Connection, id: &str) -> Result<SwitchResponse> {
    let parent = switch_parent(connection, id)?;
    let mut result = stored_result(&parent.outcome)?;
    result.state = parent.state;
    if let Some(launch) = component(connection, id, &result.launch_command, 0)? {
        result.launch_state = Some(launch.state);
        result.created = launch.target.map(|agent| SwitchAgent {
            agent,
            generation: launch.generation.unwrap_or(0),
        });
    }
    if let Some(handoff) = component(connection, id, &result.handoff_command, 1)? {
        result.handoff =
            Some(
                serde_json::from_value(handoff.outcome.ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "handoff result missing")
                })?)
                .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "handoff result malformed"))?,
            );
    }
    if let Some(disposal_id) = &result.disposal_command {
        let Some(disposal) = component(connection, id, disposal_id, 2)? else {
            let pruned: bool = connection
                .query_row(
                    "SELECT children_pruned AND NOT EXISTS (SELECT 1 FROM commands WHERE id=?2)
                 FROM commands WHERE id=?1",
                    params![id, disposal_id],
                    |row| row.get(0),
                )
                .map_err(sql_error!())?;
            return Err(if pruned {
                Error::new(
                    ErrorCode::HistoryGap,
                    "the switch successor stop was deleted",
                )
            } else {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "switch successor stop is not retained",
                )
            });
        };
        if disposal.verb != "stop"
            || result.created.as_ref().is_none_or(|agent| {
                disposal.target.as_deref() != Some(&agent.agent)
                    || disposal.generation != Some(agent.generation)
            })
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "switch successor stop binding changed",
            ));
        }
        result.disposal_state = Some(disposal.state);
    }
    result.next_action = switch_next_action(&result).into();
    Ok(result)
}

fn switch_next_action(result: &SwitchResponse) -> &'static str {
    match result.state {
        CommandState::Applied => "read_handoff_children",
        CommandState::Failed | CommandState::Rejected | CommandState::Cancelled => "",
        CommandState::Unknown if result.launch_state == Some(CommandState::Unknown) => {
            "resolve_launch_unknown_never_relaunch"
        }
        CommandState::Unknown => "inspect_retained_children_never_retry_launch",
        CommandState::Accepted => "preparing_launch",
        _ => "wait_for_switch",
    }
}

fn source_tx(
    tx: &Transaction<'_>,
    request: &SwitchRequest,
    limits: core::api::HierarchyLimits,
    policy: &core::SecretPolicy,
    frozen: bool,
) -> Result<(Agent, Option<core::api::ProjectRegistrationView>)> {
    if request.commands.len() as i64 > limits.max_selector_targets {
        return Err(Error::new(
            ErrorCode::FanoutLimit,
            "switch selection exceeds configured bound",
        ));
    }
    let source = load_agent_by_num(tx, parse_agent_id(&request.from)?)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "source Agent missing"))?;
    if source.generation != request.from_generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "source generation moved",
        ));
    }
    // A proven broken generation can reserve the switch's owned Stop while
    // a command is unknown. Launch and transfer still require exit proof.
    if source.state == AgentState::Idle
        && source.active_turn.is_none()
        && super::native_session_failure::is_broken(
            tx,
            parse_agent_id(&source.id)?,
            source.generation,
        )?
    {
        observer::require_controlled(&source)?;
    } else {
        handoff::transfer_source_ready(tx, &source)?;
    }
    project_transfer::require_no_intent(tx, &source.project)?;
    let (_, inputs) = handoff::source_inputs(
        tx,
        &source,
        &request.task_command,
        &request.commands,
        None,
        policy,
    )?;
    if inputs.len() as i64 > limits.max_selector_targets {
        return Err(Error::new(
            ErrorCode::FanoutLimit,
            "switch selection exceeds configured bound",
        ));
    }
    if frozen
        && inputs
            .iter()
            .map(|command| &command.id)
            .ne(&request.commands)
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "switch gained a transferable SEND after its reservation",
        ));
    }
    require_switch_children(tx, &source, limits)?;
    // Continue-in-project binds the target registration at reserve time, so
    // preparation resolves the target checkout and never the source repo.
    // A projectless source has no execution project for B: it must name one.
    // An Agent continued into a project keeps that execution project, so an
    // ordinary switch afterwards needs no target.
    let target = match request.launch.project.as_deref() {
        Some(project) => Some(projects::project_registration_tx(tx, project)?.ok_or_else(
            || {
                Error::new(
                    ErrorCode::NotFound,
                    format!("switch target project {project} was not found"),
                )
            },
        )?),
        None if source.project.is_empty() => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "switch from a projectless chat needs a target project",
            ));
        }
        None => None,
    };
    if let Some(registration) = &target {
        project_transfer::require_no_intent(tx, &registration.id)?;
    }
    Ok((source, target))
}

fn require_switch_children(
    tx: &Transaction<'_>,
    source: &Agent,
    limits: core::api::HierarchyLimits,
) -> Result<()> {
    let source_num = parse_agent_id(&source.id)?;
    // B is a new root. Its controlled tree has the same size as this
    // source's controlled subtree, with B taking the place of A.
    let count_limit = limits
        .max_tree_agents
        .min(limits.max_selector_targets.saturating_add(1));
    let members = hierarchy::controlled_subtree_member_nums(tx, source_num, count_limit)?;
    if members.len() as i64 > count_limit {
        return Err(Error::new(
            ErrorCode::FanoutLimit,
            format!(
                "Agent {} has too many controlled descendants to transfer",
                source.id
            ),
        ));
    }
    let mut direct = 0_i64;
    for id in members.into_iter().filter(|id| *id != source_num) {
        let child = load_agent_by_num(tx, id)?
            .ok_or_else(|| Error::new(ErrorCode::SourceIntegrity, "switch child disappeared"))?;
        if child.project_scope() != source.project_scope() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                format!(
                    "controlled child {} is outside the source project scope",
                    child.id
                ),
            ));
        }
        if !(1..=limits.max_depth).contains(&child.depth.saturating_sub(source.depth)) {
            return Err(Error::new(
                ErrorCode::FanoutLimit,
                format!(
                    "controlled child {} would exceed the successor depth limit",
                    child.id
                ),
            ));
        }
        direct += i64::from(child.parent.as_deref() == Some(&source.id));
    }
    if direct > limits.max_children_per_agent {
        return Err(Error::new(
            ErrorCode::FanoutLimit,
            format!(
                "Agent {} has too many direct controlled children to transfer",
                source.id
            ),
        ));
    }
    Ok(())
}

fn launch_destination_tx(tx: &Connection, launch: &Command) -> Result<Option<Agent>> {
    let (Some(target), Some(1)) = (launch.target.as_deref(), launch.generation) else {
        return Ok(None);
    };
    Ok(load_agent_by_num(tx, parse_agent_id(target)?)?
        .filter(|agent| launch.verb == "launch" && agent.generation == 1 && !agent.observe_only))
}

fn switch_successor_needs_stop(tx: &Connection, agent: &Agent) -> Result<bool> {
    if !agent.is_terminal() {
        return Ok(true);
    }
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM processes WHERE owner=?1 AND state IN ('running','unknown'))",
        [format!("agent:{}#{}", agent.id, agent.generation)],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

fn switch_successor_has_input(tx: &Connection, agent: &Agent) -> Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM commands WHERE target=?1 AND generation=?2 AND verb='send')
          OR EXISTS(SELECT 1 FROM turns WHERE agent=?1 AND generation=?2)",
        params![parse_agent_id(&agent.id)?, agent.generation],
        |row| row.get(0),
    )
    .map_err(sql_error!())
}

pub(super) fn require_switch_successor_accepting_input(
    tx: &Transaction<'_>,
    agent: i64,
    generation: i64,
) -> Result<()> {
    let disposing: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM commands WHERE target=?1 AND generation=?2
           AND link_kind='switch' AND ordinal=2 AND verb='stop'
           AND state IN ('dispatched','unknown'))",
            params![agent, generation],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if disposing {
        return Err(Error::new(
            ErrorCode::Busy,
            "Switch successor stop is already in flight.",
        ));
    }
    Ok(())
}

fn ready_destination_tx(tx: &Connection, launch: &Command) -> Result<Agent> {
    let destination = launch_destination_tx(tx, launch)?.ok_or_else(|| {
        Error::new(
            ErrorCode::StaleGeneration,
            "switch launch generation is unavailable",
        )
    })?;
    let agent = &destination.id;
    // Some native adapters omit command_id on session.ready. The first generation
    // of this newly allocated B has exactly one start command: the reserved launch.
    // Use that exact persistent binding; a contradictory supplied ID still refuses.
    let ready: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM events WHERE agent=?1 AND generation=1 AND kind='session.ready' AND source='stream' AND json_extract(subject,'$.state')='idle'
        AND (json_extract(data,'$.command_id') IS NULL OR json_extract(data,'$.command_id')=?2)
        AND (json_extract(cause,'$.command_id') IS NULL OR json_extract(cause,'$.command_id')=?2))
        AND NOT EXISTS(SELECT 1 FROM commands WHERE target=?1 AND generation=1 AND verb IN ('launch','resume') AND id<>?2)", params![parse_agent_id(agent)?,launch.id], |row|row.get(0)).map_err(sql_error!())?;
    if launch.verb != "launch"
        || destination.generation != 1
        || launch.generation != Some(destination.generation)
        || !ready
        || destination.state != AgentState::Idle
        || launch
            .outcome
            .as_ref()
            .and_then(|value| value.get("resolution_source"))
            .is_some()
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "switch requires exact committed session readiness",
        ));
    }
    if switch_successor_has_input(tx, &destination)? {
        return Err(Error::new(
            ErrorCode::BadState,
            "switch destination already has input",
        ));
    }
    Ok(destination)
}
