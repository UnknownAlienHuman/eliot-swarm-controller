pub(super) use super::pin_first_owner_message_tx;
use super::*;
use eliot_core::ErrorCode;
use eliot_core::{is_request_reply_verb, is_start_verb};
use serde::Deserialize;

fn require_expected_generation(expected: Option<i64>, current: i64) -> Result<()> {
    if let Some(expected) = expected
        && expected != current
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            format!("expected generation {expected}, current is {current}"),
        ));
    }
    Ok(())
}

pub(super) fn replay_command_binding(
    connection: &Connection,
    principal: &str,
    id: &str,
) -> Result<Option<Admission>> {
    let Some(command) = load_command(connection, id)? else {
        return Ok(None);
    };
    if command.principal != principal || command.method != COMMAND_METHOD {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "command ID belongs to another caller or operation",
        ));
    }
    Ok(Some(Admission {
        command,
        linked_command: load_linked_command(connection, id)?,
        events: Vec::new(),
        is_new: false,
    }))
}

/// Admit one tree-selector expansion: snapshot members once, admit one
/// concrete child per member with the ordinary per-target gates, then the
/// Store-only applied parent. Any failure rejects the whole expansion.
fn submit_selector_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: SubmitCommand,
    now: i64,
    limits: core::api::HierarchyLimits,
) -> Result<Admission> {
    let selector = request.selector.as_deref().unwrap_or_default();
    if request.target.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "a selector command takes no target",
        ));
    }
    if request.expected_generation.is_some()
        || request.expected_turn_id.is_some()
        || request.request_id.is_some()
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "a selector command takes no generation, turn, or request binding",
        ));
    }
    if !matches!(request.verb.as_str(), "send" | "stop") {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "selectors are supported only for send and stop",
        ));
    }
    if selector.trim().is_empty() {
        return Err(Error::new(ErrorCode::Invalid, "selector must not be empty"));
    }
    hierarchy::admit_selector_expansion(tx, principal, &request, limits, now)
}

/// Shape bounds for `configure` values, mirroring the profile freeze
/// (`MAX_MODEL_LEN`, `MAX_EFFORT_LEN` in the daemon config): nonempty,
/// bounded, no control characters. Native catalog support is enforced at
/// the next turn, never here, and catalog failures never select another
/// model or account.
pub(super) const MAX_CONFIGURE_MODEL_LEN: usize = 256;
pub(super) const MAX_CONFIGURE_EFFORT_LEN: usize = 128;

fn refuse<T>(code: ErrorCode, message: impl Into<String>) -> Result<T> {
    Err(Error::new(code, message))
}

fn configure_shape(value: &str, max_len: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max_len && !value.chars().any(char::is_control)
}

/// Shape check for a natively verified `configure` effective value: the
/// plugin proved this string against the native echo or `GET`, and the
/// Store rechecks the same nonempty/bounded/no-control-character shape
/// at the trust boundary before persisting it.
pub(super) fn check_native_effective(
    value: Option<String>,
    field: &str,
    max_len: usize,
) -> Result<Option<String>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if !configure_shape(&value, max_len) {
        return refuse(
            ErrorCode::Invalid,
            format!("configure native {field} violates its shape bound"),
        );
    }
    Ok(Some(value))
}

/// Authority-adjacent profile fields a `configure` must never touch.
/// Named here they are rejected outright (`not_allowed`); any other
/// unknown field is `unsupported`.
const CONFIGURE_AUTHORITY_FIELDS: &[&str] = &[
    "permissions",
    "approval",
    "mcp",
    "mcp_allow",
    "env",
    "literal_env",
    "pass_env",
    "inherit_env",
    "secret_env_names",
    "route",
    "route_binding",
    "account",
    "provider",
    "proxy",
    "billing",
    "catalog",
    "quota",
    "capacity",
    "workspace",
    "worktree",
    "base",
    "harness",
    "profile",
    "control",
    "project",
    "credential",
    "token",
];

/// Resolve one `configure` request against a frozen profile snapshot into
/// the retained requested values, the effective values the next native
/// turn carries, and the application point. Only `model` and `effort` are
/// supported. Admission and application share the same capability check.
pub(super) fn resolve_configure(
    args: &Value,
    harness: &str,
    snapshot: &Value,
) -> Result<(Value, Value, &'static str)> {
    let fields = args
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "configure args must be a JSON object"))?;
    for key in fields.keys() {
        if CONFIGURE_AUTHORITY_FIELDS.contains(&key.as_str()) {
            return refuse(
                ErrorCode::NotAllowed,
                format!("configure cannot change {key}"),
            );
        }
        if !matches!(key.as_str(), "model" | "effort") {
            return refuse(
                ErrorCode::Unsupported,
                format!("configure does not support {key}"),
            );
        }
    }
    let core::ConfigureCommandArgs { model, effort } =
        core::ConfigureCommandArgs::deserialize(args)
            .map_err(|_| Error::new(ErrorCode::Invalid, "model and effort must be strings"))?;
    if model.is_none() && effort.is_none() {
        return refuse(
            ErrorCode::Invalid,
            "configure requires at least one of model or effort",
        );
    }
    // One table shared with the `harness.models` readback, so a client can
    // disable exactly what admission refuses, with the same reason.
    let capabilities = eliot_core::api::HarnessCapabilities::for_harness(harness);
    let support = eliot_core::api::ConfigureSupport::from_capabilities(harness, capabilities);
    for (key, value, limit, refusal) in [
        (
            "model",
            &model,
            MAX_CONFIGURE_MODEL_LEN,
            support.model_refusal,
        ),
        (
            "effort",
            &effort,
            MAX_CONFIGURE_EFFORT_LEN,
            support.effort_refusal,
        ),
    ] {
        let Some(value) = value else { continue };
        if !configure_shape(value, limit) {
            return refuse(
                ErrorCode::Invalid,
                format!(
                    "{key} must be nonblank, without control characters and at most {limit} bytes"
                ),
            );
        }
        if let Some(reason) = refusal {
            return refuse(ErrorCode::Unsupported, reason);
        }
    }
    let effective = json!({
        "model": model.as_deref().or_else(|| snapshot["model"].as_str()),
        "effort": effort.as_deref().or_else(|| snapshot["effort"].as_str()),
    });
    let requested = json!({"model": model, "effort": effort});
    Ok((requested, effective, "next_turn"))
}

fn admit_target_command(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    target: (i64, i64),
    state: CommandState,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    events.push(admit_command(
        tx,
        &CommandInsert {
            state,
            ..CommandInsert::admitted(principal, request, target, now)
        },
        json!({"command_id": request.id, "verb": request.verb}),
    )?);
    Ok(())
}

/// Admit one `send` to its exact target, shared by the single-target path
/// and selector members (linked to their expansion parent afterwards).
pub(super) fn admit_send_member(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    agent: &Agent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    provider_holds::require_unheld_tx(tx, agent)?;
    let agent_num = parse_agent_id(&agent.id)?;
    if agent.archived {
        return refuse(
            ErrorCode::BadState,
            "archived Agents cannot receive input; unarchive the Agent first",
        );
    }
    super::launch_refusal::require_no_refused_launch_stop_in_flight(
        tx,
        agent_num,
        agent.generation,
    )?;
    if agent.generation == 0 || agent.state == AgentState::Created {
        return refuse(
            ErrorCode::BadState,
            "dispatch launch before submitting Agent input",
        );
    }
    if agent.is_terminal() {
        return refuse(
            ErrorCode::BadState,
            format!(
                "cannot send to terminal Agent {}; inspect `swarm why {}` and, if its native session is retained, run `swarm resume {} \"<text>\"`; Resume starts a new generation and does not replay the previous prompt",
                agent.id, agent.id, agent.id
            ),
        );
    }
    source_batches::require_stream_input(tx, agent, agent_num)?;
    let text = core::CommandText::required(&request.args)?.text;
    check_input(text)?;
    if request.args.get("context_items").is_some() {
        return refuse(
            ErrorCode::Invalid,
            "send context_items are reserved for Store-claimed system context",
        );
    }
    check_rpc_frame(
        "agent.command",
        &json!({
            "agent_id": agent.id,
            "generation": agent.generation,
            "command_id": request.id,
            "verb": "send",
            "args": request.args,
        }),
    )?;
    let pending = earliest_pending_send(tx, agent_num, agent.generation)?.is_some();
    let ready = !pending && send_input_gate_open(tx, agent_num, agent.generation)?;
    if request.args["notice_kind"] == "mail"
        && (pending || !coordination::has_unread_mail(tx, agent_num)?)
    {
        return refuse(ErrorCode::Suppressed, "mail wake is no longer needed");
    }
    let state = if ready {
        CommandState::Accepted
    } else {
        CommandState::Queued
    };
    admit_target_command(
        tx,
        principal,
        request,
        (agent_num, agent.generation),
        state,
        now,
        events,
    )
}

/// Admit one `stop` to its exact target, shared by the single-target path
/// and selector members (linked to their expansion parent afterwards).
pub(super) fn admit_stop_member(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    agent: &Agent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let agent_num = parse_agent_id(&agent.id)?;
    let stop = core::StopCommandArgs::read(&request.args)?;
    check_rpc_frame(
        "agent.stop",
        &json!({
            "agent_id": agent.id,
            "generation": agent.generation,
            "command_id": request.id,
        }),
    )?;
    admit_target_command(
        tx,
        principal,
        request,
        (agent_num, agent.generation),
        CommandState::Accepted,
        now,
        events,
    )?;
    if principal == "owner" && stop.interrupt_runtime_unavailable.is_none() {
        events.extend(task_attempts::pause_agent_task_tx(tx, agent_num, now)?);
    }
    Ok(())
}

fn submit_head_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    reserved_launch: bool,
    now: i64,
) -> Result<()> {
    require_nonempty(principal, "principal")?;
    if request.verb == "run" {
        return refuse(
            ErrorCode::NotAllowed,
            "run commands must be admitted by an event-rule firing",
        );
    }
    if request.verb != "launch"
        && request
            .args
            .get("assignment")
            .and_then(|assignment| assignment.get("include"))
            .is_some()
    {
        return refuse(
            ErrorCode::NotAllowed,
            "brief inclusion requires an Owner timer run",
        );
    }
    if request.verb == "launch" {
        core::api::LaunchCommandArgs::require_current_folder_intake(&request.args)?;
    }
    if !reserved_launch && write_exists(tx, &request.id)? {
        return refuse(
            ErrorCode::IdConflict,
            "mutation id is already used by another write",
        );
    }
    if request.verb == "attach" {
        return Err(observer::retired_attach());
    }
    if !reserved_launch {
        validate_external_call_id(tx, &request.id, now)?;
    }
    Ok(())
}

fn check_preparation(
    request: &SubmitCommand,
    preparation: &Option<WorkspacePreparationInput>,
) -> Result<()> {
    if let Some(input) = preparation {
        if !is_start_verb(request.verb.as_str()) {
            return refuse(
                ErrorCode::Invalid,
                "workspace preparation requires launch or resume",
            );
        }
        workspace::validate_workspace_input(input)?;
    } else if request.verb == "launch"
        && request
            .args
            .get("worktree")
            .is_some_and(|value| !value.is_null())
    {
        return refuse(
            ErrorCode::Invalid,
            "worktree launch requires frozen preparation",
        );
    }
    Ok(())
}

/// Admit one `launch`: new Agent row, creation events, and optional linked
/// first input. Returns the linked send id, if any.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn admit_launch_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    preparation: &Option<WorkspacePreparationInput>,
    now: i64,
    limits: core::api::HierarchyLimits,
    start: StartAdmission<'_>,
    events: &mut Vec<Event>,
) -> Result<Option<String>> {
    launch_queue::validate_launch_binding(request)?;
    let parent_link = hierarchy::resolve_launch_parent(tx, principal, &request.args)?;
    let parent = parent_link.as_ref();
    if let Some(parent) = parent {
        hierarchy::check_child_fanout(tx, parent, limits)?;
        if preparation.is_none() {
            return refuse(
                ErrorCode::NotAllowed,
                "a new child needs its own managed worktree",
            );
        }
    }
    use eliot_core::api::LaunchCommandArgs;
    let launch = LaunchCommandArgs::read(&request.args)?;
    let chat = launch.chat.unwrap_or(false);
    let delegated = parent.filter(|parent| parent.launched_by_agent);
    let scope = match parent {
        Some(parent) => parent.project_scope.as_str(),
        None if principal == "owner" && (chat || launch.switch_blank_scope == Some(true)) => "",
        None => LaunchCommandArgs::required_text(launch.project.as_deref(), "project")?,
    };
    let registered = LaunchCommandArgs::optional_text(
        launch.registered_project.as_deref(),
        &request.args,
        "registered_project",
    );
    let project = match parent {
        Some(parent) => parent.project.as_str(),
        None if chat => scope,
        None => registered?.unwrap_or(scope),
    };
    let project_scope = (scope != project).then_some(scope);
    if !project.is_empty()
        && !matches!(start, StartAdmission::TaskLaunch(_))
        && request.args.get(project_transfer::LAUNCH_ARG).is_none()
    {
        project_transfer::require_no_intent(tx, project)?;
    }
    let harness = LaunchCommandArgs::required_text(launch.harness.as_deref(), "harness")?;
    if !eliot_core::api::is_supported_harness(harness) {
        return refuse(
            ErrorCode::Unsupported,
            format!("unsupported launch harness {harness}"),
        );
    }
    let profile = LaunchCommandArgs::required_text(launch.profile.as_deref(), "profile")?;
    let profile_snapshot = match request.args.get("profile_snapshot") {
        Some(snapshot @ Value::Object(_)) => snapshot,
        Some(_) => {
            return refuse(
                ErrorCode::Invalid,
                "args.profile_snapshot must be a JSON object",
            );
        }
        None => {
            return refuse(
                ErrorCode::Invalid,
                format!("the {harness} harness requires a frozen profile_snapshot"),
            );
        }
    };
    let control = match profile_snapshot.get("control") {
        None => core::AgentControl::Slf,
        Some(value) => core::AgentControl::deserialize(value).map_err(|_| {
            Error::invalid_field("profile_snapshot.control", "self, tree or project")
        })?,
    };
    // Only a delegated child may carry a native binding from its parent.
    let carried = profile_snapshot.get("native_store_binding");
    if carried.is_some() {
        let Some(parent) = delegated else {
            return refuse(
                ErrorCode::Invalid,
                "omit native_store_binding on a new launch",
            );
        };
        if control > parent.control
            || harness != parent.harness
            || launch.workspace.as_deref().map(core::workspace_path_key)
                != parent.workspace.as_deref().map(core::workspace_path_key)
            || launch.workspace.is_none()
            || carried != parent.profile_snapshot.get("native_store_binding")
            || (profile != parent.profile
                && !parent.profile_snapshot["child_profiles"]
                    .as_array()
                    .is_some_and(|names| names.iter().any(|name| name == profile)))
        {
            return refuse(
                ErrorCode::NotAllowed,
                "child cannot inherit this native session binding",
            );
        }
    }
    let has_selection = launch.has_selection();
    let saved_selection = profile_snapshot.get("launch_selection");
    if let Some(parent) = delegated {
        if profile == parent.profile {
            if (carried.is_some()
                || has_selection
                || saved_selection.is_some()
                || parent.profile_snapshot.get("launch_selection").is_some())
                && profile_snapshot
                    != &hierarchy::inherited_launch_snapshot(&parent.profile_snapshot, &launch)?
            {
                return refuse(
                    ErrorCode::NotAllowed,
                    "child launch selectors differ from its frozen delegated profile",
                );
            }
        } else if has_selection {
            let mut saved = profile_snapshot.clone();
            LaunchCommandArgs::restore_saved_selectors(&mut saved);
            launch.check_delegated_selectors(&saved)?;
        }
    }
    if launch.profile_model.is_some()
        || has_selection && (saved_selection.is_some() || delegated.is_some())
    {
        if delegated.is_none() && !(principal == "owner" && parent.is_none()) {
            return refuse(
                ErrorCode::NotAllowed,
                "saved launch selection requires a parentless Owner or an authorized Agent",
            );
        }
        if launch
            .selected_model()
            .is_some_and(|model| profile_snapshot["model"].as_str() != Some(model))
            || launch
                .effort
                .as_deref()
                .is_some_and(|effort| profile_snapshot["effort"].as_str() != Some(effort))
        {
            return refuse(
                ErrorCode::Invalid,
                "launch selectors do not match the frozen profile",
            );
        }
    }
    let encoded_profile_snapshot = encode_json(profile_snapshot)?;
    let workspace = match preparation {
        Some(input) => {
            if let Some(parent) = parent {
                let managed = parent
                    .workspace
                    .as_deref()
                    .map(|path| workspace::load_workspace_by_path(tx, path))
                    .transpose()?
                    .flatten();
                let registration = projects::project_registration_tx(tx, project)?;
                let common_dir = managed
                    .as_ref()
                    .map(|workspace| workspace.repo_common_dir.as_str())
                    .or_else(|| {
                        registration
                            .as_ref()
                            .map(|project| project.repo_common_dir.as_str())
                    });
                if common_dir.is_none_or(|expected| {
                    core::workspace_path_key(expected)
                        != core::workspace_path_key(&input.repo_common_dir)
                }) {
                    return refuse(
                        ErrorCode::NotAllowed,
                        "child worktree repository differs from the parent's retained repository",
                    );
                }
            }
            if input.project != project && input.project != scope {
                return refuse(ErrorCode::Invalid, "workspace project differs from launch");
            }
            if workspace::load_workspace_by_path(tx, &input.worktree_path)?.is_some() {
                return refuse(ErrorCode::IdConflict, "worktree path is already managed");
            }
            input.worktree_path.as_str()
        }
        None => LaunchCommandArgs::required_text(launch.workspace.as_deref(), "workspace")?,
    };
    let attempt = match start {
        StartAdmission::TaskLaunch(id) => Some(id),
        _ => None,
    };
    workspace::require_managed_path_ready(tx, workspace, attempt)?;
    if request.args.get("prompt").is_some() {
        return refuse(
            ErrorCode::Invalid,
            "use args.text for the linked launch input",
        );
    }
    let text = LaunchCommandArgs::optional_text(launch.text.as_deref(), &request.args, "text")?;
    if let Some(text) = text {
        require_nonempty(text, "args.text")?;
        check_input(text)?;
    }
    let (parent_num, depth) = match parent {
        Some(parent) => (Some(parent.num), parent.depth.saturating_add(1)),
        None => (None, 0),
    };
    // Record the actual freeze decision, not an inferred resemblance: the
    // snapshot is inherited only when an Agent launches its own child and
    // reuses the parent's frozen snapshot verbatim. An Owner launch that
    // resolves the same profile, or a child on an allowed different
    // profile, freezes fresh and is not inherited.
    let profile_inherited =
        delegated.is_some_and(|parent| profile_snapshot == &parent.profile_snapshot);
    let policy_applied = match request.args.get(core::PROJECT_POLICY_APPLIED_ARG) {
        None => false,
        Some(Value::Bool(true)) => true,
        _ => {
            return refuse(
                ErrorCode::Invalid,
                "project policy applied marker must be true",
            );
        }
    };
    let policy_opt_out_reason =
        LaunchCommandArgs::optional_text(launch.no_policy.as_deref(), &request.args, "no_policy")?;
    if let Some(reason) = policy_opt_out_reason {
        if !core::api::valid_project_policy_opt_out_reason(reason) {
            return refuse(ErrorCode::Invalid, "invalid project policy opt-out reason");
        }
        if principal != "owner" {
            return refuse(
                ErrorCode::NotAllowed,
                "only the Owner can grant a project policy opt-out",
            );
        }
        if policy_applied {
            return refuse(
                ErrorCode::Invalid,
                "a project launch cannot apply policy and opt out",
            );
        }
    }
    if (policy_applied || policy_opt_out_reason.is_some())
        && !db!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM project_registrations WHERE id = ?1)",
            [project],
            |row| row.get::<_, bool>(0),
        ))
    {
        return refuse(
            ErrorCode::Invalid,
            "project policy requires a registered project",
        );
    }
    db!(create_agent(
        tx,
        CreateAgentArgs {
            attempt,
            project,
            harness,
            profile,
            profile_snapshot: &encoded_profile_snapshot,
            workspace,
            parent: parent_num,
            depth,
            control: control.as_str(),
            profile_inherited: i64::from(profile_inherited),
            created_at: now,
            project_scope,
            policy_applied,
            policy_opt_out_reason,
        },
    ));
    let agent_num = tx.last_insert_rowid();
    if parent.is_some_and(|parent| parent.chat) {
        db!(inherit_chat(tx, agent_num));
    }
    if chat {
        if principal != "owner" || parent.is_some() || preparation.is_some() {
            return refuse(
                ErrorCode::NotAllowed,
                "private chat launch is owner-only without a parent or worktree",
            );
        }
        // Agent ids restart at a1 in every data dir while the default chat
        // root is specific to each data dir, so the Agent id alone
        // collides. The admitting command id is unique and replays to the
        // same path for the same command.
        let path = std::path::Path::new(workspace).join(format!(
            "{}-{}",
            format_agent_id(agent_num),
            request.id.to_ascii_lowercase()
        ));
        db!(set_private_chat_workspace(
            tx,
            &path.to_string_lossy(),
            agent_num
        ));
    }
    if let Some(choice) = &launch.profile_choice {
        if choice.profile.as_deref() != Some(profile) {
            return refuse(
                ErrorCode::Invalid,
                "routing decision differs from launch profile",
            );
        }
        db!(set_profile_choice(tx, &encode_json(choice)?, agent_num));
    }
    db!(set_root(
        tx,
        parent.map_or(agent_num, |parent| parent.root_num),
        agent_num
    ));
    let agent_id = format_agent_id(agent_num);
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::Internal, "new launch Agent disappeared"))?;
    provider_holds::require_unheld_tx(tx, &agent)?;
    if request
        .args
        .get(project_assignment::MANAGER_LAUNCH_ARG)
        .is_some()
    {
        if principal != "owner" || parent_num.is_some() || chat {
            return refuse(
                ErrorCode::NotAllowed,
                "manager launch must be an Owner root launch",
            );
        }
        // A managed manager launch carries its frozen worktree preparation
        // (or an explicit adoption recorded beside it): the same transaction
        // reserves the assignment, the workspace row and capacity together.
        project_assignment::reserve_launch(tx, project, agent_num, &request.id)?;
    }
    let command = CommandInsert::admitted(principal, request, (agent_num, 0), now);
    let cause = ordinary_command_cause(command.id);
    insert_command(tx, &command, &cause)?;
    events.push(insert_daemon_event_for_command(
        tx,
        command.id,
        DaemonEventInput::new(
            now,
            "agent.created",
            "agent",
            Some(agent_num),
            Some(0),
            json!({"agent_id": agent_id, "project": project, "harness": harness, "profile": profile}),
        ),
    )?);
    let policy_event = match (policy_applied, policy_opt_out_reason) {
        (true, _) => Some((
            "project.policy.applied",
            json!({"agent_id": agent_id, "project": project}),
        )),
        (false, Some(reason)) => Some((
            "project.policy.opted_out",
            json!({"agent_id": agent_id, "project": project, "reason": reason}),
        )),
        (false, None) => None,
    };
    if let Some((kind, data)) = policy_event {
        events.push(insert_daemon_event_for_command(
            tx,
            command.id,
            DaemonEventInput::new(now, kind, "project", Some(agent_num), Some(0), data),
        )?);
    }
    let mut accepted_data = json!({"command_id": request.id, "verb": "launch"});
    if let Some(choice) = request.args.get("profile_choice") {
        accepted_data["profile_choice"] = choice.clone();
    }
    events.push(insert_daemon_event_input(
        tx,
        DaemonEventInput::new(
            now,
            "command.accepted",
            "command",
            Some(agent_num),
            Some(0),
            accepted_data,
        )
        .with_cause(cause),
    )?);

    if let Some(text) = text {
        let (linked_id, event) =
            admit_linked_send(tx, principal, &request.id, (agent_num, 1), text, now)?;
        events.push(event);
        Ok(Some(linked_id))
    } else {
        Ok(None)
    }
}

/// Admit one `send`/`stop` to its exact target: generation and turn
/// binding first, then the shared member gates (lane, FIFO, notices).
fn admit_send_stop_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    agent: &Agent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if request.request_id.is_some() {
        return refuse(
            ErrorCode::Invalid,
            "send and stop do not take a native request id",
        );
    }
    require_expected_generation(request.expected_generation, agent.generation)?;
    require_expected_turn(request, agent)?;
    if request.verb == "send" {
        admit_send_member(tx, principal, request, agent, now, events)?;
    } else {
        admit_stop_member(tx, principal, request, agent, now, events)?;
    }
    Ok(())
}

fn require_expected_turn(request: &SubmitCommand, agent: &Agent) -> Result<()> {
    if request.expected_turn_id.is_some() && request.expected_turn_id != agent.active_turn {
        return refuse(
            ErrorCode::StaleGeneration,
            "expected turn does not match the current Agent turn",
        );
    }
    Ok(())
}

/// Some harnesses accept new input only between turns. A stopped session
/// can take fresh input via Resume, never by replaying the previous prompt.
fn prepare_input(tx: &Transaction<'_>, request: &mut SubmitCommand, agent: &Agent) -> Result<bool> {
    if request.verb == "steer"
        && request.args["interrupt"] != true
        && core::api::HarnessCapabilities::of(&agent.harness).steer_next_turn
    {
        // Check the source turn now; the queued SEND runs after it has ended.
        require_expected_turn(request, agent)?;
        request.expected_turn_id = None;
        let text = core::CommandText::required(&request.args)?.text;
        request.args = json!({"text": text});
        request.verb = "send".to_owned();
    }
    if request.verb != "send"
        || !matches!(agent.state, AgentState::Lost | AgentState::Stopped)
        || request.args["notice_kind"] == "mail"
    {
        return Ok(false);
    }
    if !super::pending_command_ids(tx, parse_agent_id(&agent.id)?, agent.generation)?.is_empty() {
        return refuse(
            ErrorCode::BadState,
            "The previous command or turn must finish before automatic resume",
        );
    }
    request.verb = "resume".to_owned();
    Ok(true)
}

fn implicit_resume_guidance(mut error: Error, agent: &str) -> Error {
    error.message = Box::new(format!(
        "Cannot send to ended Agent {agent}: {}. See `swarm why {agent}`.",
        error.message
    ));
    error
}

/// Admit one `worktree.remove`: binding and removability checks, then the
/// frozen removal args.
fn admit_worktree_remove_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    agent: &Agent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let agent_num = parse_agent_id(&agent.id)?;
    let args = request.args.as_object().expect("checked command object");
    let expected_tip = args.get("expected_tip");
    let observe_missing = args.get("observe_missing");
    let refused_launch = args.get("refused_launch_command");

    if request.request_id.is_some()
        || request.expected_turn_id.is_some()
        || request
            .expected_generation
            .is_some_and(|expected| expected != agent.generation)
        || args.keys().any(|key| {
            !matches!(
                key.as_str(),
                "expected_tip" | "observe_missing" | "refused_launch_command"
            )
        })
        || observe_missing.is_some_and(|value| value != &Value::Bool(true) || principal != "owner")
        || refused_launch.is_some_and(|value| {
            !value.is_string() || principal != "owner" || observe_missing.is_some()
        })
        || expected_tip.is_some_and(|tip| !tip.as_str().is_some_and(eliot_core::api::is_git_oid))
    {
        return refuse(
            ErrorCode::Invalid,
            "invalid worktree.remove binding or arguments",
        );
    }
    let workspace = workspace::load_workspace(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent has no managed worktree"))?;
    if let Some(command_id) = refused_launch.and_then(Value::as_str) {
        super::launch_refusal::require_refused_launch_removal(
            tx,
            agent,
            command_id,
            expected_tip.and_then(Value::as_str),
        )?;
    }
    if let Some(command_id) = workspace::workspace_removal_fence_tx(tx, agent_num)? {
        return refuse(
            ErrorCode::PriorCleanupAttempt,
            format!(
                "worktree removal {command_id} is already pending or unresolved for this workspace scope"
            ),
        );
    }
    let removed = workspace.phase == WorkspacePhase::Removed;
    if !removed {
        workspace::require_workspace_removable(tx, agent, &workspace)?;
    }
    let mut args = request.args.clone();
    args["target_generation"] = json!(workspace.target_generation);

    events.push(admit_command(
        tx,
        &CommandInsert {
            args: &args,
            ..CommandInsert::admitted(principal, request, (agent_num, agent.generation), now)
        },
        json!({"command_id": request.id, "verb": "worktree.remove"}),
    )?);
    if removed {
        // The missing-directory sweep may have handled this request first.
        write_command_state(
            tx,
            &request.id,
            CommandState::Applied,
            workspace.outcome.as_ref(),
            None,
            now,
        )?;
        events.push(insert_daemon_command_event(
            tx,
            now,
            "command.applied",
            Some(agent_num),
            Some(agent.generation),
            &request.id,
            json!({"command_id":request.id,"outcome":workspace.outcome}),
        )?);
    }
    Ok(())
}

/// Source checks shared with an Owner wait that offers a plain Resume.
pub(super) fn require_resume_admission_tx(
    tx: &Connection,
    agent: &Agent,
    request: &SubmitCommand,
    explicit_owner_resume: bool,
) -> Result<()> {
    let agent_num = parse_agent_id(&agent.id)?;
    provider_holds::require_unheld_tx(tx, agent)?;
    if agent.archived && !explicit_owner_resume {
        return refuse(
            ErrorCode::BadState,
            "archived Agents cannot be resumed; unarchive the Agent first",
        );
    }
    handoff::require_not_handed_off(tx, agent_num)?;
    if let Some(path) = &agent.workspace {
        let task = task_attempts::agent_task_scope_on(tx, agent_num)?;
        if let Some(scope) = &task {
            task_attempts::require_current_task_scope_on(tx, scope)?;
        }
        if !workspace::load_workspace(tx, agent_num)?
            .is_some_and(|w| w.phase == WorkspacePhase::Removed && w.worktree_path == *path)
        {
            workspace::require_managed_path_ready(
                tx,
                path,
                task.as_ref().map(|s| s.attempt_id.as_str()),
            )?;
        }
    }
    if !eliot_core::api::is_supported_harness(&agent.harness) {
        return refuse(
            ErrorCode::Unsupported,
            "resume is only supported for Codex, Muse, Claude, OpenCode, or Antigravity Agents with a retained native subject",
        );
    }
    require_expected_generation(request.expected_generation, agent.generation)?;
    if request.expected_turn_id.is_some() {
        return refuse(
            ErrorCode::StaleGeneration,
            "resume cannot target an active turn",
        );
    }
    if request.request_id.is_some() {
        return refuse(
            ErrorCode::Invalid,
            "resume does not take a native request id",
        );
    }
    if !matches!(
        agent.state,
        AgentState::Stopped | AgentState::Failed | AgentState::Lost
    ) || agent.active_turn.is_some()
    {
        return refuse(
            ErrorCode::BadState,
            "resume requires a stopped, failed, or lost Agent with no active turn",
        );
    }
    if has_pending_resume_tx(tx, agent_num, agent.generation, &request.id)? {
        return refuse(
            ErrorCode::BadState,
            "a pending resume already targets this Agent generation",
        );
    }
    if has_in_flight_stop_tx(tx, agent_num, agent.generation)? {
        return refuse(
            ErrorCode::BadState,
            "a dispatched Stop still targets this Agent generation",
        );
    }
    if [&agent.native_scope, &agent.native_ref]
        .iter()
        .any(|value| value.as_deref().is_none_or(|value| value.trim().is_empty()))
    {
        return refuse(
            ErrorCode::Unsupported,
            "resume requires a retained native_scope and native_ref",
        );
    }
    Ok(())
}

/// Admit one `resume` and optional linked input. Returns the linked id.
#[allow(
    clippy::too_many_arguments,
    reason = "The admission inputs include whether the Owner explicitly requested Resume."
)]
fn admit_resume_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    agent: &Agent,
    explicit_owner_resume: bool,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<String>> {
    let agent_num = parse_agent_id(&agent.id)?;
    require_resume_admission_tx(tx, agent, request, explicit_owner_resume)?;
    if request
        .args
        .as_object()
        .is_some_and(|args| args.keys().any(|key| key != "text"))
    {
        return refuse(
            ErrorCode::Unsupported,
            "resume accepts only new linked input text; profile and subject are retained",
        );
    }
    let text = core::ResumeCommandArgs::read(&request.args)?
        .text
        .map(str::to_owned);
    let resume_args = json!({});
    if let Some(text) = &text {
        require_nonempty(text, "args.text")?;
        check_input(text)?;
    }
    let next_generation = agent.generation.checked_add(1).ok_or_else(|| {
        Error::new(
            ErrorCode::BadState,
            "Agent generation cannot be incremented",
        )
    })?;
    events.push(admit_command(
        tx,
        &CommandInsert {
            args: &resume_args,
            ..CommandInsert::admitted(principal, request, (agent_num, agent.generation), now)
        },
        json!({"command_id": request.id, "verb": "resume"}),
    )?);

    if let Some(text) = text {
        let (linked_id, event) = admit_linked_send(
            tx,
            principal,
            &request.id,
            (agent_num, next_generation),
            &text,
            now,
        )?;
        events.push(event);
        Ok(Some(linked_id))
    } else {
        Ok(None)
    }
}

/// Admit one `configure`: Owner authority, live-generation check, and
/// field validation. The overlay itself is stored by the Router later.
fn admit_configure_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    agent: &Agent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let agent_num = parse_agent_id(&agent.id)?;
    require_expected_generation(request.expected_generation, agent.generation)?;
    if principal != "owner" {
        return refuse(
            ErrorCode::NotAllowed,
            "configure requires the Owner principal",
        );
    }
    let task_configure_id: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_admissions WHERE id=?1 AND method='task.configure')",
        [&request.id],
        |row| row.get(0),
    ));
    if task_configure_id {
        return refuse(
            ErrorCode::IdConflict,
            "Operation ID is already bound to a Task configure",
        );
    }
    if agent.generation < 1
        || !matches!(
            agent.state,
            AgentState::Idle | AgentState::Busy | AgentState::Waiting
        )
    {
        return refuse(
            ErrorCode::BadState,
            "configure requires a live Agent generation with a native session",
        );
    }
    // Validate the requested fields and harness support now; the
    // overlay itself is stored by the Router after dispatch, which
    // settles the command applied only once the values are stored.
    let _ = resolve_configure(&request.args, &agent.harness, &agent.profile_snapshot)?;
    if eliot_core::api::configure_uses_native_session(&agent.harness, &request.args) {
        if eliot_core::api::HarnessCapabilities::of(&agent.harness).configure_requires_idle_turn
            && agent.active_turn.is_some()
        {
            return refuse(
                ErrorCode::Busy,
                "Agent already has an active turn; configure the model between turns",
            );
        }
        if has_pending_send_input(tx, agent_num, agent.generation)? {
            return refuse(
                ErrorCode::Busy,
                "native configure requires no pending input; retry between turns",
            );
        }
    }
    admit_target_command(
        tx,
        principal,
        request,
        (agent_num, agent.generation),
        CommandState::Accepted,
        now,
        events,
    )
}

pub(super) fn require_idle_compaction(
    tx: &Transaction<'_>,
    agent: &Agent,
    agent_num: i64,
    command_id: &str,
) -> Result<()> {
    if !eliot_core::api::HarnessCapabilities::of(&agent.harness).compact {
        return refuse(
            ErrorCode::Unsupported,
            "Agent harness has no native compaction",
        );
    }
    if agent.generation < 1 || !send_gate_open(tx, agent_num, agent.generation)? {
        return refuse(
            ErrorCode::BadState,
            "compact requires an idle Agent with settled input",
        );
    }
    let pending: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM commands
            WHERE target = ?1 AND generation = ?2 AND id <> ?3
              AND state IN ('accepted','queued','dispatched')
              AND verb IN ('send','stop','configure','compact'))",
            params![agent_num, agent.generation, command_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if pending {
        return refuse(ErrorCode::Busy, "compact requires an idle command lane");
    }
    provider_holds::require_unheld_tx(tx, agent)
}

fn admit_compact_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    agent: &Agent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if principal != "owner" {
        return refuse(
            ErrorCode::NotAllowed,
            "compact requires the Owner principal",
        );
    }
    if request.expected_generation.is_none()
        || request.expected_turn_id.is_some()
        || request.request_id.is_some()
        || request.selector.is_some()
        || request.args != json!({})
    {
        return refuse(
            ErrorCode::Invalid,
            "compact requires an exact generation and no other arguments",
        );
    }
    let agent_num = parse_agent_id(&agent.id)?;
    require_expected_generation(request.expected_generation, agent.generation)?;
    require_idle_compaction(tx, agent, agent_num, &request.id)?;
    let prompt;
    let request =
        if let Some(text) = core::api::HarnessCapabilities::of(&agent.harness).compact_prompt {
            prompt = SubmitCommand {
                verb: "send".into(),
                args: json!({"text":text}),
                ..request.clone()
            };
            &prompt
        } else {
            request
        };
    admit_target_command(
        tx,
        principal,
        request,
        (agent_num, agent.generation),
        CommandState::Accepted,
        now,
        events,
    )
}

/// Owner-only replies for the target generation's frozen ask policy, shared
/// by admission and dispatch so retained commands cannot bypass the policy.
pub(super) fn require_reply_authority(principal: &str, verb: &str, agent: &Agent) -> Result<()> {
    if principal != "owner"
        && is_request_reply_verb(verb)
        && agent.profile_snapshot.get("access").and_then(Value::as_str) == Some("ask")
    {
        return refuse(
            ErrorCode::NotAllowed,
            "access=ask request replies require the Owner",
        );
    }
    Ok(())
}

/// Retain state refusals for validated Owner controls so the command result
/// and Agent view can report the same reason, including on an exact retry.
fn retain_owner_control_refusal(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    agent: &Agent,
    error: Error,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if principal != "owner"
        || !matches!(request.verb.as_str(), "interrupt" | "stop")
        || !matches!(error.code.as_str(), "bad_state" | "stale_generation")
    {
        return Err(error);
    }
    let agent_num = parse_agent_id(&agent.id)?;
    let outcome = json!({"code": error.code, "message": error.message});
    events.push(admit_command(
        tx,
        &CommandInsert {
            state: CommandState::Rejected,
            outcome: Some(&outcome),
            ..CommandInsert::admitted(
                principal,
                request,
                (agent_num, agent.generation),
                now,
            )
        },
        json!({"command_id": request.id, "verb": request.verb, "state": "rejected", "outcome": outcome}),
    )?);
    Ok(())
}

/// Admit one turn-control command: authority, generation, state, turn and request.
pub(super) fn admit_control_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    agent: &Agent,
    stop_id: Option<&str>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<String>> {
    let agent_num = parse_agent_id(&agent.id)?;
    require_reply_authority(principal, &request.verb, agent)?;
    // Control-verb support is owned by the PluginHost manifest check;
    // Store admits every known control verb and retains the live
    // generation, state, turn, and request checks below.
    require_expected_generation(request.expected_generation, agent.generation)?;
    let turn_id = if principal == "owner" && request.verb == "interrupt" {
        if agent.native_ref.is_none() || agent.is_terminal() {
            return refuse(
                ErrorCode::BadState,
                "interrupt requires a live controlled native session",
            );
        }
        agent.active_turn.clone()
    } else {
        if !matches!(agent.state, AgentState::Busy | AgentState::Waiting) {
            return refuse(
                ErrorCode::BadState,
                "turn controls require a busy or waiting Agent",
            );
        }
        Some(agent.active_turn.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "turn control requires an exact active turn",
            )
        })?)
    };
    require_expected_turn(request, agent)?;
    let safe_point = agent.steers_at_turn_safe_point();
    if request.verb == "steer"
        && safe_point
        && let Some(turn_id) = turn_id.as_deref()
        && !context::turn_accepts_context_tx(tx, agent_num, agent.generation, turn_id)?
    {
        return refuse(
            ErrorCode::StaleGeneration,
            "safe-point steer requires a running turn",
        );
    }

    let request_id = match request.verb.as_str() {
        "steer" | "interrupt" => {
            if request.request_id.is_some() {
                return refuse(
                    ErrorCode::Invalid,
                    "steer and interrupt do not take a native request id",
                );
            }
            None
        }
        _ => {
            let pending = if let Some(request_id) = request.request_id.as_deref() {
                require_nonempty(request_id, "request_id")?;
                let (pending, state) =
                    load_pending_request(tx, agent_num, agent.generation, request_id)?.ok_or_else(
                        || {
                            Error::new(
                                ErrorCode::NotFound,
                                "pending request was not found in this Agent generation",
                            )
                        },
                    )?;
                if state != "pending" {
                    return refuse(
                        ErrorCode::SourceIntegrity,
                        "native request is no longer pending",
                    );
                }
                pending
            } else {
                capture_single_pending_request(tx, agent_num, agent.generation)?
            };
            if turn_id.as_deref() != Some(pending.turn_id.as_str()) {
                return refuse(
                    ErrorCode::StaleGeneration,
                    "pending request does not belong to the captured active turn",
                );
            }
            if !agent.pending.contains(&pending) {
                return refuse(
                    ErrorCode::SourceIntegrity,
                    "pending request row does not match the Agent projection",
                );
            }
            if request.verb == "approve"
                && pending
                    .details
                    .get("guard_refusal")
                    .and_then(Value::as_str)
                    .is_some_and(|message| !message.trim().is_empty())
            {
                return refuse(
                    ErrorCode::NotAllowed,
                    "native permission request was refused by the project command guard",
                );
            }
            if request.verb == "answer" && contains_secret_marker(&pending.details) {
                return refuse(
                    ErrorCode::SecretInPayload,
                    "answer to a secret question is not permitted",
                );
            }
            if has_open_request_reply(tx, agent_num, agent.generation, &pending.id, None)? {
                return refuse(
                    ErrorCode::BadState,
                    "a reply command is already unresolved for this native request",
                );
            }
            Some(pending.id)
        }
    };
    if request.verb == "steer" {
        let text = core::CommandText::required(&request.args)?.text;
        check_input(text)?;
        provider_holds::require_unheld_tx(tx, agent)?;
        // A safe-point steer waits durably for a hook, so a turn that cannot
        // take it is refused here. Direct-RPC steers settle from their plugin.
        if safe_point && request.args["interrupt"] != true {
            if request.args.as_object().is_none_or(|args| args.len() != 1) {
                return refuse(ErrorCode::Invalid, "steer accepts only args.text");
            }
            if has_in_flight_stop_tx(tx, agent_num, agent.generation)? {
                return refuse(
                    ErrorCode::BadState,
                    "steer cannot be accepted while a stop is in flight for this generation",
                );
            }
            if context::has_unhealthy_native_stream_tx(tx, agent_num, agent.generation)? {
                return refuse(
                    ErrorCode::BadState,
                    "Agent event stream is unhealthy; turn cannot take a steer",
                );
            }
            if !context::context_points(agent)?.contains(&InjectPoint::TurnSafePoint) {
                return refuse(ErrorCode::Unsupported, "no safe point for steer");
            }
        }
    }
    match request.verb.as_str() {
        "answer" => {
            eliot_core::requests::AnswerArgs::parse(&request.args)?;
        }
        "approve" | "deny" => {
            eliot_core::requests::ApprovalArgs::parse(&request.args)?;
        }
        _ => {}
    }
    // Interrupting steer is an interrupt followed by a linked send.
    let interrupt;
    let mut next = None;
    let request = if request.verb == "steer" && request.args["interrupt"] == true {
        next = request.args["text"].as_str();
        interrupt = SubmitCommand {
            verb: "interrupt".into(),
            args: json!({}),
            ..request.clone()
        };
        &interrupt
    } else {
        request
    };
    let mut params = json!({
        "agent_id": agent.id,
        "generation": agent.generation,
        "command_id": request.id,
        "verb": request.verb,
        "turn_id": turn_id,
        "args": request.args,
    });
    if let Some(request_id) = request_id.as_deref() {
        params["request_id"] = Value::String(request_id.to_owned());
    }
    check_rpc_frame("agent.command", &params)?;
    events.push(admit_command(
        tx,
        &CommandInsert {
            turn_id: turn_id.as_deref(),
            request_id: request_id.as_deref(),
            parent_command: stop_id,
            link_kind: stop_id.map(|_| "stop_interrupt"),
            ordinal: stop_id.map(|_| 0),
            ..CommandInsert::admitted(principal, request, (agent_num, agent.generation), now)
        },
        json!({
            "command_id": request.id,
            "verb": request.verb,
            "turn_id": turn_id,
            "request_id": request_id
        }),
    )?);
    if let Some(text) = next {
        let (id, event) = admit_linked_send(
            tx,
            principal,
            &request.id,
            (agent_num, agent.generation),
            text,
            now,
        )?;
        events.push(event);
        return Ok(Some(id));
    }
    Ok(None)
}

/// Start-command postlude shared by `launch` and `resume`: frozen
/// workspace preparation, reload of the admitted command, and the
/// capacity reservation for the next generation.
fn admit_start_postlude_tx(
    tx: &Transaction<'_>,
    request: &SubmitCommand,
    preparation: &Option<WorkspacePreparationInput>,
    linked: &Option<String>,
    now: i64,
    events: &mut Vec<Event>,
    interactive_owner_launch: bool,
) -> Result<(Command, Option<Command>)> {
    let start = is_start_verb(request.verb.as_str());
    if start {
        workspace::admit_workspace_preparation(tx, request, preparation.as_ref(), now, events)?;
    }
    let command = load_command(tx, &request.id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::Internal,
            "new command was not visible in its transaction",
        )
    })?;
    let linked_command = match linked.as_deref() {
        Some(linked_id) => load_command(tx, linked_id)?,
        None => None,
    };
    if start {
        let target = command
            .target
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::Internal, "start admission has no Agent"))?;
        let agent_num = parse_agent_id(target)?;
        let agent = load_agent_by_num(tx, agent_num)?
            .ok_or_else(|| Error::new(ErrorCode::Internal, "start admission Agent disappeared"))?;
        let generation = if request.verb == "launch" {
            1
        } else {
            agent
                .generation
                .checked_add(1)
                .ok_or_else(|| Error::new(ErrorCode::BadState, "generation overflow"))?
        };
        if let Some(warning) =
            capacity::reserve_tx(tx, &agent, generation, interactive_owner_launch)?
        {
            events.push(insert_daemon_command_event(
                tx,
                now,
                "route.binding_repaired",
                Some(agent_num),
                command.generation,
                &request.id,
                warning,
            )?);
        }
    }
    Ok((command, linked_command))
}

pub(super) fn submit_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: impl Into<CommandSubmission>,
    preparation: Option<WorkspacePreparationInput>,
    now: i64,
    limits: core::api::HierarchyLimits,
) -> Result<Admission> {
    submit_tx_mode(
        tx,
        principal,
        request.into(),
        preparation,
        now,
        limits,
        StartAdmission::Ordinary,
    )
}

pub(super) fn submit_restart_resume_tx(
    tx: &Transaction<'_>,
    request: SubmitCommand,
    continuation_brief: bool,
    startup_through: Option<i64>,
    now: i64,
    limits: core::api::HierarchyLimits,
) -> Result<Admission> {
    let command_id = request.id.clone();
    let admission = submit_tx_mode(
        tx,
        "owner",
        request.into(),
        None,
        now,
        limits,
        StartAdmission::RestartResume { startup_through },
    )?;
    if admission.is_new {
        super::result_page::record_restart_resume_intent_tx(tx, &command_id, continuation_brief)?;
    }
    Ok(admission)
}

pub(super) fn admit_task_launch(
    tx: &Transaction<'_>,
    attempt: &str,
    command: SubmitCommand,
    now: i64,
    limits: core::api::HierarchyLimits,
) -> Result<Admission> {
    submit_tx_mode(
        tx,
        "owner",
        command.into(),
        None,
        now,
        limits,
        StartAdmission::TaskLaunch(attempt),
    )
}

#[derive(Clone, Copy)]
enum StartAdmission<'a> {
    TaskLaunch(&'a str),
    Ordinary,
    RestartResume { startup_through: Option<i64> },
}

#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn submit_tx_mode(
    tx: &Transaction<'_>,
    principal: &str,
    submission: CommandSubmission,
    preparation: Option<WorkspacePreparationInput>,
    now: i64,
    limits: core::api::HierarchyLimits,
    start: StartAdmission<'_>,
) -> Result<Admission> {
    let CommandSubmission {
        mut request,
        reserved_launch,
        launch_owner_rules,
        disk_available,
    } = submission;
    if let Some(admission) = replay_command_binding(tx, principal, &request.id)? {
        return Ok(admission);
    }
    request.validate()?;
    if encode_json(&request)?.len() > MAX_FRAME_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "command request exceeds 1 MiB",
        ));
    }
    let restart_resume = matches!(start, StartAdmission::RestartResume { .. });
    if request.trusted_review_labels.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "trusted review labels are reserved for linked rule results",
        ));
    }
    submit_head_tx(tx, principal, &request, reserved_launch, now)?;
    if let Some(available) = disk_available {
        let reserve = definitions::workflow_head(tx)?
            .1
            .map(|workflow| workflow.limits)
            .unwrap_or_default()
            .disk_reserve_mb
            .saturating_mul(1024 * 1024);
        if available < reserve {
            return Err(Error::new(
                ErrorCode::InsufficientDiskSpace,
                format!("Launch requires {reserve} free bytes on the Store and workspace volumes"),
            ));
        }
    }
    if let StartAdmission::RestartResume { startup_through } = start {
        let target = request
            .target
            .as_deref()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "restart Resume has no Agent target"))?;
        let generation = request.expected_generation.ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "restart Resume has no captured Agent generation",
            )
        })?;
        let resume_text = request.args.get("text").and_then(Value::as_str);
        capacity::require_restart_resume_candidate_tx(
            tx,
            target,
            generation,
            resume_text,
            startup_through,
        )?;
    }
    if request.selector.is_some() {
        return submit_selector_tx(tx, principal, request, now, limits);
    }
    check_preparation(&request, &preparation)?;
    use eliot_core::CommandVerb::*;
    let target =
        if let Some(scope) = request.task_configure_scope()? {
            task_attempts::require_current_task_scope_on(tx, &scope)?;
            let agent = task_attempts::task_agent_on(tx, &scope.attempt_id)?
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "Task Agent not found"))?;
            request
                .args
                .as_object_mut()
                .expect("scope belongs to an object")
                .remove("scope");
            request.target = Some(agent.id.clone());
            request.expected_generation = Some(agent.generation);
            Some(agent)
        } else if let Some(id) = request
            .target
            .as_deref()
            .filter(|_| request.verb != "detach")
        {
            Some(load_agent_by_num(tx, parse_agent_id(id)?)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
            })?)
        } else {
            None
        };
    let mut implicit_resume = false;
    if let Some(agent) = &target {
        observer::require_controlled(agent)?;
        if principal.starts_with("agent:") {
            let caller = hierarchy::parse_caller(tx, principal)?;
            hierarchy::caller_may_command(tx, &caller, agent)?;
            request.expected_generation.get_or_insert(agent.generation);
        }
        if matches!(request.kind(), Send | Steer | Inject) {
            handoff::require_not_handed_off(tx, parse_agent_id(&agent.id)?)?;
            implicit_resume = prepare_input(tx, &mut request, agent)?;
        }
    }
    let target = || {
        target.as_ref().ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!("{} requires an Agent target", request.verb),
            )
        })
    };
    let resume_error = |error| {
        if implicit_resume {
            implicit_resume_guidance(error, request.target.as_deref().unwrap_or("unknown Agent"))
        } else {
            error
        }
    };
    let mut events = Vec::new();
    let linked = match request.kind() {
        Detach => {
            observer::admit_detach(tx, principal, &request, now, &mut events)?;
            None
        }
        GitIntegrate | Notify | Emit => {
            if request.kind() == GitIntegrate {
                let intent = projects::decode_frozen_git_integrate(&request.args)?;
                projects::validate_git_integrate_intent_tx(tx, principal, &intent)?;
            } else {
                core::api::UserEventCommand::decode(&request.verb, request.args.clone())?
                    .validate_admission()?;
            }
            events.push(admit_command(
                tx,
                &CommandInsert::targetless_admitted(principal, &request, now),
                json!({"command_id":request.id, "verb":request.verb}),
            )?);
            None
        }
        MailSend | VarSet => {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "mail.send/var.set commands must be admitted by an event-rule firing",
            ));
        }
        Inject => {
            events.push(context::admit_tx(tx, principal, &request, now, None)?);
            None
        }
        Launch => admit_launch_tx(
            tx,
            principal,
            &request,
            &preparation,
            now,
            limits,
            start,
            &mut events,
        )?,
        Send | Stop | Steer | Interrupt | Approve | Deny | Answer => {
            let agent = target()?;
            let result = if matches!(request.kind(), Send | Stop) {
                admit_send_stop_tx(tx, principal, &request, agent, now, &mut events).map(|()| None)
            } else {
                admit_control_tx(tx, principal, &request, agent, None, now, &mut events)
            };
            match result {
                Ok(linked) => linked,
                Err(error) => {
                    retain_owner_control_refusal(
                        tx,
                        principal,
                        &request,
                        agent,
                        error,
                        now,
                        &mut events,
                    )?;
                    None
                }
            }
        }
        WorktreeRemove => {
            admit_worktree_remove_tx(tx, principal, &request, target()?, now, &mut events)?;
            None
        }
        Resume => admit_resume_tx(
            tx,
            principal,
            &request,
            target()?,
            principal == "owner" && !restart_resume && !implicit_resume,
            now,
            &mut events,
        )
        .map_err(resume_error)?,
        Configure => {
            admit_configure_tx(tx, principal, &request, target()?, now, &mut events)?;
            None
        }
        Compact => {
            admit_compact_tx(tx, principal, &request, target()?, now, &mut events)?;
            None
        }
        verb => {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("Store does not admit the {} verb", verb.as_str()),
            ));
        }
    };

    let interactive_owner_launch = request.verb == "launch"
        && matches!(start, StartAdmission::Ordinary)
        && principal == "owner"
        && request
            .args
            .get(project_assignment::MANAGER_LAUNCH_ARG)
            .is_none()
        && request.args.get("assignment").is_none()
        && request.args.pointer("/profile_choice/owner_automation") != Some(&Value::Bool(true))
        && request.args["_automatic_launch"] != true;
    let (command, linked_command) = admit_start_postlude_tx(
        tx,
        &request,
        &preparation,
        &linked,
        now,
        &mut events,
        interactive_owner_launch,
    )
    .map_err(resume_error)?;
    if let Some(snapshot) = launch_owner_rules.as_ref() {
        let agent = command
            .target
            .as_deref()
            .filter(|_| command.verb == "launch")
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "frozen launch owner rules have no launch target",
                )
            })?;
        freeze_generation_owner_rules_tx(tx, parse_agent_id(agent)?, 0, Some(snapshot))?;
    }
    if principal == "owner" && !restart_resume {
        let first_message = match request.kind() {
            Launch | Send => Some(&command),
            Resume => linked_command.as_ref(),
            _ => None,
        };
        if let Some(input) = first_message {
            pin_first_owner_message_tx(tx, &input.id)?;
        }
    }
    Ok(Admission {
        command,
        linked_command,
        events,
        is_new: true,
    })
}

/// An applied reply blocks only the same (or an older) native offer.
pub(super) fn request_reply_blocked(
    connection: &Connection,
    agent: i64,
    generation: i64,
    request_id: &str,
    except_command: Option<&str>,
) -> Result<bool> {
    let mut stmt = connection
        .prepare(
            "SELECT state, outcome FROM commands
             WHERE target = ?1 AND generation = ?2 AND request_id = ?3
               AND state IN ('accepted', 'queued', 'dispatched', 'applied')
               AND (?4 IS NULL OR id != ?4)",
        )
        .map_err(sql_error!())?;
    let mut rows = db!(stmt.query(params![agent, generation, request_id, except_command]));
    let mut latest = None;
    while let Some(row) = db!(rows.next()) {
        let state: String = db!(row.get(0));
        if state != "applied" {
            return Ok(true);
        }
        let outcome: Option<String> = db!(row.get(1));
        let Some(decided) = outcome
            .and_then(|text| serde_json::from_str::<Value>(&text).ok())
            .and_then(|value| value["decided_offer_seq"].as_i64())
        else {
            return Ok(true);
        };
        latest = latest.max(Some(decided));
    }
    let Some(decided) = latest else {
        return Ok(false);
    };
    let current = load_pending_request(connection, agent, generation, request_id)?
        .filter(|(_, state)| state == "pending")
        .and_then(|(pending, _)| pending.details["offer_seq"].as_i64());
    Ok(current.is_none_or(|offer| decided >= offer))
}
