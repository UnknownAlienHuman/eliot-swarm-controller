use super::*;
use eliot_core::ErrorCode;
use eliot_core::{is_attachment_verb, is_request_reply_verb, is_start_verb};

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

pub(super) fn command_semantic_payload(request: &SubmitCommand, mut args: Value) -> Result<Value> {
    // The resolved Goal is daemon-owned. Replays still bind the original
    // explicit Goal fields and opt-out reason carried by the caller.
    if request.verb == "launch"
        && let Some(args) = args.as_object_mut()
    {
        args.remove(core::PROJECT_CHECK_GOAL_ARG);
        args.remove(core::PROJECT_POLICY_APPLIED_ARG);
    }
    let mut payload = json!({
        "target": request.target,
        "verb": request.verb,
        "args": args,
        "expected_generation": request.expected_generation,
        "expected_turn_id": request.expected_turn_id,
    });
    // Optional bindings join the digest only when present, so legacy
    // requests keep their retained bytes and bindings.
    if let Some(selector) = request.selector.as_deref() {
        payload["selector"] = Value::String(selector.to_owned());
    }
    if request.probe {
        payload["probe"] = Value::Bool(true);
    }
    if let Some(request_id) = request.request_id.as_deref() {
        payload["request_id"] = Value::String(request_id.to_owned());
    }
    if encode_json(&payload)?.len() > MAX_FRAME_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "command semantic request exceeds its bound",
        ));
    }
    Ok(payload)
}

pub(super) fn command_payload_digest(request: &SubmitCommand) -> Result<Vec<u8>> {
    if !request.args.is_object() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "command args must be a JSON object",
        ));
    }
    if request.verb != "attach" && encode_json(request)?.len() > MAX_FRAME_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "command request exceeds 1 MiB",
        ));
    }
    validate_ulid(&request.id)?;
    reject_shaped_command_args(&request.args)?;

    let mut semantic_args = if request.verb == "git.fetch" {
        serde_json::from_value::<core::api::FrozenGitFetch>(request.args.clone())
            .map_err(|_| Error::new(ErrorCode::Invalid, "git.fetch args must be a frozen intent"))?
            .binding_args()?
    } else if request.verb == "git.integrate" {
        serde_json::from_value::<core::api::FrozenGitIntegrate>(request.args.clone())
            .map_err(|_| {
                Error::new(
                    ErrorCode::Invalid,
                    "git.integrate args must be a frozen intent",
                )
            })?
            .binding_args()?
    } else {
        request.args.clone()
    };
    if request.verb == "attach" {
        semantic_args
            .as_object_mut()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "attach args must be an object"))?
            .remove("profile_snapshot");
    }
    if request.verb == "launch" {
        let args = semantic_args
            .as_object_mut()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?;
        args.remove("instruction_sources");
        args.remove(LAUNCH_SOURCE_RULES_ARG);
        args.remove(STAND_CHAT_PARENT_IDENTITY_ARG);
        if args.get("admission_mode").and_then(Value::as_str) == Some("arbitrated_direct") {
            args.remove("admission_mode");
        }
    }
    if request.verb == "launch"
        && semantic_args
            .get("profile_choice")
            .and_then(Value::as_object)
            .and_then(|choice| choice.get("source"))
            .and_then(Value::as_str)
            .is_some_and(|source| source.starts_with("settings.routing."))
    {
        let args = semantic_args
            .as_object_mut()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?;
        args.remove("profile_choice");
        args.remove("profile");
    }
    let semantic_payload = command_semantic_payload(request, semantic_args)?;
    canonical::digest(&semantic_payload)
}

pub(super) fn replay_command_binding(
    connection: &Connection,
    principal: &str,
    request: &SubmitCommand,
    payload_digest: &[u8],
) -> Result<Option<Admission>> {
    let Some((old_principal, old_method, old_digest)) = command_binding(connection, &request.id)?
    else {
        return Ok(None);
    };
    if old_principal != principal || old_method != COMMAND_METHOD || old_digest != payload_digest {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "command id is already bound to another principal, method, or payload",
        ));
    }
    let command = load_command(connection, &request.id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::Internal,
            "command binding exists without its command row",
        )
    })?;
    let linked_command = load_linked_command(connection, &request.id)?;
    Ok(Some(Admission {
        command,
        linked_command,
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
    payload_digest: &[u8],
    now: i64,
    derived_rule: bool,
    limits: core::api::HierarchyLimits,
) -> Result<Admission> {
    let selector = request.selector.as_deref().unwrap_or_default();
    if derived_rule {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "rule actions do not support selectors",
        ));
    }
    if request.target.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "a selector command takes no target",
        ));
    }
    if request.expected_generation.is_some()
        || request.expected_turn_id.is_some()
        || request.request_id.is_some()
        || request.probe
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "a selector command takes no generation, turn, request, or probe binding",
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
    hierarchy::admit_selector_expansion(tx, principal, &request, payload_digest, limits, now)
}

/// Shape bounds for `configure` values, mirroring the profile freeze
/// (`MAX_MODEL_LEN`, `MAX_EFFORT_LEN` in the daemon config): nonempty,
/// bounded, no control characters. Native catalog support is enforced at
/// the next turn, never here, and catalog failures never select another
/// model or account.
pub(super) const MAX_CONFIGURE_MODEL_LEN: usize = 256;
pub(super) const MAX_CONFIGURE_EFFORT_LEN: usize = 128;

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
    if value.trim().is_empty() || value.len() > max_len || value.chars().any(char::is_control) {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!("configure native {field} violates its shape bound"),
        ));
    }
    Ok(Some(value))
}

/// Authority-adjacent profile fields a `configure` must never touch.
/// Named here they are rejected outright (`not_allowed`); any other
/// unknown field is `unsupported`.
fn is_configure_authority_field(key: &str) -> bool {
    matches!(
        key,
        "permissions"
            | "approval"
            | "mcp"
            | "mcp_allow"
            | "env"
            | "literal_env"
            | "pass_env"
            | "inherit_env"
            | "secret_env_names"
            | "route"
            | "route_binding"
            | "account"
            | "provider"
            | "proxy"
            | "billing"
            | "catalog"
            | "quota"
            | "capacity"
            | "capacity_scopes"
            | "workspace"
            | "worktree"
            | "base"
            | "harness"
            | "profile"
            | "control"
            | "project"
            | "credential"
            | "token"
    )
}

fn configure_value(
    args: &Map<String, Value>,
    field: &str,
    max_len: usize,
) -> Result<Option<String>> {
    match args.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => {
            if value.trim().is_empty()
                || value.len() > max_len
                || value.chars().any(char::is_control)
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    format!("configure {field} must be a nonempty string within its bound"),
                ));
            }
            Ok(Some(value.clone()))
        }
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            format!("configure {field} must be a string"),
        )),
    }
}

/// Resolve one `configure` request against a frozen profile snapshot into
/// the retained requested values, the effective values the next native
/// turn carries, and the application point. Only `model` and `effort` are
/// supported; authority fields are rejected outright and anything else is
/// unsupported. Codex carries both as per-turn `turn/start` overrides;
/// Muse switches the live session model through `session/setModel` and
/// carries effort per turn; Claude switches the live session model
/// through the stream-json `set_model` control request between turns
/// (effort applies only at launch and is refused); OpenCode switches its
/// retained session model through the native `POST /api/session/{id}/model`
/// setter at configure time (effort has no native knob and is refused);
/// Antigravity switches `model` and `thought_level` through ACP
/// `session/set_config_option` at configure time; adapters without a
/// verified mechanism refuse the whole command. Shared by admission and by
/// the Router-side apply so both agree on what was requested and what
/// takes effect.
pub(super) fn resolve_configure(
    args: &Value,
    harness: &str,
    snapshot: &Value,
) -> Result<(Value, Value, &'static str)> {
    let args = args
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "configure args must be a JSON object"))?;
    for key in args.keys() {
        if is_configure_authority_field(key) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                format!("configure cannot change {key}; authority fields are rejected outright"),
            ));
        }
        if !matches!(key.as_str(), "model" | "effort") {
            return Err(Error::new(
                ErrorCode::Unsupported,
                format!("configure does not support {key}"),
            ));
        }
    }
    let model = configure_value(args, "model", MAX_CONFIGURE_MODEL_LEN)?;
    let effort = configure_value(args, "effort", MAX_CONFIGURE_EFFORT_LEN)?;
    if model.is_none() && effort.is_none() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "configure requires at least one of model or effort",
        ));
    }
    // One table shared with the `harness.models` readback, so a client can
    // disable exactly what admission refuses, with the same reason.
    let capabilities = eliot_core::api::HarnessCapabilities::for_harness(harness);
    let support = eliot_core::api::ConfigureSupport::from_capabilities(harness, capabilities);
    let refusal = match (&model, &effort) {
        (Some(_), _) if support.model_refusal.is_some() => support.model_refusal,
        (_, Some(_)) if support.effort_refusal.is_some() => support.effort_refusal,
        _ => None,
    };
    if let Some(reason) = refusal {
        return Err(Error::new(ErrorCode::Unsupported, reason));
    }
    if let Some(allowed) =
        eliot_core::api::HarnessCapabilities::of(harness).allowed_configure_efforts
        && let Some(effort) = effort.as_deref()
        && !allowed.contains(&effort)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            eliot_core::api::HarnessCapabilities::of(harness)
                .configure_invalid_effort
                .unwrap_or("effort is not a supported reasoning tier"),
        ));
    }
    let original_model = snapshot
        .get("model")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let original_effort = snapshot
        .get("effort")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let requested = json!({"model": model, "effort": effort});
    let effective = json!({
        "model": model.clone().or(original_model),
        "effort": effort.clone().or(original_effort),
    });
    Ok((requested, effective, "next_turn"))
}

/// Admit one `send` to its exact target, shared by the single-target path
/// and selector members (linked to their expansion parent afterwards).
pub(super) fn admit_send_member(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    payload_digest: &[u8],
    agent: &Agent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    provider_holds::require_model_unheld(tx, agent)?;
    let agent_num = parse_agent_id(&agent.id)?;
    if agent.archived {
        return Err(Error::new(
            ErrorCode::BadState,
            "archived Agents cannot receive input; unarchive the Agent first",
        ));
    }
    super::switch::require_switch_successor_accepting_input(tx, agent_num, agent.generation)?;
    super::launch_refusal::require_no_refused_launch_stop_in_flight(
        tx,
        agent_num,
        agent.generation,
    )?;
    if agent.generation == 0 || agent.state == AgentState::Created {
        return Err(Error::new(
            ErrorCode::BadState,
            "dispatch launch before submitting Agent input",
        ));
    }
    if agent.is_terminal() {
        return Err(Error::new(
            ErrorCode::BadState,
            format!(
                "cannot send to terminal Agent {}; inspect `swarm why {}` and, if its native session is retained, run `swarm resume {} \"<text>\"`; Resume starts a new generation and does not replay the previous prompt",
                agent.id, agent.id, agent.id
            ),
        ));
    }
    source_batches::require_stream_input(tx, agent, agent_num)?;
    let text = core::CommandText::required(&request.args)?.text;
    check_input(text)?;
    if request.args.get("context_items").is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "send context_items are reserved for Store-claimed system context",
        ));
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
    // Open wake sends carry explicit mail metadata and recheck the input gate.
    // Ordinary sends skip this check.
    let open_notice: Option<String> = tx
        .query_row(
            "SELECT open_notice_command FROM mail_notices WHERE recipient = ?1",
            params![agent_num],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()
        .map_err(sql_error!())?
        .flatten();
    if open_notice.as_deref() == Some(request.id.as_str()) {
        if request.args["notice_kind"].as_str() != Some("mail") {
            return Err(Error::new(
                ErrorCode::Invalid,
                "notice send requires notice_kind mail",
            ));
        }
        if matches!(agent.state, AgentState::Busy | AgentState::Waiting)
            || has_pending_send_input(tx, agent_num, agent.generation)?
            || has_unknown_gate(tx, agent_num)?
        {
            return Err(Error::new(
                ErrorCode::Suppressed,
                "notice deferred while recipient input is pending",
            ));
        }
    }
    let ready = send_input_gate_open(tx, agent_num, agent.generation)?
        && earliest_pending_send(tx, agent_num, agent.generation)?.is_none();
    let state = if ready {
        CommandState::Accepted
    } else {
        CommandState::Queued
    };
    events.push(admit_command(
        tx,
        &CommandInsert {
            state,
            ..CommandInsert::admitted(
                principal,
                request,
                payload_digest,
                (agent_num, agent.generation),
                now,
            )
        },
        json!({"command_id": request.id, "verb": "send"}),
    )?);
    events.extend(provider_holds::admit_send_tx(
        tx,
        agent,
        &request.id,
        request.probe,
        None,
        now,
    )?);
    Ok(())
}

/// Admit one `stop` to its exact target, shared by the single-target path
/// and selector members (linked to their expansion parent afterwards).
pub(super) fn admit_stop_member(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    payload_digest: &[u8],
    agent: &Agent,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let agent_num = parse_agent_id(&agent.id)?;
    core::StopCommandArgs::read(&request.args)?;
    check_rpc_frame(
        "agent.stop",
        &json!({
            "agent_id": agent.id,
            "generation": agent.generation,
            "command_id": request.id,
        }),
    )?;
    events.push(admit_command(
        tx,
        &CommandInsert::admitted(
            principal,
            request,
            payload_digest,
            (agent_num, agent.generation),
            now,
        ),
        json!({"command_id": request.id, "verb": "stop"}),
    )?);
    super::wakes::cancel_unsubmitted_wakes_on_stop(tx, agent_num, agent.generation, now)?;
    Ok(())
}

/// Opening gates shared by every verb: principal and shape bounds, payload
/// digest, same-ID replay, write conflicts, carried bindings, and ID age.
/// Returns the digest with any replayed admission.
fn submit_head_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    now: i64,
    derived_rule: bool,
) -> Result<(Vec<u8>, Option<Admission>)> {
    require_nonempty(principal, "principal")?;
    if request.verb == "run" && !derived_rule {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "run commands must be admitted by an event-rule firing",
        ));
    }
    if !derived_rule
        && request
            .args
            .get("assignment")
            .and_then(|assignment| assignment.get("include"))
            .is_some()
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "brief inclusion requires an Owner timer run",
        ));
    }
    if !request.args.is_object() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "command args must be a JSON object",
        ));
    }
    if request.probe && request.verb != "send" {
        return Err(Error::new(
            ErrorCode::BadState,
            "provider probes are allowed only for SEND commands",
        ));
    }
    // Bound durable admission data here. Host checks the completed start
    // frame, including runtime environment and source state, before writing.
    let payload_digest = command_payload_digest(request)?;
    if let Some(admission) = replay_command_binding(tx, principal, request, &payload_digest)? {
        return Ok((payload_digest, Some(admission)));
    }
    super::wakes::require_wake_delivery_command(tx, principal, request)?;
    if write_exists(tx, &request.id)? {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "mutation id is already used by another write",
        ));
    }
    // Completion-digest registrations reserve the shared mutation-id
    // namespace symmetrically to commands and writes: only the exact
    // registered digest-delivery conversion (through
    // `mail_send_digest_delivery`) may reuse the id. Without this gate an
    // ordinary command admitted under a pending digest id would poison the
    // later delivery with `command_binding`.
    if digest_id_bound(tx, &request.id)? {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "command id is already used by a completion digest",
        ));
    }
    if matches!(request.verb.as_str(), "launch" | "attach")
        && request
            .args
            .get("profile_snapshot")
            .is_some_and(|snapshot| snapshot.get("native_store_binding").is_some())
        && !(request.verb == "launch"
            && hierarchy::admission_allows_carried_parent_binding(tx, principal, &request.args)?)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "omit profile_snapshot with native_store_binding; the daemon freezes it at launch dispatch (Agent child launches omit profile_snapshot and name a parent or child_profiles profile)",
        ));
    }
    // The internal attention verb carries deterministic mutation ids derived
    // from the retained loss evidence (like rule-derived ids), so its age is
    // the evidence's age, not a replay signal. Retained bindings still replay
    // before this check; see `commit_attention_event_applied`.
    if !derived_rule && request.verb != "attention.emit" {
        validate_external_call_id(tx, &request.id, now)?;
    }
    Ok((payload_digest, None))
}

/// Target and preparation guards shared by every non-selector verb:
/// observer control for concrete targets and frozen workspace input.
fn submit_target_guards_tx(
    tx: &Transaction<'_>,
    request: &SubmitCommand,
    preparation: &Option<WorkspacePreparationInput>,
) -> Result<()> {
    if !is_attachment_verb(request.verb.as_str())
        && let Some(target) = request.target.as_deref()
        && let Some(agent) = load_agent_by_num(tx, parse_agent_id(target)?)?
    {
        observer::require_controlled(&agent)?;
    }
    if let Some(input) = preparation {
        if !is_start_verb(request.verb.as_str()) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "workspace preparation requires launch or resume",
            ));
        }
        workspace::validate_workspace_input(input)?;
    } else if request.verb == "launch"
        && request
            .args
            .get("worktree")
            .is_some_and(|value| !value.is_null())
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "worktree launch requires frozen preparation",
        ));
    }
    Ok(())
}

/// Reject any Agent binding on a targetless command with the caller's message.
fn require_no_agent_bindings(
    request: &SubmitCommand,
    preparation: &Option<WorkspacePreparationInput>,
    message: &str,
) -> Result<()> {
    if preparation.is_some() {
        return Err(Error::new(ErrorCode::Invalid, message));
    }
    request.validate_no_agent_bindings(message)
}

/// Record a validated targetless command and its admission event.
fn admit_targetless_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    payload_digest: &[u8],
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<String>> {
    events.push(admit_command(
        tx,
        &CommandInsert::targetless_admitted(principal, request, payload_digest, now),
        json!({"command_id": request.id, "verb": request.verb}),
    )?);
    Ok(None)
}

/// Admit one targetless `git.fetch`: no Agent bindings, frozen intent only.
fn admit_git_fetch_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    payload_digest: &[u8],
    preparation: &Option<WorkspacePreparationInput>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<String>> {
    require_no_agent_bindings(
        request,
        preparation,
        "git.fetch is a targetless command without Agent bindings",
    )?;
    let frozen = projects::decode_frozen_git_fetch(&request.args)?;
    projects::validate_git_fetch_intent_tx(tx, principal, &frozen)?;
    admit_targetless_tx(tx, principal, request, payload_digest, now, events)
}

/// Admit one targetless local branch integration with frozen ref and caller bindings.
fn admit_git_integrate_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    payload_digest: &[u8],
    preparation: &Option<WorkspacePreparationInput>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<String>> {
    if request.selector.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "git.integrate cannot use a selector",
        ));
    }
    require_no_agent_bindings(
        request,
        preparation,
        "git.integrate is a targetless command without Agent command bindings",
    )?;
    let frozen = projects::decode_frozen_git_integrate(&request.args)?;
    projects::validate_git_integrate_intent_tx(tx, principal, &frozen)?;
    admit_targetless_tx(tx, principal, request, payload_digest, now, events)
}
/// Admit one rule-derived `mail.send`/`var.set` definition.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
fn admit_rule_action_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    payload_digest: &[u8],
    preparation: &Option<WorkspacePreparationInput>,
    now: i64,
    derived_rule: bool,
    events: &mut Vec<Event>,
) -> Result<Option<String>> {
    if !derived_rule {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "mail.send/var.set commands must be admitted by an event-rule firing",
        ));
    }
    require_no_agent_bindings(
        request,
        preparation,
        "mail.send/var.set are targetless commands without Agent bindings",
    )?;
    if request.verb == "mail.send" {
        let definition =
            serde_json::from_value::<core::api::MailDefinitionArgs>(request.args.clone())
                .map_err(|_| Error::new(ErrorCode::Invalid, "mail.send definition is malformed"))?;
        definition.validate().map_err(|error| {
            Error::new(
                error.code.clone(),
                format!("mail.send definition invalid: {}", error.message),
            )
        })?;
        Store::validate_rule_mail_definition_tx(tx, principal, &definition).map_err(|error| {
            Error::new(
                error.code.clone(),
                format!("mail.send {}: {}", error.code, error.message),
            )
        })?;
    } else {
        let definition =
            serde_json::from_value::<core::api::VarDefinitionArgs>(request.args.clone())
                .map_err(|_| Error::new(ErrorCode::Invalid, "var.set definition is malformed"))?;
        definition.validate().map_err(|error| {
            Error::new(
                error.code.clone(),
                format!("var.set definition invalid: {}", error.message),
            )
        })?;
        Store::validate_rule_var_definition_tx(principal, &definition).map_err(|error| {
            Error::new(
                error.code.clone(),
                format!("var.set {}: {}", error.code, error.message),
            )
        })?;
    }
    admit_targetless_tx(tx, principal, request, payload_digest, now, events)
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
    payload_digest: &[u8],
    preparation: &Option<WorkspacePreparationInput>,
    now: i64,
    limits: core::api::HierarchyLimits,
    linked_switch_launch: bool,
    events: &mut Vec<Event>,
) -> Result<Option<String>> {
    if request.target.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "launch does not take a target",
        ));
    }
    if request.request_id.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "launch does not take a native request id",
        ));
    }
    if request.expected_turn_id.is_some()
        || request
            .expected_generation
            .is_some_and(|expected| expected != 0)
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "a new launch starts from generation 0",
        ));
    }
    let parent_link = hierarchy::resolve_launch_parent(tx, principal, &request.args)?;
    if let Some(parent) = parent_link.as_ref() {
        hierarchy::check_child_fanout(tx, parent, limits)?;
    }
    use eliot_core::api::LaunchCommandArgs;
    let launch = LaunchCommandArgs::read(&request.args)?;
    let chat = launch.chat.unwrap_or(false);
    let provider_probe_scope = launch.provider_probe.as_deref();
    let provider_probe = provider_probe_scope.is_some();
    if request.args.get(core::PROVIDER_PROBE_LAUNCH_ARG).is_some() && !provider_probe {
        return Err(Error::new(
            ErrorCode::Invalid,
            "provider probe launch marker must name its frozen provider scope",
        ));
    }
    let inherited_chat = parent_link.as_ref().is_some_and(|parent| parent.chat);
    // A switch that continues a projectless source keeps the blank source
    // namespace on B. Only the switch worker sets this flag after
    // preparation; callers cannot forge it through `reject_launch_derived_keys`.
    let switch_blank_scope = launch.switch_blank_scope == Some(true);
    let scope = match parent_link.as_ref() {
        Some(parent) => parent.project_scope.clone(),
        None if principal == "owner" && (chat || switch_blank_scope) => String::new(),
        None => LaunchCommandArgs::required_text(launch.project.as_deref(), "project")?.to_owned(),
    };
    let project = match parent_link.as_ref() {
        Some(parent) => parent.project.clone(),
        None if chat => scope.clone(),
        None => LaunchCommandArgs::optional_text(
            launch.registered_project.as_deref(),
            &request.args,
            "registered_project",
        )?
        .map(str::to_owned)
        .unwrap_or_else(|| scope.clone()),
    };
    let project_scope = (scope != project).then_some(&scope);
    let harness =
        LaunchCommandArgs::required_text(launch.harness.as_deref(), "harness")?.to_owned();
    if !eliot_core::api::is_supported_harness(&harness) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            format!("unsupported launch harness {harness}"),
        ));
    }
    let profile =
        LaunchCommandArgs::required_text(launch.profile.as_deref(), "profile")?.to_owned();
    let profile_snapshot = match request.args.get("profile_snapshot") {
        Some(Value::Object(_)) => request.args["profile_snapshot"].clone(),
        Some(_) => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "args.profile_snapshot must be a JSON object",
            ));
        }
        None => {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("the {harness} harness requires a frozen profile_snapshot"),
            ));
        }
    };
    let has_selection = launch.has_selection();
    if let Some(parent) = parent_link
        .as_ref()
        .filter(|parent| parent.launched_by_agent)
    {
        if profile == parent.profile {
            if (has_selection
                || profile_snapshot.get("launch_selection").is_some()
                || parent.profile_snapshot.get("launch_selection").is_some())
                && profile_snapshot
                    != hierarchy::inherited_launch_snapshot(&parent.profile_snapshot, &launch)?
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "child launch selectors differ from its frozen delegated profile",
                ));
            }
        } else if has_selection {
            let mut saved = profile_snapshot.clone();
            LaunchCommandArgs::restore_saved_selectors(&mut saved);
            launch.check_delegated_selectors(&saved)?;
        }
    }
    if (has_selection && profile_snapshot.get("launch_selection").is_some())
        || launch.profile_model.is_some()
        || (has_selection
            && parent_link
                .as_ref()
                .is_some_and(|parent| parent.launched_by_agent))
    {
        if !(principal == "owner" && parent_link.is_none()
            || parent_link
                .as_ref()
                .is_some_and(|parent| parent.launched_by_agent))
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "saved launch selection requires a parentless Owner or an authorized Agent",
            ));
        }
        if launch
            .selected_model()
            .is_some_and(|model| profile_snapshot["model"].as_str() != Some(model))
            || launch
                .effort
                .as_deref()
                .is_some_and(|effort| profile_snapshot["effort"].as_str() != Some(effort))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "launch selectors do not match the frozen profile",
            ));
        }
    }
    let encoded_profile_snapshot = encode_json(&profile_snapshot)?;
    let workspace = match preparation {
        Some(input) => {
            // The frozen preparation belongs to the launch scope, or to the
            // registered project a switch worker resolved for a continue: the
            // registration is daemon-frozen beside the launch selectors, and
            // callers cannot forge it through `reject_launch_derived_keys`.
            // The workspace record keeps the canonical checkout; the project
            // ID travels separately in `registered_project`.
            let agent_parent = parent_link
                .as_ref()
                .filter(|parent| parent.launched_by_agent);
            let registered = match agent_parent {
                Some(parent) => Some(parent.project.clone()),
                None => LaunchCommandArgs::optional_text(
                    launch.registered_project.as_deref(),
                    &request.args,
                    "registered_project",
                )?
                .map(str::to_owned),
            };
            let registration = registered
                .as_deref()
                .filter(|id| !id.is_empty())
                .map(|id| projects::project_registration_tx(tx, id))
                .transpose()?
                .flatten();
            let mut matches = input.project == scope
                || Some(input.project.as_str()) == registered.as_deref()
                || registration.as_ref().is_some_and(|registered| {
                    core::workspace_path_key(&input.project)
                        == core::workspace_path_key(&registered.checkout)
                });
            if let Some(parent) = agent_parent {
                let managed = parent
                    .workspace
                    .as_deref()
                    .map(|path| workspace::load_workspace_by_path(tx, path))
                    .transpose()?
                    .flatten();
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
                    return Err(Error::new(
                        ErrorCode::NotAllowed,
                        "child worktree repository differs from the parent's retained repository",
                    ));
                }
                if let Some(managed) = managed.filter(|_| registration.is_none()) {
                    matches |= core::workspace_path_key(&input.project)
                        == core::workspace_path_key(&managed.repo_path);
                }
            }
            if !matches {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "workspace project differs from launch",
                ));
            }
            input.worktree_path.clone()
        }
        None => {
            LaunchCommandArgs::required_text(launch.workspace.as_deref(), "workspace")?.to_owned()
        }
    };
    if preparation.is_some() && workspace::load_workspace_by_path(tx, &workspace)?.is_some() {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "worktree path is already managed",
        ));
    }
    workspace::require_managed_path_ready(tx, &workspace)?;
    work_truth::require_no_checkpoint_restore(tx, &workspace)?;
    if !linked_switch_launch {
        let audit_owner = goals::audit_launch_checkout_owner_tx(
            tx,
            &request.args,
            &request.id,
            Some(&workspace),
        )?;
        switch::require_checkout_owner_tx(tx, Some(&workspace), audit_owner)?;
    }
    if request.args.get("prompt").is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "use args.text for the linked launch input",
        ));
    }
    let text = LaunchCommandArgs::optional_text(launch.text.as_deref(), &request.args, "text")?;
    if let Some(text) = text {
        require_nonempty(text, "args.text")?;
        check_input(text)?;
    }
    let control = hierarchy::control_from_snapshot(&profile_snapshot)?;
    let (parent_num, depth) = match parent_link.as_ref() {
        Some(parent) => (Some(parent.num), parent.depth.saturating_add(1)),
        None => (None, 0),
    };
    // Record the actual freeze decision, not an inferred resemblance: the
    // snapshot is inherited only when an Agent launches its own child and
    // reuses the parent's frozen snapshot verbatim. An Owner launch that
    // resolves the same profile, or a child on an allowed different
    // profile, freezes fresh and is not inherited.
    let profile_inherited = parent_link.as_ref().is_some_and(|parent| {
        parent.launched_by_agent && profile_snapshot == parent.profile_snapshot
    });
    let policy_applied = match request.args.get(core::PROJECT_POLICY_APPLIED_ARG) {
        None => false,
        Some(Value::Bool(true)) => true,
        _ => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "project policy applied marker must be true",
            ));
        }
    };
    let policy_opt_out_reason =
        LaunchCommandArgs::optional_text(launch.no_policy.as_deref(), &request.args, "no_policy")?;
    if let Some(reason) = policy_opt_out_reason
        && !core::api::valid_project_policy_opt_out_reason(reason)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid project policy opt-out reason",
        ));
    }
    if policy_opt_out_reason.is_some() && principal != "owner" {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "only the Owner can grant a project policy opt-out",
        ));
    }
    if policy_applied && policy_opt_out_reason.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "a project launch cannot apply policy and opt out",
        ));
    }
    if (policy_applied || policy_opt_out_reason.is_some())
        && !db!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM project_registrations WHERE id = ?1)",
            [&project],
            |row| row.get::<_, bool>(0),
        ))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "project policy requires a registered project",
        ));
    }
    db!(tx.execute(
        "INSERT INTO agents(generation, project, harness, profile,
                                profile_snapshot, workspace, state,
                                parent, depth, control, profile_inherited,
                                created_at, updated_at, project_scope, policy_applied, policy_opt_out_reason)
             VALUES (0, ?1, ?2, ?3, ?4, ?5, 'created', ?6, ?7, ?8, ?9, ?10, ?10, ?11, ?12, ?13)",
        params![
            project,
            harness,
            profile,
            encoded_profile_snapshot,
            workspace,
            parent_num,
            depth,
            control,
            i64::from(profile_inherited),
            now,
            project_scope,
            policy_applied,
            policy_opt_out_reason,
        ],
    ));
    let agent_num = tx.last_insert_rowid();
    if inherited_chat {
        db!(tx.execute("UPDATE agents SET chat=1 WHERE id=?1", [agent_num]));
    }
    if chat {
        if principal != "owner" || parent_link.is_some() || preparation.is_some() {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "private chat launch is owner-only without a parent or worktree",
            ));
        }
        // Agent ids restart at a1 in every data dir while the default chat
        // root is specific to each data dir, so the Agent id alone
        // collides. The admitting command id is unique and replays to the
        // same path for the same command.
        let path = std::path::Path::new(&workspace).join(format!(
            "{}-{}",
            format_agent_id(agent_num),
            request.id.to_ascii_lowercase()
        ));
        db!(tx.execute(
            "UPDATE agents SET chat=1,workspace=?1 WHERE id=?2",
            params![path.to_string_lossy(), agent_num]
        ));
    }
    if let Some(choice) = &launch.profile_choice {
        if choice.profile.as_deref() != Some(profile.as_str()) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "routing decision differs from launch profile",
            ));
        }
        db!(tx.execute(
            "UPDATE agents SET profile_choice=?1 WHERE id=?2",
            params![encode_json(choice)?, agent_num]
        ));
    }
    let project_check_default = request.args.get(core::PROJECT_CHECK_GOAL_ARG).is_some()
        && request.args.get("no_policy").is_none()
        && request.args.pointer("/goal/check").is_none()
        && request.args.pointer("/assignment/goal/check").is_none();
    if let Some((goal, cause)) = assignment::record_admission_tx(tx, principal, request, now)? {
        // A first launch starts generation 1; its Goal binds to it now.
        goals::install_assignment_goal_tx(
            tx,
            agent_num,
            1,
            &goal,
            cause,
            project_check_default,
            now,
        )?;
    } else if let Some(goal) = assignment::launch_goal(request)? {
        // Launch Goals without a folder assignment bind the same way.
        goals::install_assignment_goal_tx(
            tx,
            agent_num,
            1,
            &goal,
            core::EventCause {
                command_id: request.id.clone(),
                rule: None,
                depth: 0,
                remote_call: None,
            },
            project_check_default,
            now,
        )?;
    }
    let root_num = parent_link
        .as_ref()
        .map_or(agent_num, |parent| parent.root_num);
    db!(tx.execute(
        "UPDATE agents SET root = ?1 WHERE id = ?2",
        params![root_num, agent_num],
    ));
    let agent_id = format_agent_id(agent_num);
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::Internal, "new launch Agent disappeared"))?;
    let probe_linked_send = if provider_probe {
        if principal != "owner"
            || !chat
            || parent_num.is_some()
            || preparation.is_some()
            || text != Some(core::PROVIDER_PROBE_PROMPT)
            || request
                .args
                .get("registered_project")
                .is_some_and(|value| !value.is_null())
        {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "provider probes require an isolated daemon-owned chat launch",
            ));
        }
        if let Some(scope) = provider_probe_scope {
            provider_holds::require_automatic_probe_due_tx(tx, &agent, scope, now)?;
        }
        true
    } else {
        provider_holds::launch_probe(tx, &agent, text.as_ref().map(|_| now))?
    };
    if request
        .args
        .get(project_assignment::MANAGER_LAUNCH_ARG)
        .is_some()
    {
        if principal != "owner" || parent_num.is_some() || chat {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "manager launch must be an Owner root launch",
            ));
        }
        // A managed manager launch carries its frozen worktree preparation
        // (or an explicit adoption recorded beside it): the same transaction
        // reserves the assignment, the workspace row and capacity together.
        project_assignment::reserve_launch(tx, &project, agent_num, &request.id)?;
    }
    let command = CommandInsert::admitted(principal, request, payload_digest, (agent_num, 0), now);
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
    if launch.owner_override == Some(true) && principal == "owner" {
        accepted_data["admission_mode"] = json!("owner_override");
    } else if let Some(mode @ ("arbitrated" | "arbitrated_direct")) =
        launch.admission_mode.as_deref()
    {
        accepted_data["admission_mode"] = json!(mode);
    }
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
        let (linked_id, event) = admit_linked_send(
            tx,
            principal,
            &request.id,
            (agent_num, 1),
            text,
            probe_linked_send,
            now,
        )?;
        events.push(event);
        if probe_linked_send {
            events.extend(provider_holds::admit_send_tx(
                tx,
                &agent,
                &linked_id,
                true,
                Some(1),
                now,
            )?);
        }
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
    payload_digest: &[u8],
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if request.request_id.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "send and stop do not take a native request id",
        ));
    }
    let target = request
        .target
        .as_deref()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "send and stop require an Agent target"))?;
    let agent_num = parse_agent_id(target)?;
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("Agent {target} was not found")))?;
    require_expected_generation(request.expected_generation, agent.generation)?;
    if let Some(expected_turn) = request.expected_turn_id.as_deref() {
        let turn = if principal == "owner" && request.verb == "stop" {
            owner_control_turn(tx, &agent)?
        } else {
            agent.active_turn.clone()
        };
        if turn.as_deref() != Some(expected_turn) {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "expected turn does not match the current Agent turn",
            ));
        }
    }
    if request.verb == "send" {
        admit_send_member(tx, principal, request, payload_digest, &agent, now, events)?;
    } else {
        admit_stop_member(tx, principal, request, payload_digest, &agent, now, events)?;
    }
    Ok(())
}

/// Reuse ordinary Resume admission for a direct send to an eligible retained
/// terminal session. The original send digest and ID stay bound to the caller's
/// request; the persisted command becomes a Resume with one linked fresh SEND.
fn prepare_implicit_resume_send_tx(
    tx: &Transaction<'_>,
    request: &mut SubmitCommand,
) -> Result<bool> {
    if request.verb != "send" || request.selector.is_some() {
        return Ok(false);
    }
    let Some(target) = request.target.as_deref() else {
        return Ok(false);
    };
    let agent_num = parse_agent_id(target)?;
    let Some(agent) = load_agent_by_num(tx, agent_num)? else {
        return Ok(false);
    };
    provider_holds::require_model_unheld(tx, &agent)?;
    if !matches!(agent.state, AgentState::Lost | AgentState::Stopped)
        || request.args.get("notice_kind").is_some()
    {
        return Ok(false);
    }

    if request.probe {
        return Err(implicit_resume_guidance(
            Error::new(
                ErrorCode::Unsupported,
                "provider probes cannot be combined with implicit resume",
            ),
            &agent.id,
        ));
    }
    if !super::pending_command_ids(tx, agent_num, agent.generation)?.is_empty()
        || super::has_unknown_gate(tx, agent_num)?
    {
        return Err(implicit_resume_guidance(
            Error::new(
                ErrorCode::BadState,
                "unresolved command or turn work blocks automatic resume",
            ),
            &agent.id,
        ));
    }

    request.verb = "resume".to_owned();
    Ok(true)
}

fn implicit_resume_guidance(mut error: Error, agent: &str) -> Error {
    error.message = Box::new(format!(
        "cannot continue terminal Agent {agent} for this send: {}; inspect `swarm why {agent}` and, once the retained session and work gates are clear, run `swarm resume {agent} \"<text>\"` or retry `swarm send {agent} \"<text>\"`; the interrupted prompt is never replayed",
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
    payload_digest: &[u8],
    now: i64,
    events: &mut Vec<Event>,
    manager_cleanup: Option<(&str, &str)>,
) -> Result<()> {
    let target = request
        .target
        .as_deref()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "worktree.remove requires an Agent"))?;
    let agent_num = parse_agent_id(target)?;
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "workspace owner was not found"))?;
    let args = request.args.as_object().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "worktree.remove arguments must be an object",
        )
    })?;
    let expected_tip = args.get("expected_tip");
    let observe_missing = args.get("observe_missing");
    let refused_launch = args.get("refused_launch_command");
    let cleanup_mode = args.get("cleanup_mode");
    if request.request_id.is_some()
        || request.expected_turn_id.is_some()
        || request
            .expected_generation
            .is_some_and(|expected| expected != agent.generation)
        || args.keys().any(|key| {
            !matches!(
                key.as_str(),
                "expected_tip" | "observe_missing" | "refused_launch_command" | "cleanup_mode"
            )
        })
        || observe_missing.is_some_and(|value| {
            value != &Value::Bool(true) || (principal != "owner" && manager_cleanup.is_none())
        })
        || refused_launch.is_some_and(|value| {
            !value.is_string() || principal != "owner" || observe_missing.is_some()
        })
        || expected_tip.is_some_and(|tip| !tip.as_str().is_some_and(eliot_core::api::is_git_oid))
        || cleanup_mode.is_some_and(|mode| {
            !matches!(mode.as_str(), Some("automatic" | "automatic_early"))
                || principal != "owner"
                || request.expected_generation != Some(agent.generation)
                || expected_tip.is_none()
                || observe_missing.is_some()
                || refused_launch.is_some()
                || (mode == "automatic_early" && agent.state != AgentState::Stopped)
        })
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "invalid worktree.remove binding or arguments",
        ));
    }
    let workspace = workspace::load_workspace(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "Agent has no managed worktree"))?;
    if let Some(command_id) = refused_launch.and_then(Value::as_str) {
        super::launch_refusal::require_refused_launch_removal(
            tx,
            &agent,
            command_id,
            expected_tip.and_then(Value::as_str),
        )?;
    }
    if observe_missing.is_some()
        && tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM commands
                 WHERE target = ?1 AND generation = ?2 AND verb = 'worktree.remove'
                   AND (state IN ('accepted', 'queued', 'dispatched', 'unknown')
                        OR (created_at >= ?3 AND json_extract(args, '$.observe_missing') = 1)))",
                params![agent_num, agent.generation, now.saturating_sub(300_000)],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql_error!())?
    {
        return Err(Error::new(
            ErrorCode::Busy,
            "worktree removal is pending or missing-directory reconciliation was attempted recently",
        ));
    }
    if let Some(command_id) = workspace::workspace_removal_fence_tx(tx, agent_num, &workspace)? {
        return Err(Error::new(
            ErrorCode::PriorCleanupAttempt,
            format!(
                "worktree removal {command_id} is already pending or unresolved for this workspace scope"
            ),
        ));
    }
    workspace::require_workspace_removable(tx, &agent, &workspace, now, refused_launch.is_some())?;
    let mut args = json!({"target_generation": workspace.target_generation});
    if let Some(tip) = expected_tip {
        args["expected_tip"] = tip.clone();
    }
    if observe_missing.is_some() {
        args["observe_missing"] = Value::Bool(true);
    }
    if let Some(command_id) = refused_launch {
        args["refused_launch_command"] = command_id.clone();
    }
    if let Some(mode) = cleanup_mode {
        args["cleanup_mode"] = mode.clone();
    }
    if let Some((apply_id, artifact_id)) = manager_cleanup {
        args["manager_cleanup"] = json!({"apply_id": apply_id, "artifact_id": artifact_id});
    }
    events.push(admit_command(
        tx,
        &CommandInsert {
            args: &args,
            ..CommandInsert::admitted(
                principal,
                request,
                payload_digest,
                (agent_num, agent.generation),
                now,
            )
        },
        json!({"command_id": request.id, "verb": "worktree.remove"}),
    )?);
    Ok(())
}

/// Source checks shared with an Owner wait that offers a plain Resume.
pub(super) fn require_resume_admission_tx(
    tx: &Transaction<'_>,
    agent: &Agent,
    request: &SubmitCommand,
    explicit_owner_resume: bool,
) -> Result<()> {
    let agent_num = parse_agent_id(&agent.id)?;
    super::native_session_failure::require_usable(tx, agent)?;
    provider_holds::require_model_unheld(tx, agent)?;
    if agent.archived && !explicit_owner_resume {
        return Err(Error::new(
            ErrorCode::BadState,
            "archived Agents cannot be resumed; unarchive the Agent first",
        ));
    }
    handoff::require_not_handed_off(tx, agent_num)?;
    switch::require_no_active_checkout_switch(tx, agent_num)?;
    switch::require_checkout_owner_tx(tx, agent.workspace.as_deref(), Some(agent_num))?;
    cleanup::require_no_cleanup_attempt(tx, agent)?;
    if let Some(path) = &agent.workspace {
        workspace::require_managed_path_ready(tx, path)?;
        work_truth::require_no_checkpoint_restore(tx, path)?;
    }
    if !eliot_core::api::is_supported_harness(&agent.harness) {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "resume is only supported for Codex, Muse, Claude, OpenCode, or Antigravity Agents with a retained native subject",
        ));
    }
    require_expected_generation(request.expected_generation, agent.generation)?;
    if request.expected_turn_id.is_some() {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "resume cannot target an active turn",
        ));
    }
    if request.request_id.is_some() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "resume does not take a native request id",
        ));
    }
    if !matches!(
        agent.state,
        AgentState::Stopped | AgentState::Failed | AgentState::Lost
    ) || agent.active_turn.is_some()
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "resume requires a stopped, failed, or lost Agent with no active turn",
        ));
    }
    require_resolved_start(tx, agent_num)?;
    if has_pending_resume_tx(tx, agent_num, agent.generation, &request.id)? {
        return Err(Error::new(
            ErrorCode::BadState,
            "a pending resume already targets this Agent generation",
        ));
    }
    if stop_fences_resume_tx(tx, agent_num, agent.generation)? {
        return Err(Error::new(
            ErrorCode::BadState,
            "a dispatched Stop, or an unknown Stop without proven owned exit, still targets this Agent generation",
        ));
    }
    if [&agent.native_scope, &agent.native_ref]
        .iter()
        .any(|value| value.as_deref().is_none_or(|value| value.trim().is_empty()))
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "resume requires a retained native_scope and native_ref",
        ));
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
    payload_digest: &[u8],
    continuation_text: Option<&str>,
    explicit_owner_resume: bool,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<Option<String>> {
    let target = request
        .target
        .as_deref()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "resume requires an Agent target"))?;
    let agent_num = parse_agent_id(target)?;
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("Agent {target} was not found")))?;
    require_resume_admission_tx(tx, &agent, request, explicit_owner_resume)?;
    if continuation_text.is_none()
        && request
            .args
            .as_object()
            .is_some_and(|args| args.keys().any(|key| key != "text"))
    {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "resume accepts only new linked input text; profile and subject are retained",
        ));
    }
    let (text, resume_args) = if let Some(text) = continuation_text {
        if principal != "owner" || request.expected_generation != Some(agent.generation) {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "continuation Resume requires the Owner and exact generation",
            ));
        }
        let args = core::ResumeContinuationArgs::read(&request.args)?;
        if args.continue_from_stop.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "continue_from_stop must be a non-empty string",
            ));
        }
        handoff::continuation_stop_turn_tx(
            tx,
            &agent.id,
            agent.generation,
            args.continue_from_stop,
        )?;
        (Some(text.to_owned()), json!(args))
    } else {
        (
            core::ResumeCommandArgs::read(&request.args)?
                .text
                .map(str::to_owned),
            json!({}),
        )
    };
    if let Some(text) = &text {
        require_nonempty(text, "args.text")?;
        check_input(text)?;
        provider_holds::require_unheld_tx(tx, &agent)?;
    }
    projects::validate_project_resume_action_tx(
        tx,
        principal,
        &agent.id,
        agent.generation,
        request.expected_generation,
        text.is_some(),
    )?;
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
            ..CommandInsert::admitted(
                principal,
                request,
                payload_digest,
                (agent_num, agent.generation),
                now,
            )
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
            false,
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
    payload_digest: &[u8],
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if request.selector.is_some()
        || request.expected_turn_id.is_some()
        || request.request_id.is_some()
        || request.probe
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "configure takes only a target and an optional generation binding",
        ));
    }
    let target = request
        .target
        .as_deref()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "configure requires an Agent target"))?;
    let agent_num = parse_agent_id(target)?;
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("Agent {target} was not found")))?;
    require_expected_generation(request.expected_generation, agent.generation)?;
    if principal != "owner" {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "configure requires the Owner principal",
        ));
    }
    let task_configure_id: bool = db!(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM task_admissions WHERE id=?1 AND method='task.configure')",
        [&request.id],
        |row| row.get(0),
    ));
    if task_configure_id {
        return Err(Error::new(
            ErrorCode::IdConflict,
            "Operation ID is already bound to a Task configure",
        ));
    }
    if agent.generation < 1
        || agent.is_terminal()
        || !matches!(
            agent.state,
            AgentState::Idle | AgentState::Busy | AgentState::Waiting
        )
    {
        return Err(Error::new(
            ErrorCode::BadState,
            "configure requires a live Agent generation with a native session",
        ));
    }
    // Validate the requested fields and harness support now; the
    // overlay itself is stored by the Router after dispatch, which
    // settles the command applied only once the values are stored.
    let _ = resolve_configure(&request.args, &agent.harness, &agent.profile_snapshot)?;
    if eliot_core::api::configure_uses_native_session(&agent.harness, &request.args) {
        if eliot_core::api::HarnessCapabilities::of(&agent.harness).configure_requires_idle_turn
            && agent.active_turn.is_some()
        {
            return Err(Error::new(
                ErrorCode::Busy,
                "Agent already has an active turn; configure the model between turns",
            ));
        }
        if has_pending_send_input(tx, agent_num, agent.generation)? {
            return Err(Error::new(
                ErrorCode::Busy,
                "native configure requires no pending input; retry between turns",
            ));
        }
    }
    events.push(admit_command(
        tx,
        &CommandInsert::admitted(
            principal,
            request,
            payload_digest,
            (agent_num, agent.generation),
            now,
        ),
        json!({"command_id": request.id, "verb": "configure"}),
    )?);
    Ok(())
}

pub(super) fn require_idle_compaction(
    tx: &Transaction<'_>,
    agent: &Agent,
    agent_num: i64,
    command_id: &str,
) -> Result<()> {
    observer::require_controlled(agent)?;
    if !eliot_core::api::HarnessCapabilities::of(&agent.harness).compact {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Agent harness has no native compaction",
        ));
    }
    if agent.generation < 1 || !send_gate_open(tx, agent_num, agent.generation)? {
        return Err(Error::new(
            ErrorCode::BadState,
            "compact requires an idle Agent with settled input",
        ));
    }
    let pending: bool = tx
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM commands
            WHERE target = ?1 AND generation = ?2 AND id <> ?3
              AND state IN ('accepted','queued','dispatched','unknown')
              AND verb IN ('send','stop','configure','compact'))",
            params![agent_num, agent.generation, command_id],
            |row| row.get(0),
        )
        .map_err(sql_error!())?;
    if pending {
        return Err(Error::new(
            ErrorCode::Busy,
            "compact requires an idle command lane",
        ));
    }
    provider_holds::require_unheld_tx(tx, agent)
}

fn admit_compact_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    payload_digest: &[u8],
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    if principal != "owner" {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "compact requires the Owner principal",
        ));
    }
    let target = request
        .target
        .as_deref()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "compact requires an Agent target"))?;
    if request.expected_generation.is_none()
        || request.expected_turn_id.is_some()
        || request.request_id.is_some()
        || request.selector.is_some()
        || request.probe
        || request.args != json!({})
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "compact requires an exact generation and no other arguments",
        ));
    }
    let agent_num = parse_agent_id(target)?;
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "compact Agent was not found"))?;
    if request.expected_generation != Some(agent.generation) {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "compact Agent generation changed",
        ));
    }
    require_idle_compaction(tx, &agent, agent_num, &request.id)?;
    events.push(admit_command(
        tx,
        &CommandInsert::admitted(
            principal,
            request,
            payload_digest,
            (agent_num, agent.generation),
            now,
        ),
        json!({"command_id": request.id, "verb": "compact"}),
    )?);
    Ok(())
}

/// Owner-only replies for the target generation's frozen ask policy, shared
/// by admission and dispatch so retained commands cannot bypass the policy.
pub(super) fn require_reply_authority(principal: &str, verb: &str, agent: &Agent) -> Result<()> {
    if principal != "owner"
        && is_request_reply_verb(verb)
        && agent.profile_snapshot.get("access").and_then(Value::as_str) == Some("ask")
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "access=ask request replies require the Owner",
        ));
    }
    Ok(())
}

/// A source may retire the active projection while the native turn is still
/// running. Only the most recent turn in this generation can be such a target.
pub(super) fn owner_control_turn(tx: &Transaction<'_>, agent: &Agent) -> Result<Option<String>> {
    if agent.active_turn.is_some() {
        return Ok(agent.active_turn.clone());
    }
    let latest: Option<(String, String)> = tx
        .query_row(
            "SELECT turn_id, state FROM turns WHERE agent = ?1 AND generation = ?2
             ORDER BY insertion_seq DESC LIMIT 1",
            params![parse_agent_id(&agent.id)?, agent.generation],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql_error!())?;
    Ok(latest
        .filter(|(_, state)| state == "unknown")
        .map(|(id, _)| id))
}

/// Retain state refusals for validated Owner controls so the command result
/// and Agent view can report the same reason, including on an exact retry.
fn retain_owner_control_refusal(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    payload_digest: &[u8],
    result: Result<()>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let Err(error) = result else {
        return Ok(());
    };
    if principal != "owner"
        || !matches!(request.verb.as_str(), "interrupt" | "stop")
        || !matches!(error.code.as_str(), "bad_state" | "stale_generation")
    {
        return Err(error);
    }
    let Some(target) = request.target.as_deref() else {
        return Err(error);
    };
    let agent_num = parse_agent_id(target)?;
    let Some(agent) = load_agent_by_num(tx, agent_num)? else {
        return Err(error);
    };
    let outcome = json!({"code": error.code, "message": error.message});
    events.push(admit_command(
        tx,
        &CommandInsert {
            state: CommandState::Rejected,
            outcome: Some(&outcome),
            ..CommandInsert::admitted(
                principal,
                request,
                payload_digest,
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
    payload_digest: &[u8],
    stop_id: Option<&str>,
    now: i64,
    events: &mut Vec<Event>,
) -> Result<()> {
    let target = request.target.as_deref().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "control command requires an Agent target",
        )
    })?;
    let agent_num = parse_agent_id(target)?;
    let agent = load_agent_by_num(tx, agent_num)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("Agent {target} was not found")))?;
    require_reply_authority(principal, &request.verb, &agent)?;
    // Control-verb support is owned by the PluginHost manifest check;
    // Store admits every known control verb and retains the live
    // generation, state, turn, and request checks below.
    require_expected_generation(request.expected_generation, agent.generation)?;
    let turn_id = if principal == "owner" && request.verb == "interrupt" {
        if agent.native_ref.is_none() || agent.is_terminal() {
            return Err(Error::new(
                ErrorCode::BadState,
                "interrupt requires a live controlled native session",
            ));
        }
        owner_control_turn(tx, &agent)?
    } else {
        if !matches!(agent.state, AgentState::Busy | AgentState::Waiting) {
            return Err(Error::new(
                ErrorCode::BadState,
                "turn controls require a busy or waiting Agent",
            ));
        }
        Some(agent.active_turn.clone().ok_or_else(|| {
            Error::new(
                ErrorCode::BadState,
                "turn control requires an exact active turn",
            )
        })?)
    };
    if request
        .expected_turn_id
        .as_deref()
        .is_some_and(|expected| turn_id.as_deref() != Some(expected))
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "expected turn does not match the current Agent turn",
        ));
    }
    if request.verb == "steer"
        && agent.steers_at_turn_safe_point()
        && let Some(turn_id) = turn_id.as_deref()
        && !context::turn_accepts_context_tx(tx, agent_num, agent.generation, turn_id)?
    {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "safe-point steer requires a running turn",
        ));
    }

    let request_id = match request.verb.as_str() {
        "steer" | "interrupt" => {
            if request.request_id.is_some() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "steer and interrupt do not take a native request id",
                ));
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
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "native request is no longer pending",
                    ));
                }
                pending
            } else {
                capture_single_pending_request(tx, agent_num, agent.generation)?
            };
            if turn_id.as_deref() != Some(pending.turn_id.as_str())
                || request
                    .expected_turn_id
                    .as_deref()
                    .is_some_and(|expected| expected != pending.turn_id.as_str())
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "pending request does not belong to the captured active turn",
                ));
            }
            if !agent.pending.contains(&pending) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "pending request row does not match the Agent projection",
                ));
            }
            if request.verb == "approve"
                && pending
                    .details
                    .get("guard_refusal")
                    .and_then(Value::as_str)
                    .is_some_and(|message| !message.trim().is_empty())
            {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "native permission request was refused by the project command guard",
                ));
            }
            if request.verb == "answer" && contains_secret_marker(&pending.details) {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "answer to a secret question is not permitted",
                ));
            }
            if has_open_request_reply(tx, agent_num, agent.generation, &pending.id, None)? {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "a reply command is already unresolved for this native request",
                ));
            }
            Some(pending.id)
        }
    };
    if request.verb == "steer" {
        let text = core::CommandText::required(&request.args)?.text;
        check_input(text)?;
        provider_holds::require_unheld_tx(tx, &agent)?;
        // A safe-point steer waits durably for a hook, so a turn that cannot
        // take it is refused here. Direct-RPC steers settle from their plugin.
        if agent.steers_at_turn_safe_point() {
            if request.args.as_object().is_none_or(|args| args.len() != 1) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "steer accepts only args.text",
                ));
            }
            if has_in_flight_stop_tx(tx, agent_num, agent.generation)? {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "steer cannot be accepted while a stop is in flight for this generation",
                ));
            }
            if context::has_unhealthy_native_stream_tx(tx, agent_num, agent.generation)? {
                return Err(Error::new(
                    ErrorCode::BadState,
                    "Agent event stream is unhealthy; turn cannot take a steer",
                ));
            }
            context::validate_turn_safe_point_steer_admission(
                &agent,
                principal,
                &request.id,
                text,
            )?;
        }
    }
    if request.verb == "answer" {
        eliot_core::requests::AnswerArgs::parse(&request.args)?;
    }
    if matches!(request.verb.as_str(), "approve" | "deny") {
        eliot_core::requests::ApprovalArgs::parse(&request.args)?;
    }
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
            ..CommandInsert::admitted(
                principal,
                request,
                payload_digest,
                (agent_num, agent.generation),
                now,
            )
        },
        json!({
            "command_id": request.id,
            "verb": request.verb,
            "turn_id": turn_id,
            "request_id": request_id
        }),
    )?);
    Ok(())
}

/// Start-command postlude shared by `launch` and `resume`: frozen
/// workspace preparation, reload of the admitted command, and the
/// capacity reservation for the next generation.
#[expect(
    clippy::too_many_arguments,
    reason = "The shared start admission keeps its transaction inputs and reserve permission explicit."
)]
fn admit_start_postlude_tx(
    tx: &Transaction<'_>,
    request: &SubmitCommand,
    preparation: &Option<WorkspacePreparationInput>,
    linked: &Option<String>,
    now: i64,
    events: &mut Vec<Event>,
    policy: Option<&capacity::PolicyLoader>,
    interactive_owner_launch: bool,
    replacement: Option<(i64, i64)>,
) -> Result<(Command, Option<Command>)> {
    if is_start_verb(request.verb.as_str()) {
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
    if is_start_verb(request.verb.as_str()) {
        let agent_num = command
            .target
            .as_deref()
            .map(parse_agent_id)
            .transpose()?
            .ok_or_else(|| Error::new(ErrorCode::Internal, "start admission has no Agent"))?;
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
        if let Some(warning) = capacity::reserve_tx(
            tx,
            &agent,
            generation,
            policy,
            interactive_owner_launch,
            replacement,
        )? {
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

#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
pub(super) fn submit_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: impl Into<CommandSubmission>,
    preparation: Option<WorkspacePreparationInput>,
    now: i64,
    derived_rule: bool,
    limits: core::api::HierarchyLimits,
    policy: Option<&capacity::PolicyLoader>,
) -> Result<Admission> {
    submit_tx_mode(
        tx,
        principal,
        request.into(),
        preparation,
        now,
        derived_rule,
        limits,
        policy,
        StartAdmission::Ordinary,
    )
}

#[allow(
    clippy::too_many_arguments,
    reason = "The switch launch carries the same explicit admission inputs as ordinary launch."
)]
pub(super) fn submit_switch_launch_tx(
    tx: &Transaction<'_>,
    request: SubmitCommand,
    preparation: Option<WorkspacePreparationInput>,
    now: i64,
    limits: core::api::HierarchyLimits,
    policy: Option<&capacity::PolicyLoader>,
    replacement: Option<(i64, i64)>,
) -> Result<Admission> {
    if request.verb != "launch" {
        return Err(Error::new(
            ErrorCode::BadState,
            "switch launch admission requires a launch command",
        ));
    }
    submit_tx_mode(
        tx,
        "owner",
        request.into(),
        preparation,
        now,
        false,
        limits,
        policy,
        StartAdmission::SwitchLaunch { replacement },
    )
}

pub(super) fn submit_restart_resume_tx(
    tx: &Transaction<'_>,
    request: SubmitCommand,
    continuation_brief: bool,
    now: i64,
    limits: core::api::HierarchyLimits,
    policy: Option<&capacity::PolicyLoader>,
) -> Result<Admission> {
    let command_id = request.id.clone();
    let admission = submit_tx_mode(
        tx,
        "owner",
        request.into(),
        None,
        now,
        false,
        limits,
        policy,
        StartAdmission::RestartResume,
    )?;
    if admission.is_new {
        super::result_page::record_restart_resume_intent_tx(tx, &command_id, continuation_brief)?;
    }
    Ok(admission)
}

enum StartAdmission {
    Ordinary,
    RestartResume,
    SwitchLaunch { replacement: Option<(i64, i64)> },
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
    derived_rule: bool,
    limits: core::api::HierarchyLimits,
    policy: Option<&capacity::PolicyLoader>,
    start: StartAdmission,
) -> Result<Admission> {
    let CommandSubmission {
        mut request,
        event,
        continuation_text,
    } = submission;
    let restart_resume = matches!(start, StartAdmission::RestartResume);
    let linked_switch_launch = matches!(start, StartAdmission::SwitchLaunch { .. });
    if linked_switch_launch && request.verb != "launch" {
        return Err(Error::new(
            ErrorCode::BadState,
            "switch launch admission requires a launch command",
        ));
    }
    if request.trusted_review_labels.is_some() && !derived_rule {
        return Err(Error::new(
            ErrorCode::Invalid,
            "trusted review labels are reserved for linked rule results",
        ));
    }
    let (payload_digest, replay) = submit_head_tx(tx, principal, &request, now, derived_rule)?;
    if let Some(admission) = replay {
        return Ok(admission);
    }
    if matches!(
        request.verb.as_str(),
        "send" | "steer" | "inject" | "resume"
    ) && let Some(target) = request.target.as_deref()
        && let Ok(target) = parse_agent_id(target)
    {
        handoff::require_not_handed_off(tx, target)?;
    }
    if restart_resume {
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
        capacity::require_restart_resume_candidate_tx(tx, target, generation, resume_text)?;
    }
    if request.selector.is_some() {
        return submit_selector_tx(
            tx,
            principal,
            request,
            &payload_digest,
            now,
            derived_rule,
            limits,
        );
    }
    submit_target_guards_tx(tx, &request, &preparation)?;
    if derived_rule
        && let Some(id) = &request.target
        && let Some(target) = load_agent_by_num(tx, parse_agent_id(id)?)?
    {
        project_transfer::check_automation_target(tx, &target)?;
    }

    // Recheck live identity and target scope in the transaction that persists
    // the command. Launch and selector admission check the same caller in
    // their parent and member gates, respectively.
    if principal.starts_with("agent:")
        && request.verb != "launch"
        && let Some(target) = request.target.as_deref()
    {
        let caller = hierarchy::parse_caller(tx, principal)?;
        let agent = load_agent_by_num(tx, parse_agent_id(target)?)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "command target was not found"))?;
        hierarchy::caller_may_command(tx, &caller, &agent)?;
    }

    let implicit_resume = prepare_implicit_resume_send_tx(tx, &mut request)?;

    let mut events = Vec::new();
    use eliot_core::CommandVerb::*;
    let linked = match request.kind() {
        Attach | Detach => {
            observer::admit(tx, principal, &request, &payload_digest, now, &mut events)?;
            None
        }
        Run => {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "Run execution has been retired",
            ));
        }
        GitFetch => admit_git_fetch_tx(
            tx,
            principal,
            &request,
            &payload_digest,
            &preparation,
            now,
            &mut events,
        )?,
        GitIntegrate => admit_git_integrate_tx(
            tx,
            principal,
            &request,
            &payload_digest,
            &preparation,
            now,
            &mut events,
        )?,
        GitPublish => {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "git.publish has retired. Use checked Task Candidate publication.",
            ));
        }
        Notify | Emit | AttentionEmit => {
            let binding_error = if request.verb == "attention.emit" {
                "attention.emit is a targetless command without Agent bindings"
            } else {
                "notify/emit are targetless commands without Agent bindings"
            };
            require_no_agent_bindings(&request, &preparation, binding_error)?;
            if let Some(event) = event {
                event.validate_topic()?;
            } else {
                core::api::UserEventCommand::decode(&request.verb, request.args.clone())
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::Invalid,
                            format!("{} definition is malformed", request.verb),
                        )
                    })?
                    .validate_admission()?;
            }
            admit_targetless_tx(tx, principal, &request, &payload_digest, now, &mut events)?
        }
        MailSend | VarSet => admit_rule_action_tx(
            tx,
            principal,
            &request,
            &payload_digest,
            &preparation,
            now,
            derived_rule,
            &mut events,
        )?,
        Inject => {
            events.push(context::admit_tx(
                tx,
                principal,
                &request,
                &payload_digest,
                now,
                None,
            )?);
            None
        }
        Launch => admit_launch_tx(
            tx,
            principal,
            &request,
            &payload_digest,
            &preparation,
            now,
            limits,
            linked_switch_launch,
            &mut events,
        )?,
        Send | Stop => {
            let result =
                admit_send_stop_tx(tx, principal, &request, &payload_digest, now, &mut events);
            retain_owner_control_refusal(
                tx,
                principal,
                &request,
                &payload_digest,
                result,
                now,
                &mut events,
            )?;
            None
        }
        WorktreeRemove => {
            admit_worktree_remove_tx(
                tx,
                principal,
                &request,
                &payload_digest,
                now,
                &mut events,
                None,
            )?;
            None
        }
        Resume => admit_resume_tx(
            tx,
            principal,
            &request,
            &payload_digest,
            continuation_text.as_deref(),
            principal == "owner" && !derived_rule && !restart_resume && !implicit_resume,
            now,
            &mut events,
        )
        .map_err(|error| {
            if implicit_resume {
                implicit_resume_guidance(
                    error,
                    request.target.as_deref().unwrap_or("unknown Agent"),
                )
            } else {
                error
            }
        })?,
        Configure => {
            admit_configure_tx(tx, principal, &request, &payload_digest, now, &mut events)?;
            None
        }
        Compact => {
            admit_compact_tx(tx, principal, &request, &payload_digest, now, &mut events)?;
            None
        }
        Steer | Interrupt | Approve | Deny | Answer => {
            let result = admit_control_tx(
                tx,
                principal,
                &request,
                &payload_digest,
                None,
                now,
                &mut events,
            );
            retain_owner_control_refusal(
                tx,
                principal,
                &request,
                &payload_digest,
                result,
                now,
                &mut events,
            )?;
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
        && principal == "owner"
        && !derived_rule
        && !linked_switch_launch
        && request.args.get(core::PROVIDER_PROBE_LAUNCH_ARG).is_none()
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
        policy,
        interactive_owner_launch,
        match start {
            StartAdmission::SwitchLaunch { replacement } => replacement,
            _ => None,
        },
    )
    .map_err(|error| {
        if implicit_resume {
            implicit_resume_guidance(error, request.target.as_deref().unwrap_or("unknown Agent"))
        } else {
            error
        }
    })?;
    if principal == "owner" && !derived_rule && !restart_resume {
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

/// Candidate `c` is an admitted launch or user SEND, including an explicit
/// Resume's linked input and a handoff brief: the brief is the successor's
/// first Owner task text when its launch carries none. Use the same predicate
/// for admission and backfill. The trim set is Unicode White_Space, matching
/// Rust's command validation.
pub(super) const FIRST_OWNER_MESSAGE_PREDICATE: &str = "
    c.principal = 'owner'
    AND c.state <> 'rejected'
    AND json_extract(c.cause, '$.rule') IS NULL
    AND c.verb IN ('launch', 'send')
    AND json_type(c.args, '$.text') = 'text'
    AND trim(json_extract(c.args, '$.text'),
             char(9,10,11,12,13,32,133,160,5760,8192,8193,8194,8195,8196,
                  8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288)) <> ''
    AND (c.verb = 'launch' AND json_type(c.args, '$._provider_probe') IS NULL
         OR c.verb = 'send' AND json_type(c.args, '$.notice_kind') IS NULL
         AND (c.parent_command IS NULL OR c.link_kind = 'selector'
              OR c.link_kind = 'handoff' AND EXISTS (
                  SELECT 1 FROM commands p WHERE p.id = c.parent_command
                    AND p.verb = 'handoff')
              OR c.link_kind = 'send' AND EXISTS (
                  SELECT 1 FROM commands p WHERE p.id = c.parent_command
                    AND p.verb = 'resume'
                    AND json_type(p.args, '$.continue_from_stop') IS NULL
                    AND NOT EXISTS (SELECT 1 FROM restart_resume_intents r
                                    WHERE r.command_id = p.id))))
";

/// Pin the first Owner input once its command and links have been admitted.
pub(super) fn pin_first_owner_message_tx(tx: &Transaction<'_>, command: &str) -> Result<()> {
    db!(tx.execute(
        &format!(
            "UPDATE agents SET first_owner_command = ?1
             WHERE id = (SELECT target FROM commands WHERE id = ?1)
               AND first_owner_command IS NULL AND (parent IS NULL OR chat = 1)
               AND EXISTS (SELECT 1 FROM commands c WHERE c.id = ?1
                           AND {FIRST_OWNER_MESSAGE_PREDICATE})"
        ),
        [command],
    ));
    Ok(())
}

/// Admit the derived removal once Store has verified the manager's exact
/// cleanup job and selected artifact. Public command admission still checks
/// ordinary Agent command scope.
pub(super) fn submit_manager_worktree_cleanup_tx(
    tx: &Transaction<'_>,
    principal: &str,
    request: &SubmitCommand,
    binding: (&str, &str),
    now: i64,
) -> Result<Admission> {
    let (digest, replay) = submit_head_tx(tx, principal, request, now, false)?;
    if let Some(admission) = replay {
        return Ok(admission);
    }
    submit_target_guards_tx(tx, request, &None)?;
    let mut events = Vec::new();
    admit_worktree_remove_tx(
        tx,
        principal,
        request,
        &digest,
        now,
        &mut events,
        Some(binding),
    )?;
    let command = load_command(tx, &request.id)?
        .ok_or_else(|| Error::new(ErrorCode::Internal, "new cleanup command was not visible"))?;
    Ok(Admission {
        command,
        linked_command: None,
        events,
        is_new: true,
    })
}

/// Whether a reply command is still unresolved for this native request.
/// Unknown and inflight always fence. A definite Applied only stops fencing
/// once the persisted current offer is genuinely fresh past every Applied
/// decision: the harness normalizes its current offer binding as an integer
/// `offer_seq` in pending details and records the decided binding as integer
/// `decided_offer_seq` in each Applied reply outcome. All Applied decided
/// strictly below current are consumed; anything missing, malformed, equal,
/// or older stays blocking. Harnesses without multi-stage offers omit both
/// fields and keep the single-reply fence.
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
               AND state IN ('accepted', 'queued', 'dispatched', 'unknown', 'applied')
               AND (?4 IS NULL OR id != ?4)",
        )
        .map_err(sql_error!())?;
    let rows: Vec<(String, Option<String>)> = stmt
        .query_map(
            params![agent, generation, request_id, except_command],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(sql_error!())?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(sql_error!())?;
    if rows.iter().any(|(state, _)| {
        matches!(
            state.as_str(),
            "accepted" | "queued" | "dispatched" | "unknown"
        )
    }) {
        return Ok(true);
    }
    let applied: Vec<&Option<String>> = rows
        .iter()
        .filter(|(state, _)| state == "applied")
        .map(|(_, outcome)| outcome)
        .collect();
    if applied.is_empty() {
        return Ok(false);
    }
    let Some((pending, state)) = load_pending_request(connection, agent, generation, request_id)?
    else {
        return Ok(true);
    };
    if state != "pending" {
        return Ok(true);
    }
    let Some(current) = pending.details.get("offer_seq").and_then(Value::as_i64) else {
        return Ok(true);
    };
    for outcome in applied {
        let Some(text) = outcome.as_deref() else {
            return Ok(true);
        };
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            return Ok(true);
        };
        let Some(decided) = value.get("decided_offer_seq").and_then(Value::as_i64) else {
            return Ok(true);
        };
        if decided >= current {
            return Ok(true);
        }
    }
    Ok(false)
}
