//! Shared submission, wait, exit-code and output plumbing for the
//! CLI command families.
use super::{
    render,
    waits::{WaitClient, wait_read},
};
use eliot_client::{CheckedCallError, CheckedReplyShape};
use eliot_core::ErrorCode;
use eliot_core::api::{
    Checked, CleanupJobStatus, CommandChildrenRequest, CommandChildrenResponse, CommandGetRequest,
    CommandSubmitResponse, SwarmWaitRequest, SwarmWaitResponse, TaskTurnControlGetRequest,
    TaskTurnControlReceipt, TurnGetRequest,
    discovery::{is_mutation_id_method, method},
};
use eliot_core::limits::{MAX_EVENT_BYTES, MAX_TEXT_BYTES};
use eliot_core::{
    Command as CoreCommand, CommandState, Error as CoreError, SubmitCommand, Turn as CoreTurn,
    TurnOutcome, TurnState,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{self, Read},
    path::Path,
    time::Duration,
};
use tokio::time::{Instant, sleep, timeout_at};
use ulid::Ulid;

pub(crate) const DEFAULT_WAIT_SECONDS: u64 = 30;
pub(crate) const PAGE_SIZE: usize = 100;
pub(crate) const MAX_ANSWERS_FILE_BYTES: usize = 512 * 1024;
pub(crate) const WAIT_POLL_INTERVAL: Duration = Duration::from_millis(200);

pub(super) fn utc_datetime(millis: i64) -> Option<jiff::civil::DateTime> {
    if millis < 0 {
        return None;
    }
    jiff::civil::date(1970, 1, 1)
        .at(0, 0, 0, 0)
        .checked_add(jiff::SignedDuration::from_millis(millis))
        .ok()
}

pub(super) fn load_text(
    text: Option<String>,
    file: Option<&Path>,
) -> Result<Option<String>, Failure> {
    load_bounded_text(text, file, MAX_TEXT_BYTES, |len| {
        if len > MAX_TEXT_BYTES {
            return Err(Failure::new(
                2,
                format!("input exceeds the {MAX_TEXT_BYTES} byte limit"),
            ));
        }
        Ok(())
    })
}

pub(super) fn load_persisted_command_text(
    text: Option<String>,
    file: Option<&Path>,
) -> Result<Option<String>, Failure> {
    load_bounded_text(text, file, MAX_EVENT_BYTES, |len| {
        eliot_core::validate_persisted_command_text_len(len).map_err(Failure::for_mutation)
    })
}

fn load_bounded_text(
    text: Option<String>,
    file: Option<&Path>,
    max_bytes: usize,
    check_len: impl FnOnce(usize) -> Result<(), Failure>,
) -> Result<Option<String>, Failure> {
    const BOM: &[u8] = b"\xef\xbb\xbf";
    if let Some(path) = file {
        let mut bytes = Vec::new();
        let max_read = (max_bytes + BOM.len() + 1) as u64;
        if path.as_os_str() == "-" {
            io::stdin().lock().take(max_read).read_to_end(&mut bytes)
        } else {
            File::open(path).and_then(|file| file.take(max_read).read_to_end(&mut bytes))
        }
        .map_err(|error| Failure::new(2, format!("cannot read --text-file input: {error}")))?;
        let body = bytes.strip_prefix(BOM).unwrap_or(&bytes);
        check_len(body.len())?;
        return Ok(Some(
            std::str::from_utf8(body)
                .map_err(|_| Failure::new(2, "--text-file input must be UTF-8"))?
                .to_owned(),
        ));
    }
    if let Some(text) = &text {
        check_len(text.len())?;
    }
    Ok(text)
}

pub(super) fn required_text(text: Option<String>) -> Result<String, Failure> {
    text.ok_or_else(|| Failure::new(2, "provide message text or --text-file"))
}

pub(crate) fn parse_goal_json(
    input: Option<String>,
) -> Result<Option<serde_json::Map<String, Value>>, Failure> {
    let Some(input) = input else {
        return Ok(None);
    };
    let value: Value = serde_json::from_str(&input)
        .map_err(|_| Failure::new(2, "--goal-json must contain valid JSON"))?;
    match value {
        Value::Object(goal) => Ok(Some(goal)),
        _ => Err(Failure::new(2, "--goal-json must contain a JSON object")),
    }
}

pub(crate) fn validate_no_policy(reason: Option<String>) -> Result<Option<String>, Failure> {
    if reason
        .as_ref()
        .is_some_and(|reason| !eliot_core::api::valid_project_policy_opt_out_reason(reason))
    {
        return Err(Failure::new(
            2,
            format!(
                "--no-policy needs a nonblank, one-line reason of at most {} bytes without control, format, bidi, or invisible zero-width characters",
                eliot_core::api::PROJECT_POLICY_OPT_OUT_REASON_MAX_BYTES
            ),
        ));
    }
    Ok(reason)
}

#[derive(Debug)]
pub(crate) struct Failure {
    pub(crate) exit_code: u8,
    pub(crate) message: String,
    pub(crate) code: Option<String>,
    pub(crate) diagnostics: Vec<eliot_core::StderrDiagnostic>,
    pub(super) wire: Option<Box<CoreError>>,
}

impl Failure {
    pub(crate) fn new(exit_code: u8, message: impl Into<String>) -> Self {
        Self {
            exit_code,
            message: message.into(),
            code: None,
            diagnostics: Vec::new(),
            wire: None,
        }
    }

    pub(crate) fn from_core(error: CoreError, mutation: bool) -> Self {
        let exit_code = if mutation
            && matches!(
                error.failure_where.as_deref(),
                Some("cli.output.mutation_id" | "client.rpc.before_send")
            )
            && error.code != ErrorCode::Invalid
        {
            3
        } else if mutation {
            Self::mutation_exit_code(error.code.as_str())
        } else if error.code == ErrorCode::Invalid {
            2
        } else {
            1
        };
        Self::with_wire(exit_code, error)
    }

    fn with_wire(exit_code: u8, mut error: CoreError) -> Self {
        let mut failure = Self::new(exit_code, error.to_string());
        failure.code = Some(error.code.as_str().to_owned());
        failure.diagnostics = std::mem::take(error.diagnostics.as_mut());
        eliot_core::bound_stderr_diagnostics(
            &mut failure.diagnostics,
            eliot_core::MAX_STDERR_DIAGNOSTIC_BYTES,
        );
        failure.wire = Some(Box::new(error));
        failure
    }

    pub(super) fn default_code(exit_code: u8) -> &'static str {
        match exit_code {
            2 => "invalid",
            3 => "unavailable",
            4 => "unknown",
            5 => "timeout",
            6 => "pending",
            7 => "interrupted",
            _ => "failed",
        }
    }

    /// Exit code for an RPC error on a path where a write may have occurred.
    /// Invalid input exits 2. Deterministic admission refusals exit 3,
    /// including rejected mutation IDs and stale admission bindings.
    /// Confirmed failures exit 1. Uncertain effects exit 4 and may need
    /// readback by the original ID.
    pub(crate) fn mutation_exit_code(code: &str) -> u8 {
        if code == "invalid" {
            return 2;
        }
        if code == "failed" {
            return 1;
        }
        if matches!(
            code,
            "busy"
                | "id_conflict"
                | "id_expired"
                | "stale_item"
                | "stale_revision"
                | "stale_subject"
                | "transition_not_allowed"
        ) || eliot_core::is_deterministic_pre_admission_rejection(code)
        {
            return 3;
        }
        4
    }

    /// Phase-specific constructor for request validation and RPC errors on a
    /// path that may write: rejections exit 3, failures exit 1, and anything
    /// else is an uncertain effect (exit 4).
    pub(crate) fn for_mutation(error: CoreError) -> Self {
        Self::from_core(error, true)
    }

    /// Phase-specific constructor for request validation and RPC errors on a
    /// read-only path, where no write could have occurred.
    pub(crate) fn for_read(error: CoreError) -> Self {
        Self::from_core(error, false)
    }

    /// A local validation of an already-received response failed. The reply
    /// arrived after the request was sent, so a failed readback can never
    /// prove that no write occurred: the effect stays unknown (exit 4) even
    /// when the validator reports `invalid`, which alone only rejects a
    /// pre-effect request. The validator code and diagnostics are preserved.
    pub(crate) fn invalid_response(error: CoreError) -> Self {
        Self::with_wire(4, error)
    }

    pub(crate) fn timeout() -> Self {
        Self::new(5, "wait timed out; the admitted command was not cancelled")
    }

    /// Inbox wait expiry before any read completed. No command was admitted,
    /// so the generic admitted-command timeout does not apply.
    pub(crate) fn inbox_timeout() -> Self {
        Self::new(5, "inbox wait timed out before a read completed")
    }

    pub(crate) fn new_from_message(message: String) -> Self {
        Self::new(1, message)
    }

    pub(crate) fn from_command(
        exit_code: u8,
        message: impl Into<String>,
        command: &CoreCommand,
    ) -> Self {
        let mut failure = Self::new(exit_code, message);
        if let Some(outcome) = command.outcome.as_ref() {
            let outcome = if command.verb == "worktree.remove" {
                outcome.get("result").unwrap_or(outcome)
            } else {
                outcome
            };
            let code = outcome
                .get("code")
                .or_else(|| outcome.get("reason"))
                .and_then(Value::as_str);
            let detail = outcome.get("message").and_then(Value::as_str);
            if let Some(code) = code {
                failure.code = Some(code.to_owned());
                failure.message.push_str(&format!(": {code}"));
            }
            if let Some(detail) = detail.filter(|detail| Some(*detail) != code) {
                failure.message.push_str(&format!(": {detail}"));
            }
        }
        if let Some(value) = command
            .outcome
            .as_ref()
            .and_then(|outcome| outcome.get("diagnostics"))
        {
            failure.diagnostics = serde_json::from_value(value.clone()).unwrap_or_default();
            eliot_core::bound_stderr_diagnostics(
                &mut failure.diagnostics,
                eliot_core::MAX_STDERR_DIAGNOSTIC_BYTES,
            );
        }
        failure
    }

    pub(crate) fn readback(error: CoreError) -> Self {
        let mut failure = Self::for_read(error);
        failure.exit_code = 4;
        failure.message = format!("cannot establish command outcome: {}", failure.message);
        failure
    }
}

pub(super) async fn read_checked<R: Checked>(
    data_dir: &Path,
    request: &R,
) -> Result<R::Reply, Failure> {
    eliot_client::client_call_checked(data_dir, request, CheckedReplyShape::ObjectOrNull)
        .await
        .map_err(|error| match error {
            CheckedCallError::Call(error) => Failure::for_read(error),
            CheckedCallError::Encode => Failure::for_read(CoreError::new(
                ErrorCode::Invalid,
                "daemon RPC parameters could not be serialized",
            )),
            CheckedCallError::Decode(_) => {
                Failure::for_read(eliot_client::unreadable_daemon_result(R::METHOD))
            }
            CheckedCallError::Reply(error) => Failure::invalid_response(error),
        })
}

/// Validate a typed mutation around the CLI's existing lost-reply recovery.
pub(super) async fn mutate_checked<R: Checked>(
    data_dir: &Path,
    request: &R,
) -> Result<R::Reply, Failure> {
    request.check().map_err(Failure::for_mutation)?;
    let reply = call_typed(data_dir, R::METHOD, request)
        .await
        .map_err(Failure::for_mutation)?;
    request
        .check_reply(&reply)
        .map_err(Failure::invalid_response)?;
    Ok(reply)
}

pub(super) fn encode_checked_reply<R: Checked>(_: &R, reply: &R::Reply) -> Result<Value, Failure>
where
    R::Reply: Serialize,
{
    serde_json::to_value(reply)
        .map_err(|_| Failure::new(4, format!("{} response is invalid", R::METHOD)))
}

macro_rules! read_and_print {
    ($data_dir:expr, $json_output:expr, $params:expr) => {{
        let params = $params;
        let response = $crate::cli::support::read_checked($data_dir, &params).await?;
        let result = $crate::cli::support::encode_checked_reply(&params, &response)?;
        print_value(&result, $json_output);
        Ok(0)
    }};
}
pub(crate) use read_and_print;

macro_rules! mutate_and_print {
    ($data_dir:expr, $json_output:expr, $params:expr) => {{
        let params = $params;
        let response = $crate::cli::support::mutate_checked($data_dir, &params).await?;
        let result = $crate::cli::support::encode_checked_reply(&params, &response)?;
        print_value(&result, $json_output);
        Ok(0)
    }};
}
pub(crate) use mutate_and_print;

/// Read-side twin of [`read_and_print!`] for commands with a typed human
/// table: fetch and validate exactly once, then print the raw DTO as JSON
/// or hand the owned DTO to the human renderer. Both branches share the
/// same validation order, error text, exit codes and stdout as the
/// previously duplicated inline sequences.
macro_rules! read_and_print_or_human {
    ($data_dir:expr, $json_output:expr, $params:expr, $human:expr) => {{
        let params = $params;
        let response = $crate::cli::support::read_checked($data_dir, &params).await?;
        if $json_output {
            let result = $crate::cli::support::encode_checked_reply(&params, &response)?;
            print_value(&result, true);
        } else {
            $human(response);
        }
        Ok(0)
    }};
}
pub(crate) use read_and_print_or_human;

pub(crate) fn mutation_id(supplied_id: Option<String>) -> Result<String, Failure> {
    let id = match supplied_id {
        Some(id) => {
            Ulid::from_string(&id)
                .map_err(|_| Failure::for_mutation(CoreError::invalid_mutation_id()))?;
            id
        }
        None => Ulid::generate().to_string(),
    };
    Ok(id)
}

pub(super) async fn call_typed<P: Serialize + ?Sized, R: DeserializeOwned>(
    data_dir: &Path,
    name: &str,
    request: &P,
) -> eliot_core::Result<R> {
    call_typed_at(data_dir, name, request, None).await
}

pub(super) async fn call_typed_at<P: Serialize + ?Sized, R: DeserializeOwned>(
    data_dir: &Path,
    name: &str,
    request: &P,
    deadline: Option<Instant>,
) -> eliot_core::Result<R> {
    if !is_mutation_id_method(name) {
        return eliot_client::client_call_typed(data_dir, name, request).await;
    }
    let params = serde_json::to_value(request).map_err(|_| {
        CoreError::new(
            ErrorCode::Invalid,
            "daemon RPC parameters could not be serialized",
        )
    })?;
    let seconds = if name == "daemon.shutdown" && params["backup"] == true {
        150
    } else {
        method(name).map_or(DEFAULT_WAIT_SECONDS, |entry| entry.deadline_s)
    };
    let deadline = deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(seconds));
    let value = call_mutation(data_dir, name, params, deadline).await?;
    serde_json::from_value(value).map_err(|_| eliot_client::unreadable_daemon_result(name))
}

pub(super) async fn call_mutation(
    data_dir: &Path,
    name: &str,
    mut params: Value,
    deadline: Instant,
) -> eliot_core::Result<Value> {
    crate::bind_task_caller(name, &mut params, None);
    let id = params
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| CoreError::new(ErrorCode::Invalid, "mutation requires an id"))?;
    let budget = deadline.saturating_duration_since(Instant::now());
    if budget.is_zero() {
        return Err(CoreError::new(
            ErrorCode::Unavailable,
            "deadline elapsed before mutation send",
        )
        .with_where("client.rpc.before_send"));
    }
    let has_readback = matches!(
        name,
        "command.submit"
            | "launch.enqueue"
            | "cleanup.apply"
            | "cleanup.apply_all"
            | "swarm.handoff"
            | "swarm.switch"
            | "task.steer"
            | "task.interrupt"
    );
    let attempt_deadline = if has_readback {
        deadline - (budget / 3).min(Duration::from_secs(5))
    } else {
        deadline
    };
    render::mutation_id(id)?;
    let failure = match timeout_at(
        attempt_deadline,
        eliot_client::client_call(data_dir, name, params.clone()),
    )
    .await
    {
        Ok(Ok(value)) => return Ok(value),
        // A lost reply or an unsettled admission can still have a receipt.
        Ok(Err(error))
            if !matches!(error.code, ErrorCode::Unknown | ErrorCode::AdmissionUnknown)
                || error.failure_where.as_deref() == Some("client.rpc.before_send") =>
        {
            return Err(error);
        }
        Ok(Err(error)) => error,
        Err(_) => CoreError::new(
            ErrorCode::Unknown,
            "no mutation reply within the call deadline",
        ),
    };
    if !has_readback {
        return Err(failure);
    }
    match read_mutation(data_dir, name, id, &params, deadline).await {
        Ok(Some(value)) => Ok(value),
        Ok(None) | Err(_) => Err(failure),
    }
}

async fn read_mutation(
    data_dir: &Path,
    name: &str,
    id: &str,
    params: &Value,
    deadline: Instant,
) -> eliot_core::Result<Option<Value>> {
    if name == "command.submit"
        && ((params["verb"] == "launch" && params["args"]["task_intake"] == true)
            || (params["verb"] == "configure" && params["args"].get("scope").is_some()))
    {
        match read_receipt(data_dir, "task.admission.get", params.clone(), deadline).await {
            Ok(receipt) if !receipt.is_null() => return Ok(Some(receipt)),
            // An ordinary launch has a command row. Older daemons and Agent
            // callers use the ordinary command readback path.
            Ok(_) => {}
            Err(error) if matches!(error.code, ErrorCode::Unsupported | ErrorCode::NotAllowed) => {}
            Err(error) => return Err(error),
        }
    }
    match name {
        "launch.enqueue" => {
            let value =
                read_receipt(data_dir, "launch.intent.get", json!({"id": id}), deadline).await?;
            Ok((value["id"] == id).then_some(value))
        }
        "task.steer" | "task.interrupt" => {
            // The mutation id is the turn-control op id; the receipt has
            // the exact response shape.
            let query = TaskTurnControlGetRequest {
                task_id: params["task_id"].as_str().unwrap_or_default().to_owned(),
                op_id: id.to_owned(),
            };
            query.validate()?;
            let value =
                read_receipt(data_dir, "task.turn_control.get", json!(query), deadline).await?;
            let receipt: TaskTurnControlReceipt = serde_json::from_value(value)
                .map_err(|_| CoreError::new(ErrorCode::Unknown, "invalid turn-control readback"))?;
            query.validate_response(&receipt)?;
            Ok(Some(json!(receipt)))
        }
        "cleanup.apply" | "cleanup.apply_all" => {
            let value =
                read_receipt(data_dir, "cleanup.status", json!({"id": id}), deadline).await?;
            let response: CleanupJobStatus = serde_json::from_value(value.clone())
                .map_err(|_| CoreError::new(ErrorCode::Unknown, "invalid cleanup readback"))?;
            if response.id != id {
                return Ok(None);
            }
            render::observe(&value);
            if name == "cleanup.apply_all" {
                Ok(Some(value))
            } else {
                Ok(response
                    .apply
                    .and_then(|apply| (params["plan_id"] == apply.plan_id).then(|| json!(apply))))
            }
        }
        _ => {
            let request = CommandGetRequest::new(id);
            let value = read_receipt(data_dir, "command.get", json!(request), deadline).await?;
            let command: CoreCommand = serde_json::from_value(value)
                .map_err(|_| CoreError::new(ErrorCode::Unknown, "invalid command readback"))?;
            request.validate_response(&command)?;
            if command.method != name {
                return Ok(None);
            }
            if name != "command.submit" {
                render::observe(&json!({"state": command.state}));
                return Ok(command.outcome);
            }
            if params["verb"] != command.verb
                || params["target"]
                    .as_str()
                    .is_some_and(|target| Some(target) != command.target.as_deref())
                || params["selector"].as_str() != command.selector.as_deref()
                || params["expected_generation"].as_i64() != command.expected_generation
                || params["request_id"].as_str() != command.request_id.as_deref()
                || params["probe"].as_bool().unwrap_or(false) != command.probe
                || params["expected_turn_id"]
                    .as_str()
                    .is_some_and(|turn| Some(turn) != command.turn_id.as_deref())
                || params["args"].as_object().is_none_or(|args| {
                    args.iter()
                        .any(|(key, value)| command.args.get(key) != Some(value))
                })
            {
                return Ok(None);
            }
            render::observe(&json!({"state": command.state}));
            let linked_command = if (eliot_core::is_start_verb(&command.verb)
                || command.verb == "send")
                && params
                    .pointer("/args/text")
                    .and_then(Value::as_str)
                    .is_some_and(|value| !value.trim().is_empty())
            {
                let query = CommandChildrenRequest::new(&command.id);
                let children =
                    read_receipt(data_dir, "command.children", json!(query), deadline).await?;
                let children: CommandChildrenResponse =
                    serde_json::from_value(children).map_err(|_| {
                        CoreError::new(ErrorCode::Unknown, "invalid linked command readback")
                    })?;
                query.validate_response(&children)?;
                let expected = format!("{}/send", command.id);
                children
                    .children
                    .into_iter()
                    .find(|child| child.verb == "send" && child.id == expected)
                    .map(|child| child.id)
            } else {
                None
            };
            Ok(Some(json!(CommandSubmitResponse {
                command_id: command.id,
                agent: command.target,
                generation: command.generation,
                state: command.state,
                outcome: command.outcome,
                linked_command,
            })))
        }
    }
}

async fn read_receipt(
    data_dir: &Path,
    name: &str,
    params: Value,
    deadline: Instant,
) -> eliot_core::Result<Value> {
    let probe = if name == "command.get"
        && let Some(id) = params["id"].as_str()
    {
        Some(SwarmWaitRequest::new(
            vec![id.to_owned()],
            Vec::new(),
            "all",
            0,
        ))
    } else {
        None
    };
    loop {
        let read = async {
            if let Some(probe) = &probe {
                // Admission may still commit after the caller lost its reply.
                // A wait snapshot represents an absent command as a status.
                let snapshot: SwarmWaitResponse =
                    eliot_client::client_call_typed(data_dir, "swarm.wait", probe).await?;
                probe.validate_response(&snapshot)?;
                if snapshot.results[0].status == "not_found" {
                    return Ok(None);
                }
            }
            eliot_client::client_call(data_dir, name, params.clone())
                .await
                .map(Some)
        };
        match timeout_at(deadline, read).await {
            Ok(Ok(Some(value))) => return Ok(value),
            Ok(Ok(None)) => {}
            Ok(Err(error))
                if error.code == ErrorCode::NotFound
                    || super::waits::retryable_wait_read(&error) => {}
            Ok(Err(error)) => return Err(error),
            Err(_) => {
                return Err(CoreError::new(
                    ErrorCode::Unknown,
                    "mutation readback deadline elapsed",
                ));
            }
        }
        if Instant::now() >= deadline {
            return Err(CoreError::new(
                ErrorCode::Unknown,
                "mutation readback deadline elapsed",
            ));
        }
        super::waits::pause(deadline).await;
    }
}

pub(crate) fn submit_request(
    supplied_id: Option<String>,
    target: Option<String>,
    verb: &str,
    args: Value,
) -> Result<SubmitCommand, Failure> {
    Ok(SubmitCommand::submit(
        mutation_id(supplied_id)?,
        target,
        verb,
        args,
    ))
}

pub(crate) async fn submit_command(
    data_dir: &Path,
    params: &SubmitCommand,
) -> Result<CommandSubmitResponse, Failure> {
    submit_command_at(data_dir, params, None).await
}

pub(super) async fn submit_command_at(
    data_dir: &Path,
    params: &SubmitCommand,
    deadline: Option<Instant>,
) -> Result<CommandSubmitResponse, Failure> {
    params.validate().map_err(Failure::for_mutation)?;
    let payload = serde_json::to_value(params)
        .map_err(|_| Failure::new(2, "command request could not be serialized"))?;
    let deadline =
        deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(DEFAULT_WAIT_SECONDS));
    let value = call_mutation(data_dir, "command.submit", payload, deadline)
        .await
        .map_err(Failure::for_mutation)?;
    let response = CommandSubmitResponse::deserialize(&value)
        .map_err(|_| Failure::new(4, "command.submit returned a malformed result"))?;
    params
        .validate_response(&response)
        .map_err(Failure::invalid_response)?;
    render::observe(&value);
    Ok(response)
}

pub(crate) async fn submit_and_print(
    data_dir: &Path,
    params: &SubmitCommand,
    json_output: bool,
) -> Result<u8, Failure> {
    let result = submit_command(data_dir, params).await?;
    print_value(&submit_value(&result)?, json_output);
    Ok(response_exit_code(result.state))
}

pub(crate) fn submit_value(response: &CommandSubmitResponse) -> Result<Value, Failure> {
    serde_json::to_value(response)
        .map_err(|_| Failure::new(4, "command.submit response is invalid"))
}

pub(crate) fn validate_limit(limit: usize) -> Result<(), Failure> {
    if !(1..=1_000).contains(&limit) {
        return Err(Failure::new(2, "--limit must be between 1 and 1000"));
    }
    Ok(())
}

pub(crate) fn wait_deadline(seconds: u64) -> Result<Instant, Failure> {
    if seconds == 0 {
        return Err(Failure::new(
            2,
            "--timeout-seconds must be greater than zero",
        ));
    }
    Instant::now()
        .checked_add(Duration::from_secs(seconds))
        .ok_or_else(|| Failure::new(2, "--timeout-seconds is too large"))
}

/// A deferred launch has an intent but no linked input until Account admission.
pub(super) async fn finish_launch(
    data_dir: &Path,
    submitted: CommandSubmitResponse,
    wait: bool,
    has_prompt: bool,
    deadline: Instant,
    json_output: bool,
) -> Result<u8, Failure> {
    if let Some(receipt) = submitted
        .outcome
        .as_ref()
        .and_then(|value| value.get("task"))
    {
        let task: eliot_core::api::TaskMutationResponse =
            serde_json::from_value(receipt.clone())
                .map_err(|_| Failure::new(4, "managed launch returned an invalid Task receipt"))?;
        print_value(&json!(task), json_output);
        return Ok(0);
    }
    let submit_exit = response_exit_code(submitted.state);
    if matches!(submit_exit, 1 | 3 | 4) {
        print_value(&submit_value(&submitted)?, json_output);
        return Ok(submit_exit);
    }

    let root_id = &submitted.command_id;
    let queued = submitted
        .outcome
        .as_ref()
        .and_then(|value| value.get("launch_intent"));
    if let Some(intent) = queued {
        if !wait {
            print_value(intent, json_output);
            return Ok(0);
        }
        let request = SwarmWaitRequest::new(vec![root_id.clone()], Vec::new(), "all", 0);
        let settled = WaitClient::Caller(data_dir)
            .wait_set(request, deadline)
            .await?;
        if !settled.is_some_and(|reply| reply.completed) {
            return Err(super::waits::unsettled(root_id, "launch queued"));
        }
        let view: eliot_core::api::LaunchIntentView = wait_read(
            eliot_client::client_call_typed(
                data_dir,
                "launch.intent.get",
                &eliot_core::api::LaunchIntentGetRequest {
                    id: root_id.clone(),
                },
            ),
            deadline,
            root_id,
            "launch intent read unavailable",
        )
        .await?;
        if view.id != *root_id {
            return Err(Failure::new(4, "launch intent response id differs"));
        }
        if view.state == eliot_core::api::LaunchIntentState::Rejected {
            print_value(&json!(view), json_output);
            return Ok(3);
        }
        if view.command_id.as_ref() != Some(root_id) {
            return Err(super::waits::unsettled(
                root_id,
                "launch command is not yet confirmed",
            ));
        }
    }
    if !wait {
        let command = wait_for_command(data_dir, root_id, deadline).await?;
        let exit_code = response_exit_code(command.state);
        print_value(&command_value(command)?, json_output);
        return Ok(exit_code);
    }

    let (completed, exit_code) = if has_prompt {
        let queued_link = queued.map(|_| format!("{root_id}/send"));
        let linked = submitted
            .linked_command
            .as_deref()
            .or(queued_link.as_deref())
            .ok_or_else(|| Failure::new(4, "launch response omitted its linked input command"))?;
        let turn = wait_for_linked_turn(data_dir, root_id, linked, deadline).await?;
        let exit_code = turn_exit_code(&turn);
        (turn_value(turn)?, exit_code)
    } else {
        // Promptless launch carries no turn to judge: readiness is
        // the root command applying, not a turn outcome.
        let command = wait_for_command(data_dir, root_id, deadline).await?;
        let exit_code = response_exit_code(command.state);
        (command_value(command)?, exit_code)
    };
    print_value(&completed, json_output);
    Ok(exit_code)
}

/// Wait server-side until the command is terminal and return its record. A
/// command bound to a turn completes only when that turn does.
pub(crate) async fn wait_for_command(
    data_dir: &Path,
    command_id: &str,
    deadline: Instant,
) -> Result<CoreCommand, Failure> {
    let command = WaitClient::Caller(data_dir)
        .command(command_id, deadline)
        .await?;
    command_state_result(&command)?;
    Ok(command)
}

pub(crate) async fn wait_for_turn(
    data_dir: &Path,
    command_id: &str,
    deadline: Instant,
) -> Result<CoreTurn, Failure> {
    // The wait ends when the command fails or its bound turn settles.
    let command = wait_for_command(data_dir, command_id, deadline).await?;
    let (Some(agent), Some(generation), Some(turn_id)) =
        (command.target, command.generation, command.turn_id)
    else {
        return Err(Failure::new(4, "command readback binding is invalid"));
    };
    let params = TurnGetRequest::new(agent, generation, turn_id);
    params.validate().map_err(Failure::readback)?;
    let turn: CoreTurn = wait_read(
        eliot_client::client_call_typed(data_dir, "turn.get", &params),
        deadline,
        &format!("command {command_id}"),
        "exact turn read unavailable",
    )
    .await?;
    params.validate_response(&turn).map_err(Failure::readback)?;
    match turn.state {
        TurnState::Completed => Ok(turn),
        TurnState::Unknown => Err(Failure::new(4, "turn outcome is unknown")),
        TurnState::Running => Err(Failure::new(
            4,
            "turn outcome is unknown; exact turn still running",
        )),
    }
}

/// Wait for a launch/resume linked SEND turn. When the linked input is
/// cancelled because its parent start failed, report the parent launch
/// failure rather than only the cancellation.
pub(crate) async fn wait_for_linked_turn(
    data_dir: &Path,
    root_id: &str,
    linked_id: &str,
    deadline: Instant,
) -> Result<CoreTurn, Failure> {
    match wait_for_turn(data_dir, linked_id, deadline).await {
        Ok(turn) => Ok(turn),
        Err(linked) if linked.exit_code == INTERRUPTED_EXIT_CODE => {
            let params = CommandGetRequest::new(root_id);
            if params.validate().is_err() {
                return Err(linked);
            }
            // Best-effort diagnostic within the remaining budget: the final
            // root readback must not outlive the wait deadline, and the
            // linked outcome stays authoritative when the budget is gone or
            // the readback fails.
            let root: CoreCommand = match timeout_at(
                deadline,
                eliot_client::client_call_typed(data_dir, "command.get", &params),
            )
            .await
            {
                Ok(Ok(command)) => command,
                _ => return Err(linked),
            };
            if params.validate_response(&root).is_err() {
                return Err(linked);
            }
            match command_state_result(&root) {
                Ok(_) => Err(linked),
                Err(root_failure) if root_failure.exit_code == INTERRUPTED_EXIT_CODE => Err(linked),
                Err(root_failure) => Err(root_failure),
            }
        }
        Err(other) => Err(other),
    }
}

/// True means applied; false means still open. Known terminal errors retain their
/// contract exit code and never imply that the native effect can be retried.
/// A cancelled command is an interrupted wait (exit 7), never success.
pub(crate) fn command_state_result(command: &CoreCommand) -> Result<bool, Failure> {
    match command.state {
        CommandState::Applied => Ok(true),
        CommandState::Rejected => Err(Failure::from_command(
            3,
            "command was rejected before native I/O",
            command,
        )),
        CommandState::Failed => Err(Failure::from_command(1, "command failed", command)),
        CommandState::Unknown => Err(Failure::from_command(
            4,
            "command outcome is unknown",
            command,
        )),
        CommandState::Cancelled => Err(Failure::from_command(
            INTERRUPTED_EXIT_CODE,
            "command was cancelled",
            command,
        )),
        CommandState::Accepted | CommandState::Queued | CommandState::Dispatched => Ok(false),
    }
}

/// Exit code for an interrupted or cancelled wait: the waited task ended
/// without success but not as a definite failure. A successful `interrupt`
/// command itself still exits 0; waiting on the interrupted original does not.
pub(crate) const INTERRUPTED_EXIT_CODE: u8 = 7;

pub(crate) async fn sleep_before_deadline(deadline: Instant) -> Result<(), Failure> {
    #[expect(
        clippy::disallowed_methods,
        reason = "The CLI uses a bounded wait between readback polls"
    )]
    let poll_interval = sleep(WAIT_POLL_INTERVAL);
    timeout_at(deadline, poll_interval)
        .await
        .map_err(|_| Failure::timeout())
}

pub(crate) fn response_exit_code(state: CommandState) -> u8 {
    match state {
        CommandState::Accepted | CommandState::Queued | CommandState::Applied => 0,
        CommandState::Rejected => 3,
        CommandState::Failed => 1,
        CommandState::Cancelled => INTERRUPTED_EXIT_CODE,
        CommandState::Unknown => 4,
        CommandState::Dispatched => 6,
    }
}

/// Exit code for one settled prompted wait. Lifecycle (`TurnState::Completed`)
/// and outcome stay separate facts: only a positively recognized `success`
/// exits 0. Supported native failures exit 1, interruption/cancellation
/// exits 7, and unknown or unclassified terminal statuses exit 4. The stored
/// outcome is already harness-aware for rows written before canonical
/// outcomes existed; the inline fallback classifies generically and never as
/// success.
pub(crate) fn turn_exit_code(turn: &CoreTurn) -> u8 {
    match turn.state {
        TurnState::Completed => {
            let outcome = turn
                .outcome
                .unwrap_or_else(|| TurnOutcome::classify_legacy_status(turn.status.as_deref()));
            match outcome {
                TurnOutcome::Success => 0,
                TurnOutcome::Failure => 1,
                TurnOutcome::Interrupted => INTERRUPTED_EXIT_CODE,
                TurnOutcome::Unknown => 4,
            }
        }
        TurnState::Unknown => 4,
        TurnState::Running => 6,
    }
}

pub(crate) fn command_value(command: CoreCommand) -> Result<Value, Failure> {
    serde_json::to_value(command).map_err(|_| Failure::new(4, "command readback is unavailable"))
}

pub(crate) fn turn_value(turn: CoreTurn) -> Result<Value, Failure> {
    serde_json::to_value(turn).map_err(|_| Failure::new(4, "turn readback is unavailable"))
}

pub(crate) fn print_value(value: &Value, json_output: bool) {
    render::value(value, json_output);
}

pub(crate) fn print_value_or_human(value: &Value, json_output: bool, human: impl FnOnce()) {
    if json_output {
        render::value(value, true);
    } else {
        human();
    }
}
