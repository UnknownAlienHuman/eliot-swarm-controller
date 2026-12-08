use super::{
    args::{TaskArgs, TaskCommand, TaskDoneArgs, TaskFactArgs, TaskFieldEdits},
    reads::print_task_usage,
    support::{Failure, load_text, mutate_and_print, mutation_id, print_value, read_and_print},
};
use eliot_core::api::discovery::Checked;
use eliot_core::api::{
    MAX_TASK_DEFINITION_BYTES, REDACTION_MARKER, TaskAdoptRequest, TaskCancelRequest,
    TaskCreateRequest, TaskDefinition, TaskEditGetRequest, TaskEditRequest,
    TaskGateDecisionRequest, TaskGateGetRequest, TaskGetRequest, TaskGetResponse,
    TaskInfraFixedRequest, TaskInterruptRequest, TaskListRequest, TaskManagerStartRequest,
    TaskMutationResponse, TaskResumeRequest, TaskSteerRequest, TaskStopRequest,
    TaskTurnControlGetRequest, TaskTurnControlReceipt, TaskTurnControlState, inference::sha256_hex,
};
use eliot_core::{
    ErrorCode, TaskFactKind, TaskFactReceipt, TaskFactRequest, TaskStopCallbackRequest,
    TaskStopCallbackResponse,
};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::time::{Instant, timeout_at};

/// Codex gives the managed Stop hook a two-second deadline, and PowerShell
/// startup before this process spends part of it. The daemon call, including
/// the turn fingerprint, must finish well inside the rest.
const STOP_HOOK_BUDGET: Duration = Duration::from_millis(1_000);
const STOP_HOOK_RETRY: Duration = Duration::from_millis(100);
const STOP_HOOK_INPUT_LIMIT: u64 = 1024 * 1024;

/// Codex runs the managed Task Stop hook once per Stop execution, in its own
/// process, and never retries a command hook. This process therefore mints
/// the invocation ID once and reuses it for every retry of its daemon call.
/// Any failure prints nothing and exits 0, which Codex applies as continue.
/// The Runtime passes its Stop hook secret only to hook processes; agent
/// tools see it masked, so without it there is nothing to decide.
pub(crate) async fn run_codex_stop_hook(data_dir: &Path) -> Result<u8, Failure> {
    let until = Instant::now() + STOP_HOOK_BUDGET;
    let Some(stop_secret) = std::env::var("ELIOT_TASK_STOP_SECRET")
        .ok()
        .filter(|secret| eliot_core::is_task_stop_secret(secret))
    else {
        return Ok(0);
    };
    let id = ulid::Ulid::generate().to_string();
    let deadline_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|now| i64::try_from((now + STOP_HOOK_BUDGET).as_millis()).ok());
    let mut input = Vec::new();
    let mut stdin = tokio::io::stdin().take(STOP_HOOK_INPUT_LIMIT);
    if !matches!(
        timeout_at(until, stdin.read_to_end(&mut input)).await,
        Ok(Ok(_))
    ) {
        return Ok(0);
    }
    let Ok(input) = serde_json::from_slice::<serde_json::Value>(&input) else {
        return Ok(0);
    };
    let (Some(session_id), Some(turn_id), Some(deadline_ms)) = (
        input["session_id"].as_str(),
        input["turn_id"].as_str(),
        deadline_ms,
    ) else {
        return Ok(0);
    };
    if input["hook_event_name"] != "Stop" {
        return Ok(0);
    }
    let request = TaskStopCallbackRequest {
        id,
        session_id: session_id.to_owned(),
        turn_id: turn_id.to_owned(),
        deadline_ms,
        stop_secret,
    };
    let (true, Ok(params)) = (request.validate().is_ok(), serde_json::to_value(&request)) else {
        return Ok(0);
    };
    loop {
        let reply = timeout_at(
            until,
            eliot_client::client_call(data_dir, "task.stop_callback", params.clone()),
        )
        .await;
        match reply {
            Ok(Ok(value)) => {
                if let Ok(TaskStopCallbackResponse::Block { reason, .. }) =
                    serde_json::from_value(value)
                {
                    // PowerShell re-encodes native output with its console
                    // code page, so the reply carries only ASCII.
                    let block = serde_json::json!({"decision": "block", "reason": reason});
                    let mut line = String::new();
                    for unit in block.to_string().encode_utf16() {
                        match u8::try_from(unit) {
                            Ok(byte) if byte.is_ascii() => line.push(char::from(byte)),
                            _ => {
                                use std::fmt::Write as _;
                                let _ = write!(line, "\\u{unit:04x}");
                            }
                        }
                    }
                    use std::io::Write as _;
                    let mut stdout = std::io::stdout().lock();
                    let _ = writeln!(stdout, "{line}");
                    let _ = stdout.flush();
                }
                return Ok(0);
            }
            // A lost reply (`unknown` outcome), a refused connection or a
            // restarting daemon retries under the same ID; the Store returns
            // the retained decision, or continue once the deadline has passed.
            Ok(Err(error))
                if matches!(
                    error.code,
                    ErrorCode::Unknown
                        | ErrorCode::Unavailable
                        | ErrorCode::Busy
                        | ErrorCode::PlatformIo
                ) && Instant::now() + STOP_HOOK_RETRY < until =>
            {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "The Swarm CLI hook retries its own bounded daemon call."
                )]
                tokio::time::sleep(STOP_HOOK_RETRY).await;
            }
            _ => return Ok(0),
        }
    }
}

fn fact_text(text: Option<String>, text_file: Option<PathBuf>) -> Result<Option<String>, Failure> {
    load_text(text, text_file.as_deref())
}

async fn submit_turn_control<R: Checked<Reply = TaskTurnControlReceipt>>(
    data_dir: &std::path::Path,
    json_output: bool,
    request: &R,
) -> Result<u8, Failure> {
    let receipt = super::support::mutate_checked(data_dir, request).await?;
    let exit_code = match receipt.state {
        TaskTurnControlState::Applied | TaskTurnControlState::Queued => 0,
        TaskTurnControlState::Refused | TaskTurnControlState::Unsupported => 3,
        TaskTurnControlState::Unknown => 4,
    };
    let result = serde_json::to_value(receipt)
        .map_err(|_| Failure::new(4, "Task turn control response is invalid"))?;
    print_value(&result, json_output);
    Ok(exit_code)
}

async fn submit_fact(
    data_dir: &std::path::Path,
    json_output: bool,
    kind: TaskFactKind,
    request: TaskFactRequest,
) -> Result<u8, Failure> {
    request.validate(kind).map_err(Failure::for_mutation)?;
    let response: TaskFactReceipt = super::support::call_typed(data_dir, kind.method(), &request)
        .await
        .map_err(Failure::for_mutation)?;
    let result = serde_json::to_value(response)
        .map_err(|_| Failure::new(4, "Task fact response is invalid"))?;
    print_value(&result, json_output);
    Ok(0)
}

fn definition_value(
    path: Option<PathBuf>,
    json: Option<String>,
) -> Result<serde_json::Value, Failure> {
    let input = load_text(json, path.as_deref())?
        .ok_or_else(|| Failure::new(2, "--definition or --definition-json is required"))?;
    let value: serde_json::Value = serde_json::from_str(&input).map_err(|_| {
        Failure::new(
            2,
            "--definition must contain a valid TaskDefinition JSON object",
        )
    })?;
    if !value.is_object() {
        return Err(Failure::new(
            2,
            "--definition must contain a valid TaskDefinition JSON object",
        ));
    }
    Ok(value)
}

fn decode_definition(value: serde_json::Value) -> Result<TaskDefinition, Failure> {
    serde_json::from_value(value).map_err(|_| {
        Failure::new(
            2,
            "--definition must contain a valid TaskDefinition JSON object",
        )
    })
}

fn definition_for_project(
    path: Option<PathBuf>,
    json: Option<String>,
    project: &str,
) -> Result<TaskDefinition, Failure> {
    let mut value = definition_value(path, json)?;
    let object = value
        .as_object_mut()
        .ok_or_else(|| Failure::new(2, "--definition must contain a valid JSON object"))?;
    match object.get("project_id") {
        Some(serde_json::Value::String(definition_project)) if definition_project == project => {}
        Some(serde_json::Value::String(_)) => {
            return Err(Failure::new(
                2,
                "definition project_id must match --project",
            ));
        }
        Some(_) => {}
        None => {
            object.insert(
                "project_id".to_owned(),
                serde_json::Value::String(project.to_owned()),
            );
        }
    }
    decode_definition(value)
}

async fn edit_definition(
    path: Option<PathBuf>,
    json: Option<String>,
    data_dir: &std::path::Path,
    task_id: &str,
) -> Result<TaskDefinition, Failure> {
    let mut value = definition_value(path, json)?;
    let project_is_present = value
        .as_object()
        .is_some_and(|object| object.contains_key("project_id"));
    if !project_is_present {
        let request = TaskGetRequest {
            task_id: task_id.to_owned(),
            section: "task.md".to_owned(),
            rev: None,
            content_digest: None,
            offset: None,
        };
        request.validate().map_err(Failure::for_read)?;
        let response: TaskGetResponse = super::support::call_typed(data_dir, "task.get", &request)
            .await
            .map_err(Failure::for_read)?;
        request
            .validate_response(&response)
            .map_err(Failure::invalid_response)?;
        let object = value.as_object_mut().ok_or_else(|| {
            Failure::new(
                2,
                "--definition must contain a valid TaskDefinition JSON object",
            )
        })?;
        object.insert(
            "project_id".to_owned(),
            serde_json::Value::String(response.task.project_id),
        );
    }
    decode_definition(value)
}

/// A field edit ready to submit, or the original outcome when its
/// mutation id was already admitted for this task.
pub(crate) enum TaskFieldEditPreparation {
    Submit(TaskEditRequest),
    Replayed(TaskMutationResponse),
}

pub(crate) async fn prepare_task_field_edit(
    data_dir: &Path,
    id: String,
    task_id: String,
    expected_rev: Option<i64>,
    fields: TaskFieldEdits,
) -> eliot_core::Result<TaskFieldEditPreparation> {
    use eliot_client::{CheckedCallError, CheckedReplyShape, client_call_checked};
    use eliot_core::Error;

    if fields.goal.is_none()
        && fields.add_criterion.is_empty()
        && fields.scope.is_none()
        && fields.constraint.is_none()
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Specify at least one field to edit",
        ));
    }
    // Probe by mutation id before rebuilding: a retry must present the
    // original outcome instead of re-applying additive fields onto the
    // already-edited definition, which mis-validates as duplicate criteria.
    if let Some(response) = probe_task_edit_receipt(data_dir, &id, &task_id).await? {
        return Ok(TaskFieldEditPreparation::Replayed(response));
    }
    let mut read = TaskGetRequest {
        task_id: task_id.clone(),
        section: "definition".to_owned(),
        rev: expected_rev,
        content_digest: None,
        offset: None,
    };
    let mut text = String::new();
    let (rev, project_id) = loop {
        let page = client_call_checked(data_dir, &read, CheckedReplyShape::ObjectOrNull)
            .await
            .map_err(|error| match error {
                CheckedCallError::Call(error) | CheckedCallError::Reply(error) => error,
                _ => eliot_client::unreadable_daemon_result(TaskGetRequest::METHOD),
            })?;
        if text.len() + page.text.len() > MAX_TASK_DEFINITION_BYTES {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "Task definition exceeds the byte limit",
            ));
        }
        text.push_str(&page.text);
        let Some(next) = page.next_offset else {
            if sha256_hex(text.as_bytes()) != page.content_digest {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Task definition digest does not match",
                ));
            }
            break (page.task.rev, page.task.project_id);
        };
        read.rev = Some(page.task.rev);
        read.content_digest = Some(page.content_digest);
        read.offset = Some(next);
    };
    // The definition view redacts credentials. Never resubmit that view as an edit.
    if text.contains(REDACTION_MARKER) || text.contains("[REDACTED:") {
        return Err(Error::new(
            ErrorCode::Invalid,
            "The definition view contains redacted text. Supply a complete definition and its revision to edit this Task.",
        ));
    }
    let mut definition: TaskDefinition = serde_json::from_str(&text)
        .map_err(|_| Error::new(ErrorCode::SourceIntegrity, "Task definition is invalid"))?;
    if definition.project_id.is_empty() {
        definition.project_id = project_id;
    } else if definition.project_id != project_id {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Task definition Project does not match",
        ));
    }
    if let Some(goal) = fields.goal {
        definition.goal = goal;
    }
    definition.criteria.extend(fields.add_criterion);
    if let Some(scope) = fields.scope {
        definition.scope = scope;
    }
    if let Some(constraints) = fields.constraint {
        definition.constraints = constraints;
    }
    let request = TaskEditRequest {
        id,
        task_id,
        expected_rev: rev,
        definition,
    };
    request.validate()?;
    Ok(TaskFieldEditPreparation::Submit(request))
}

/// Read back the retained receipt for a Task edit mutation id, if the
/// daemon admitted it for this task. A missing receipt means a fresh id.
/// A denied or ambiguous probe leaves the submit as the arbiter, as before:
/// the owner-only read is not authorized for agent callers.
async fn probe_task_edit_receipt(
    data_dir: &Path,
    id: &str,
    task_id: &str,
) -> eliot_core::Result<Option<TaskMutationResponse>> {
    use eliot_client::{CheckedCallError, CheckedReplyShape, client_call_checked};

    let probe = TaskEditGetRequest {
        task_id: task_id.to_owned(),
        id: id.to_owned(),
    };
    match client_call_checked(data_dir, &probe, CheckedReplyShape::ObjectOrNull).await {
        Ok(response) => Ok(Some(response)),
        Err(CheckedCallError::Call(error) | CheckedCallError::Reply(error))
            if error.code == ErrorCode::NotFound =>
        {
            Ok(None)
        }
        Err(CheckedCallError::Call(error) | CheckedCallError::Reply(error))
            if matches!(
                error.code,
                ErrorCode::Unknown | ErrorCode::AdmissionUnknown | ErrorCode::NotAllowed
            ) =>
        {
            Ok(None)
        }
        Err(CheckedCallError::Call(error) | CheckedCallError::Reply(error)) => Err(error),
        Err(_) => Ok(None),
    }
}

pub(crate) async fn run(
    args: TaskArgs,
    data_dir: PathBuf,
    json_output: bool,
    supplied_id: Option<String>,
) -> Result<u8, Failure> {
    let result = run_command(args, data_dir, json_output, supplied_id).await;
    result.map_err(|mut failure| {
        if matches!(
            failure.code.as_deref(),
            Some("id_conflict" | "id_expired" | "stale_revision" | "transition_not_allowed")
        ) {
            failure.exit_code = 3;
        }
        failure
    })
}

async fn run_command(
    args: TaskArgs,
    data_dir: PathBuf,
    json_output: bool,
    supplied_id: Option<String>,
) -> Result<u8, Failure> {
    match args.command {
        TaskCommand::Done(TaskDoneArgs {
            rev,
            text,
            text_file,
            no_change,
        }) => {
            let request = TaskFactRequest {
                id: mutation_id(supplied_id)?,
                text: fact_text(text, text_file)?,
                rev,
                no_change,
            };
            submit_fact(&data_dir, json_output, TaskFactKind::Done, request).await
        }
        TaskCommand::Note(TaskFactArgs {
            rev,
            text,
            text_file,
        }) => {
            let text = super::support::required_text(fact_text(text, text_file)?)?;
            let request = TaskFactRequest {
                id: mutation_id(supplied_id)?,
                text: Some(text),
                rev,
                no_change: false,
            };
            submit_fact(&data_dir, json_output, TaskFactKind::Note, request).await
        }
        TaskCommand::Blocked(TaskFactArgs {
            rev,
            text,
            text_file,
        }) => {
            let text = super::support::required_text(fact_text(text, text_file)?)?;
            let request = TaskFactRequest {
                id: mutation_id(supplied_id)?,
                text: Some(text),
                rev,
                no_change: false,
            };
            submit_fact(&data_dir, json_output, TaskFactKind::Blocked, request).await
        }
        TaskCommand::Create {
            project,
            definition: path,
            definition_json,
        } => {
            let request = TaskCreateRequest {
                id: mutation_id(supplied_id)?,
                definition: definition_for_project(path, definition_json, &project)?,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::Adopt { request } => {
            let body = load_text(None, Some(&request))?
                .ok_or_else(|| Failure::new(2, "An adoption request is required"))?;
            let request: TaskAdoptRequest = serde_json::from_str(&body)
                .map_err(|_| Failure::new(2, "The file must contain a valid adoption request"))?;
            if supplied_id.as_ref().is_some_and(|id| id != &request.id) {
                return Err(Failure::new(2, "--id must match the adoption request ID"));
            }
            mutate_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::ManagerStart {
            task_id,
            expected_rev,
        } => {
            let request = TaskManagerStartRequest {
                id: mutation_id(supplied_id)?,
                task_id,
                expected_rev,
            };
            let response = super::support::mutate_checked(&data_dir, &request).await?;
            let exit_code = if response.attempt.is_some() { 0 } else { 3 };
            let result = super::support::encode_checked_reply(&request, &response)?;
            print_value(&result, json_output);
            Ok(exit_code)
        }
        TaskCommand::Edit {
            task_id,
            expected_rev,
            definition: path,
            definition_json,
            fields,
        } => {
            let id = mutation_id(supplied_id)?;
            if path.is_some() || definition_json.is_some() {
                let request = TaskEditRequest {
                    id,
                    expected_rev: expected_rev.ok_or_else(|| {
                        Failure::new(2, "A complete definition requires --expected-rev")
                    })?,
                    definition: edit_definition(path, definition_json, &data_dir, &task_id).await?,
                    task_id,
                };
                mutate_and_print!(&data_dir, json_output, request)
            } else {
                match prepare_task_field_edit(&data_dir, id, task_id, expected_rev, fields)
                    .await
                    .map_err(Failure::for_read)?
                {
                    TaskFieldEditPreparation::Submit(request) => {
                        mutate_and_print!(&data_dir, json_output, request)
                    }
                    TaskFieldEditPreparation::Replayed(response) => {
                        let result = serde_json::to_value(&response)
                            .map_err(|_| Failure::new(4, "task.edit response is invalid"))?;
                        print_value(&result, json_output);
                        Ok(0)
                    }
                }
            }
        }
        TaskCommand::Cancel {
            task_id,
            expected_rev,
            reason,
        } => {
            let request = TaskCancelRequest {
                id: mutation_id(supplied_id)?,
                task_id,
                expected_rev,
                reason,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::Stop {
            task_id,
            expected_rev,
            reason,
        } => {
            let request = TaskStopRequest {
                id: mutation_id(supplied_id)?,
                task_id,
                expected_rev,
                reason,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::Resume {
            task_id,
            expected_rev,
        } => {
            let request = TaskResumeRequest {
                id: mutation_id(supplied_id)?,
                task_id,
                expected_rev,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::Steer {
            task_id,
            text,
            expected_rev,
            generation,
            attempt_id,
        } => {
            let request = TaskSteerRequest {
                id: mutation_id(supplied_id)?,
                task_id,
                expected_rev,
                r#gen: generation,
                attempt_id,
                text,
            };
            submit_turn_control(&data_dir, json_output, &request).await
        }
        TaskCommand::Interrupt {
            task_id,
            expected_rev,
            generation,
            attempt_id,
        } => {
            let request = TaskInterruptRequest {
                id: mutation_id(supplied_id)?,
                task_id,
                expected_rev,
                r#gen: generation,
                attempt_id,
            };
            submit_turn_control(&data_dir, json_output, &request).await
        }
        TaskCommand::TurnControl { task_id, op_id } => {
            let request = TaskTurnControlGetRequest { task_id, op_id };
            read_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::InfraFixed {
            task_id,
            expected_rev,
        } => {
            let request = TaskInfraFixedRequest {
                id: mutation_id(supplied_id)?,
                task_id,
                expected_rev,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::Gate {
            task_id,
            workspace_id,
        } => {
            let request = TaskGateGetRequest {
                task_id,
                workspace_id,
            };
            read_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::GateDecide {
            task_id,
            expected_rev,
            gate_id,
            reject,
        } => {
            let request = TaskGateDecisionRequest {
                id: mutation_id(supplied_id)?,
                task_id,
                expected_rev,
                gate_id,
                reject,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::List { limit, after } => {
            let request = TaskListRequest {
                limit,
                after,
                project_id: None,
            };
            read_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::Get {
            task_id,
            section,
            rev,
            content_digest,
            offset,
        } => {
            let request = TaskGetRequest {
                task_id,
                section,
                rev,
                content_digest,
                offset,
            };
            request.validate().map_err(Failure::for_read)?;
            let response: TaskGetResponse =
                super::support::call_typed(&data_dir, "task.get", &request)
                    .await
                    .map_err(Failure::for_read)?;
            request
                .validate_response(&response)
                .map_err(Failure::invalid_response)?;
            if json_output {
                let value = serde_json::to_value(&response)
                    .map_err(|_| Failure::new(4, "task.get response is invalid"))?;
                print_value(&value, true);
            } else if let Some(detail) = &response.detail {
                print_task_detail(&response, detail);
            } else {
                let value = serde_json::to_value(&response)
                    .map_err(|_| Failure::new(4, "task.get response is invalid"))?;
                print_value(&value, false);
            }
            Ok(0)
        }
    }
}

fn print_task_detail(response: &TaskGetResponse, detail: &eliot_core::api::TaskDetailState) {
    let task = &response.task;
    outln!(
        "Task {} rev {} gen {} status {:?}{}",
        task.task_id,
        task.rev,
        task.r#gen,
        task.status,
        task.title
            .as_deref()
            .map_or_else(String::new, |title| format!(" — {title}"))
    );
    if response.section != "detail" {
        outln!("{}", response.text);
        return;
    }

    if let Some(blocker) = &response.claim_blocker {
        outln!("  Claim blocked: {:?}", blocker.reason);
        if !blocker.blocking_ids.is_empty() {
            outln!("    Blocking IDs: {}", blocker.blocking_ids.join(", "));
        }
        if let Some(detail) = &blocker.detail {
            outln!("    {detail}");
        }
        if let Some(retry_at_ms) = blocker.retry_at_ms {
            outln!("    Retry at: {retry_at_ms}");
        }
    }
    if let Some(wait) = &detail.wait {
        outln!("  Wait: {}", wait.reason);
        outln!("    Next step: {}", wait.next_step);
        if let Some(owner_action) = &wait.owner_action {
            outln!("    Owner action: {owner_action}");
        }
        if let Some(next_at_ms) = wait.next_at_ms {
            outln!("    Next at: {next_at_ms}");
        }
    }
    if detail.history.attempts.is_empty() {
        outln!("  No retained Task Attempt history.");
    }
    for attempt in &detail.history.attempts {
        outln!(
            "  Attempt {} generation {} revision {} {:?} {:?}",
            attempt.attempt_id,
            attempt.generation,
            attempt.authorized_rev,
            attempt.role,
            attempt.status,
        );
        if let Some(scope) = &attempt.native_scope {
            outln!("    Native scope {scope}");
        }
        if let Some(native_ref) = &attempt.native_ref {
            outln!("    Native reference {native_ref}");
        }
        if attempt.source_receipts.is_empty() {
            outln!("    No retained Runtime source receipts.");
        }
        for receipt in &attempt.source_receipts {
            outln!(
                "    Runtime source receipt scope {:?} cursor {} batch {} digest {} events {}..{}",
                receipt.scope,
                receipt.cursor.as_deref().unwrap_or("unknown"),
                receipt.batch_id.as_deref().unwrap_or("unknown"),
                receipt.digest_hex.as_deref().unwrap_or("unknown"),
                receipt
                    .first_seq
                    .map_or_else(|| "unknown".to_owned(), |seq| seq.to_string()),
                receipt
                    .last_seq
                    .map_or_else(|| "unknown".to_owned(), |seq| seq.to_string()),
            );
        }
        if attempt.source_receipts_truncated {
            outln!("    Earlier Runtime source receipts are omitted.");
        }
        if attempt.turns.is_empty() {
            outln!("    No retained turn receipts.");
        }
        for turn in &attempt.turns {
            outln!(
                "    Turn {} Task rev {} runtime {} operation {} event {} source {} kind {}",
                turn.turn_id,
                turn.task_rev,
                turn.runtime_id,
                turn.op_id,
                turn.event_seq,
                turn.source,
                turn.kind,
            );
        }
        for wip in &attempt.stop_wips {
            outln!(
                "    Stop WIP {:?} proof {:?} at {} parent {} commit {} ref {} scope {:?}",
                wip.status,
                wip.proof_kind,
                wip.settled_at_ms,
                wip.parent_oid,
                wip.commit_oid,
                wip.reference,
                wip.scope,
            );
            let scan = serde_json::to_string(&wip.scan).unwrap_or_else(|_| "unknown".to_owned());
            outln!("      Secret scan {scan}");
        }
        if attempt.turns_truncated {
            outln!("    Earlier turn receipts are omitted.");
        }
        if attempt.stop_wips_truncated {
            outln!("    Earlier Stop WIP receipts are omitted.");
        }
    }
    if detail.history.truncated {
        outln!("  Earlier Attempts are omitted.");
    }
    print_task_usage(&task.task_id, &detail.usage);
}
