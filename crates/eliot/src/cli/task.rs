use super::{
    args::{TaskArgs, TaskCommand, TaskDoneArgs, TaskFactArgs},
    reads::print_task_usage,
    support::{
        Failure, load_text, mutate_and_print, mutation_id, print_value, read_and_print,
        read_checked,
    },
};
use crate::task_edit::{TaskFieldEditPreparation, prepare_task_field_edit, read_field_edit_race};
use eliot_core::api::discovery::Checked;
use eliot_core::api::{
    TaskAdoptRequest, TaskCancelRequest, TaskCreateRequest, TaskDefinition, TaskEditRequest,
    TaskGateDecisionRequest, TaskGateGetRequest, TaskGetRequest, TaskGetResponse,
    TaskInfraFixedRequest, TaskInterruptRequest, TaskListRequest, TaskManagerStartRequest,
    TaskMoveRequest, TaskResumeRequest, TaskSteerRequest, TaskStopRequest,
    TaskTurnControlGetRequest, TaskTurnControlReceipt, TaskTurnControlState,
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
/// startup before this process spends part of it.
const STOP_HOOK_BUDGET: Duration = Duration::from_millis(1_000);
const STOP_HOOK_RETRY: Duration = Duration::from_millis(100);

/// Codex runs the managed Task Stop hook once per Stop execution, in its own
/// process, and never retries a command hook. This process therefore mints
/// the invocation ID once and reuses it for every retry of its daemon call.
/// Any failure prints nothing and exits 0, which Codex applies as continue.
/// The Runtime passes its Stop hook secret only to hook processes; agent
/// tools see it masked, so without it there is nothing to decide.
pub(crate) async fn run_codex_stop_hook(data_dir: &Path) -> Result<u8, Failure> {
    let until = Instant::now() + STOP_HOOK_BUDGET;
    let deadline_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|now| i64::try_from((now + STOP_HOOK_BUDGET).as_millis()).ok());
    let mut input = Vec::new();
    let mut stdin =
        tokio::io::stdin().take(eliot_core::limits::MAX_NATIVE_INBOUND_FRAME_BYTES as u64);
    if !matches!(
        timeout_at(until, stdin.read_to_end(&mut input)).await,
        Ok(Ok(_))
    ) {
        return Ok(0);
    }
    let Ok(input) = serde_json::from_slice::<serde_json::Value>(&input) else {
        return Ok(0);
    };
    if input["hook_event_name"] == "PostToolUse" {
        let whole = input["tool_response"].as_str().is_some_and(|s| {
            !s.is_empty() && !s.starts_with("Warning: truncated output (original token count:")
        });
        let marker = if whole {
            "swarm-read:whole"
        } else {
            "swarm-read:cut"
        };
        println!("{}", serde_json::json!({"systemMessage":marker}));
        return Ok(0);
    }
    let Some(stop_secret) = std::env::var("ELIOT_TASK_STOP_SECRET")
        .ok()
        .filter(|secret| eliot_core::is_task_stop_secret(secret))
    else {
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
        id: ulid::Ulid::generate().to_string(),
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
                if let Ok(TaskStopCallbackResponse::Block { reason }) =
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

fn required_fact(args: TaskFactArgs, id: Option<String>) -> Result<TaskFactRequest, Failure> {
    let text = super::support::required_text(load_text(args.text, args.text_file.as_deref())?)?;
    Ok(TaskFactRequest {
        id: mutation_id(id)?,
        text: Some(text),
        rev: args.rev,
        no_change: false,
    })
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
        TaskTurnControlState::Interrupted => 7,
    };
    let result = serde_json::to_value(receipt)
        .map_err(|_| Failure::new(4, "Task turn control response is invalid"))?;
    print_value(&result, json_output);
    Ok(exit_code)
}

async fn submit_fact(
    data_dir: &std::path::Path,
    json_output: bool,
    kind: TaskFactKind<'_>,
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

async fn current_task(
    data_dir: &Path,
    task_id: &str,
) -> Result<eliot_core::api::TaskSummary, Failure> {
    let request = TaskGetRequest {
        task_id: task_id.to_owned(),
        section: "task.md".to_owned(),
        rev: None,
        content_digest: None,
        offset: None,
    };
    Ok(read_checked(data_dir, &request).await?.task)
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
        let task = current_task(data_dir, task_id).await?;
        let object = value.as_object_mut().ok_or_else(|| {
            Failure::new(
                2,
                "--definition must contain a valid TaskDefinition JSON object",
            )
        })?;
        object.insert(
            "project_id".to_owned(),
            serde_json::Value::String(task.project_id),
        );
    }
    decode_definition(value)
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
                text: load_text(text, text_file.as_deref())?,
                rev,
                no_change,
            };
            submit_fact(&data_dir, json_output, TaskFactKind::Done, request).await
        }
        TaskCommand::Note(args) => {
            let request = required_fact(args, supplied_id)?;
            submit_fact(&data_dir, json_output, TaskFactKind::Note, request).await
        }
        TaskCommand::Blocked(args) => {
            let request = required_fact(args, supplied_id)?;
            submit_fact(&data_dir, json_output, TaskFactKind::Blocked, request).await
        }
        TaskCommand::Create {
            project,
            class,
            definition: path,
            definition_json,
        } => {
            let mut definition = definition_for_project(path, definition_json, &project)?;
            if let Some(class) = class {
                if definition.class.is_some_and(|value| value != class) {
                    return Err(Failure::new(2, "definition class must match --class"));
                }
                definition.class = Some(class);
            }
            let request = TaskCreateRequest {
                id: mutation_id(supplied_id)?,
                definition,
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
                    field_intent: None,
                };
                mutate_and_print!(&data_dir, json_output, request)
            } else {
                match prepare_task_field_edit(&data_dir, id, task_id, expected_rev, fields.into())
                    .await
                    .map_err(Failure::for_read)?
                {
                    TaskFieldEditPreparation::Submit(request) if request.field_intent.is_some() => {
                        let response = match super::support::call_typed(
                            &data_dir,
                            TaskEditRequest::METHOD,
                            &request,
                        )
                        .await
                        {
                            Ok(reply) => {
                                request
                                    .validate_response(&reply)
                                    .map_err(Failure::invalid_response)?;
                                reply
                            }
                            Err(error) => read_field_edit_race(&data_dir, &request, error)
                                .await
                                .map_err(Failure::for_mutation)?,
                        };
                        let result = super::support::encode_checked_reply(&request, &response)?;
                        print_value(&result, json_output);
                        Ok(0)
                    }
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
            let expected_rev = match expected_rev {
                Some(rev) => rev,
                None => current_task(&data_dir, &task_id).await?.rev,
            };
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
        TaskCommand::Move {
            task_id,
            expected_rev,
            route,
        } => {
            let request = TaskMoveRequest {
                id: mutation_id(supplied_id)?,
                task_id,
                expected_rev,
                route_id: route,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::Steer {
            interrupt,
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
            let params = eliot_core::api::TaskSteerParams { request, interrupt };
            submit_turn_control(&data_dir, json_output, &params).await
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
                since_ms: None,
            };
            read_and_print!(&data_dir, json_output, request)
        }
        TaskCommand::History { task_id } => {
            let mut request = TaskGetRequest {
                task_id,
                section: "history".into(),
                rev: None,
                content_digest: None,
                offset: None,
            };
            let mut text = String::new();
            loop {
                let page = read_checked(&data_dir, &request).await?;
                text.push_str(&page.text);
                let Some(next) = page.next_offset else { break };
                request.offset = Some(next);
                request.rev = Some(page.task.rev);
                request.content_digest = Some(page.content_digest);
            }
            if json_output {
                print_value(&serde_json::Value::String(text), true);
            } else {
                super::render::multiline(&text, !text.ends_with('\n'));
            }
            Ok(0)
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
            let response = read_checked(&data_dir, &request).await?;
            if !json_output && let Some(detail) = &response.detail {
                print_task_detail(&response, detail);
            } else {
                let value = super::support::encode_checked_reply(&request, &response)?;
                print_value(&value, json_output);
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
    if let (Some(rev), Some(oid)) = (task.exported_rev, &task.exported_oid) {
        outln!("  work-truth.git rev {rev}: {oid}");
    }
    if let Some(oid) = &task.journal_oid {
        outln!("  Journal: {oid}");
    }

    outln!(
        "  Executor class: {}",
        detail.class.unwrap_or_default().role()
    );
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
    if let Some(stop) = &detail.stop {
        outln!(
            "  Recorded Stop {:?} revision {} generation {} attempt {} operation {}",
            stop.status,
            stop.scope.rev,
            stop.scope.r#gen,
            stop.scope.attempt_id,
            stop.scope.op_id,
        );
        match stop.proof_at_ms {
            Some(at) => outln!("    Proof timestamp (ms): {at}"),
            None => outln!("    Proof timestamp unavailable in this view."),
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
                "    Stop WIP parent {} commit {}",
                wip.parent_oid,
                wip.commit_oid,
            );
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
