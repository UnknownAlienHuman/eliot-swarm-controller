use super::*;

pub(super) fn turn_activity_notification(method: &str) -> bool {
    (method.starts_with("item/") && !matches!(method, "item/started" | "item/completed"))
        || matches!(method, "turn/diff/updated" | "turn/plan/updated")
}

pub(super) fn is_advisory_notification(method: &str) -> bool {
    matches!(
        method,
        "thread/status/changed"
            | "thread/readState/changed"
            | "skills/changed"
            | "turn/diff/updated"
            | "mcpServer/startupStatus/updated"
            | "item/commandExecution/terminalInteraction"
            | "model/safetyBuffering/updated"
    )
}

pub(super) fn has_non_user_items(items: &[Value]) -> bool {
    items.iter().any(|item| item["type"] != "userMessage")
}

/// One classification of a failed native terminal for live completion, the
/// Task fact and snapshot. A policy refusal is its own origin, never an outage.
pub(crate) fn failed_turn_origin(
    error: Option<&NativeTurnError>,
    provider_response_withheld: bool,
) -> (eliot_core::FailureOrigin, &'static str) {
    use eliot_core::FailureOrigin;
    if provider_response_withheld {
        return (
            FailureOrigin::Provider,
            "Codex final failed turn error matches the provider hardware-key response-withheld message",
        );
    }
    let origin = error.map_or(FailureOrigin::Unknown, NativeTurnError::failure_origin);
    let evidence = match origin {
        FailureOrigin::ProviderPolicy => "CodexErrorInfo reports cyberPolicy",
        FailureOrigin::Provider => {
            "CodexErrorInfo reports structured upstream rate, quota, auth, model or HTTP failure"
        }
        FailureOrigin::Harness => "native turn error without a structured upstream signal",
        _ => "native failed terminal omitted its error classification",
    };
    (origin, evidence)
}

/// Retain the native refusal reason as a diagnostic, separate from route restrictions.
pub(crate) fn attach_native_error(
    data: &mut Value,
    error: Option<&NativeTurnError>,
    policy: &SecretPolicy,
) {
    let Some(error) = error else { return };
    let code = if error.is_cyber_policy_refusal() {
        Some(eliot_core::CYBER_POLICY_REFUSAL)
    } else {
        error
            .ambiguous_response_429()
            .then_some(eliot_core::CODEX_AMBIGUOUS_RESPONSE_429)
    };
    eliot_plugin::session::attach_native_error_with_code(data, Some(&error.message), code, policy);
}

pub(super) fn native_error_notice_kind(
    error: &NativeTurnError,
    will_retry: bool,
) -> NativeNoticeKind {
    if !will_retry {
        return NativeNoticeKind::Error;
    }
    let errors = crate::settings::load_or_defaults().errors;
    let reconnecting = error
        .codex_error_info
        .as_ref()
        .and_then(Value::as_object)
        .filter(|variants| variants.len() == 1)
        .is_some_and(|variants| {
            variants.keys().any(|variant| {
                variant != errors.too_many_attempts_kind.as_str()
                    && errors
                        .http_failure_kinds
                        .iter()
                        .any(|known| known == variant)
            })
        });
    if reconnecting {
        NativeNoticeKind::Reconnecting
    } else {
        NativeNoticeKind::Retrying
    }
}

pub(super) fn native_notice_data(
    turn_id: &str,
    kind: NativeNoticeKind,
    error: &NativeTurnError,
    policy: &SecretPolicy,
) -> Result<Value> {
    let mut data = json!({});
    shared_attach_native_error(&mut data, Some(&error.message), policy);
    let native_error = &data["native_error"];
    eliot_plugin::session::encode_notice(NativeNotice {
        turn_id: turn_id.to_owned(),
        kind,
        provider_kind: error
            .provider_restriction()
            .map(|restriction| restriction.kind),
        message: native_error["message"]
            .as_str()
            .filter(|message| !message.trim().is_empty())
            .map(str::to_owned),
        truncated: native_error["truncated"].as_bool().unwrap_or(false),
    })
}

pub(super) fn validate_thread_and_turn(
    status: &EventStatus,
    thread_id: &str,
    turn_id: &str,
) -> Result<()> {
    if status.thread_id.as_deref() != Some(thread_id) || turn_id.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Codex notification did not belong to the owned native thread",
        ));
    }
    Ok(())
}

/// Shared native event identity with the Codex prefix, kept under the
/// local path for this processor's call sites.
pub(super) fn event_id(
    thread_id: &str,
    turn_id: &str,
    item_id: &str,
    kind: &str,
) -> Result<String> {
    shared_event_id(thread_id, turn_id, item_id, kind, "codex", "Codex")
}

/// The command a `commandExecution` item runs, as Codex parsed it
/// (`commandActions[].command`, one per line, without the shell wrapper),
/// else its raw `command` string; `None` for other items or a blank one.
pub(super) fn command_text(item: &Value) -> Option<String> {
    if item.get("type").and_then(Value::as_str) != Some("commandExecution") {
        return None;
    }
    let parsed: Vec<&str> = item
        .get("commandActions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|action| action.get("command").and_then(Value::as_str))
        .map(str::trim)
        .filter(|command| !command.is_empty())
        .collect();
    let text = if parsed.is_empty() {
        item.get("command")
            .and_then(Value::as_str)?
            .trim()
            .to_owned()
    } else {
        parsed.join("\n")
    };
    (!text.is_empty()).then_some(text)
}

/// Only direct line slices. Return the operand, lines skipped and whether
/// the command runs to EOF. Count delivered lines, not the requested limit.
fn read_page(line: &str) -> Option<(&str, u32, bool)> {
    let words = line.split_ascii_whitespace().collect::<Vec<_>>();
    match words.as_slice() {
        ["sed", "-n", range, path] => {
            let (first, last) = range
                .trim_matches('\'')
                .strip_suffix('p')?
                .split_once(',')?;
            let skip = first.parse::<u32>().ok()?.checked_sub(1)?;
            if last != "$" && last.parse::<u32>().ok()? <= skip {
                return None;
            }
            Some((path, skip, last == "$"))
        }
        [cmd, rest @ ..] if cmd.eq_ignore_ascii_case("Get-Content") => {
            let args = match rest {
                [flag, encoding, args @ ..]
                    if flag.eq_ignore_ascii_case("-encoding")
                        && encoding.eq_ignore_ascii_case("utf8") =>
                {
                    args
                }
                _ => rest,
            };
            let [path, "|", "Select-Object", "-Skip", skip, tail @ ..] = args else {
                return None;
            };
            let eof = match tail {
                [] => true,
                ["-First", count] if count.parse::<u32>().is_ok() => false,
                _ => return None,
            };
            Some((path, skip.parse().ok()?, eof))
        }
        _ => None,
    }
}

pub(super) fn file_reads(item: &Value, policy: &SecretPolicy) -> Vec<Value> {
    let Some(cwd) = item["cwd"].as_str() else {
        return Vec::new();
    };
    let output = item["aggregatedOutput"].as_str().unwrap_or_default();
    let piped = item["command"]
        .as_str()
        .is_some_and(|cmd| cmd.contains('|'));
    let mut reads = Vec::new();
    let mut bytes = 0;
    let actions = item["commandActions"]
        .as_array()
        .filter(|a| !a.is_empty())
        .map_or_else(|| std::slice::from_ref(item), Vec::as_slice);
    for action in actions {
        let Some(line) = action["command"]
            .as_str()
            .filter(|s| s.len() <= MAX_TOOL_COMMAND_BYTES)
        else {
            continue;
        };
        let page = if actions.len() == 1 && (!piped || line.contains('|')) {
            read_page(line)
        } else {
            None
        };
        let mut args = line.split_ascii_whitespace();
        let Some(program) = args.next() else { continue };
        let dump = program == "cat"
            || cfg!(windows)
                && matches!(
                    program.to_ascii_lowercase().as_str(),
                    "cat" | "get-content" | "gc" | "type"
                );
        let mut paths = Vec::new();
        let mut complete = !output.is_empty()
            && !piped
            && dump
            && !line.contains(['|', ';', '&', '<', '>', '$', '`', '(', ')']);
        if let Some((path, _, _)) = page {
            paths.push(path);
        } else if action["type"] == "read"
            && let Some(path) = action["path"].as_str()
        {
            // Prefer Codex's operand, including spaces and Windows drive letters.
            complete &= !args.any(|arg| {
                matches!(
                    arg.to_ascii_lowercase().as_str(),
                    "-totalcount" | "-head" | "-tail" | "-first" | "-last"
                )
            });
            paths.push(path);
        } else if dump {
            while let Some(arg) = args.next() {
                match arg.to_ascii_lowercase().as_str() {
                    "--" | "-raw" | "-path" | "-literalpath" => continue,
                    "-encoding" => {
                        args.next();
                    }
                    _ if arg.starts_with('-') => complete = false,
                    _ if cfg!(windows) => paths.extend(arg.split(',').filter(|p| !p.is_empty())),
                    _ => paths.push(arg),
                }
            }
        }
        for path in paths {
            let path = std::path::Path::new(cwd).join(path.trim_matches(['\'', '"']));
            let path = path.to_string_lossy();
            if path.len() <= 4096 && !policy.contains_native_secret(&path) {
                let mut fact = json!({"path":path,"complete":complete});
                if !output.is_empty()
                    && let Some((_, start, eof)) = page
                    && let Some(end) = start.checked_add(output.lines().count() as u32)
                {
                    fact["line_start"] = json!(start);
                    fact["line_end"] = json!(end);
                    fact["eof"] = json!(eof);
                }
                bytes += fact.to_string().len() + 1;
                if bytes > MAX_EVENT_BYTES / 2 {
                    return reads;
                }
                reads.push(fact);
            }
        }
    }
    reads
}

/// Recognize only one simple switch parsed by Codex from its native
/// `commandActions`. The raw shell wrapper is deliberately not interpreted.
pub(super) fn simple_git_switch_branch(item: &Value) -> Option<String> {
    if item.get("type").and_then(Value::as_str) != Some("commandExecution") {
        return None;
    }
    let commands: Vec<&str> = item
        .get("commandActions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|action| action.get("command").and_then(Value::as_str))
        .map(str::trim)
        .filter(|command| !command.is_empty())
        .collect();
    if commands.len() == 1
        && let Some(branch) = parse_simple_git_switch(commands[0])
    {
        return Some(branch);
    }
    let raw = item.get("command")?.as_str()?.trim();
    // The native raw form is accepted only as a direct argv-like command;
    // shell wrappers, quoting, chaining and redirection are not interpreted.
    if raw.chars().any(|ch| {
        matches!(
            ch,
            '\'' | '"' | ';' | '&' | '|' | '<' | '>' | '$' | '`' | '(' | ')'
        )
    }) {
        return None;
    }
    parse_simple_git_switch(raw)
}

fn parse_simple_git_switch(command: &str) -> Option<String> {
    let mut words = command.split_ascii_whitespace();
    let executable = words.next()?;
    if !matches!(executable, "git" | "git.exe") || words.next()? != "switch" {
        return None;
    }
    let first = words.next()?;
    let branch = if matches!(first, "-c" | "--create" | "--") {
        words.next()?
    } else if !first.starts_with('-') {
        first
    } else {
        return None;
    };
    if words.next().is_some()
        || branch.starts_with('-')
        || eliot_core::api::validate_integration_branch(branch).is_err()
    {
        return None;
    }
    Some(branch.to_owned())
}

pub(super) fn is_tool_type(item_type: &str) -> bool {
    matches!(
        item_type,
        "commandExecution"
            | "fileChange"
            | "functionCallOutput"
            | "mcpToolCall"
            | "dynamicToolCall"
            | "collabAgentToolCall"
            | "webSearch"
            | "sleep"
            | "imageGeneration"
    )
}

pub(super) fn native_message_phase(item: &Value) -> Option<&'static str> {
    item.get("phase")
        .and_then(Value::as_str)
        .map(|phase| match phase {
            "commentary" => "commentary",
            "final_answer" => "final_answer",
            _ => "other",
        })
}

pub(super) fn unclassified_native_item(item: &Value) -> Option<(&'static str, &str, bool)> {
    let item_type = item.get("type")?.as_str()?;
    match item_type {
        "agentMessage" => item
            .get("phase")
            .and_then(Value::as_str)
            .filter(|phase| !matches!(*phase, "commentary" | "final_answer"))
            .map(|phase| ("codex.native_rpc.message_phase", phase, false)),
        "commandExecution" => item
            .get("status")
            .and_then(Value::as_str)
            .filter(|status| !matches!(*status, "inProgress" | "completed" | "failed" | "declined"))
            .map(|status| ("codex.native_rpc.command_status", status, true)),
        "fileChange" => {
            if let Some(status) = item.get("status").and_then(Value::as_str).filter(|status| {
                !matches!(*status, "inProgress" | "completed" | "failed" | "declined")
            }) {
                return Some(("codex.native_rpc.patch_status", status, true));
            }
            item.get("changes")
                .and_then(Value::as_array)?
                .iter()
                .find_map(|change| {
                    let change_kind = change.get("kind")?;
                    let tag = change_kind
                        .get("type")
                        .and_then(Value::as_str)
                        .or_else(|| change_kind.as_str())?;
                    (!matches!(tag, "add" | "delete" | "update")).then_some((
                        "codex.native_rpc.patch_change_kind",
                        tag,
                        false,
                    ))
                })
        }
        "userMessage" | "contextCompaction" | "reasoning" => None,
        _ if is_tool_type(item_type) => None,
        _ => Some(("codex.native_rpc.item_type", item_type, false)),
    }
}

/// The tail of a failed tool's output: the whole text is redacted first, then
/// the LAST `MAX_TOOL_ERROR_TAIL_BYTES` at a character boundary, starting at a
/// line boundary when the retained bytes already hold one. A long build keeps
/// the lines that actually fail, not its first banner. `None` when nothing
/// usable remains.
pub(super) fn failed_output_tail(output: &str, secrets: &[String]) -> Option<String> {
    let safe = SecretPolicy::new(secrets.iter().cloned()).redact_text(output);
    let max = MAX_TOOL_ERROR_TAIL_BYTES;
    let tail = if safe.len() <= max {
        safe.as_str()
    } else {
        let start = safe.floor_char_boundary(safe.len() - max);
        let boundary = safe[start..]
            .find(['\n', '\r'])
            .map(|offset| start + offset + 1)
            .unwrap_or(start);
        &safe[boundary..]
    };
    (!tail.trim().is_empty()).then(|| tail.to_owned())
}

pub(super) fn raw_turn_status(params: &Value) -> Option<&str> {
    params.pointer("/turn/status").and_then(Value::as_str)
}

pub(super) fn turn_status(status: &NativeTurnStatus) -> String {
    match status {
        NativeTurnStatus::Completed => "completed".to_owned(),
        NativeTurnStatus::Interrupted => "interrupted".to_owned(),
        NativeTurnStatus::Failed => "failed".to_owned(),
        NativeTurnStatus::InProgress => "inProgress".to_owned(),
        NativeTurnStatus::Other => "other".to_owned(),
    }
}

/// Canonical outcome for the Codex terminal vocabulary
/// (`completed` | `failed` | `interrupted`): decided here at the plugin
/// boundary, with the raw wire status preserved as `native_status`.
pub(crate) fn turn_outcome(status: &NativeTurnStatus) -> &'static str {
    match status {
        NativeTurnStatus::Completed => "success",
        NativeTurnStatus::Failed => "failure",
        _ => "interrupted",
    }
}
