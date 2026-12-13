use super::*;

const TURN_PAGE_SIZE: u32 = 1000;
const MAX_TURN_PAGES: usize = 16;
const ITEM_PAGE_SIZE: u32 = 1000;
const MAX_ITEM_PAGES: usize = 16;

pub(crate) async fn read_owned_thread(client: &NativeClient, thread_id: &str) -> Result<Value> {
    let response: ThreadReadback = serde_json::from_value(
        client
            .call(
                "thread/read",
                json!({"threadId": thread_id, "includeTurns": false}),
                Instant::now() + RPC_TIMEOUT,
            )
            .await?,
    )
    .map_err(|_| {
        Error::new(
            ErrorCode::NativeReadback,
            "Codex thread/read response was invalid",
        )
    })?;
    if response.thread.get("id").and_then(Value::as_str) != Some(thread_id) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Codex thread/read returned another native thread",
        ));
    }
    Ok(response.thread)
}

pub(crate) async fn find_task_detector_turn(
    client: &NativeClient,
    thread_id: &str,
    operation_id: &str,
    previous_turn_id: &str,
) -> Result<Option<String>> {
    let response = client
        .call(
            "thread/turns/list",
            json!({"threadId": thread_id, "limit": 8, "sortDirection": "desc", "itemsView": "full"}),
            Instant::now() + RPC_TIMEOUT,
        )
        .await?;
    let turns = response["data"]
        .as_array()
        .ok_or_else(|| Error::new(ErrorCode::NativeReadback, "Codex turn page omitted data"))?;
    let mut proven = None;
    for turn in turns {
        if turn["items"].as_array().is_some_and(|items| {
            items.iter().any(|item| {
                item["type"] == "userMessage" && item["clientId"].as_str() == Some(operation_id)
            })
        }) {
            let turn_id = turn["id"]
                .as_str()
                .filter(|id| !id.trim().is_empty() && *id != previous_turn_id)
                .filter(|_| proven.is_none())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex detector marker did not identify one new native turn",
                    )
                })?;
            proven = Some(turn_id.to_owned());
        }
    }
    Ok(proven)
}

pub(crate) async fn find_owned_turn(
    client: &NativeClient,
    thread_id: &str,
    turn_id: &str,
    deadline: Instant,
) -> Result<Option<Value>> {
    let mut cursor: Option<String> = None;
    let mut seen_cursors = HashSet::new();
    for _ in 0..MAX_TURN_PAGES {
        let mut params = json!({
            "threadId": thread_id,
            "limit": TURN_PAGE_SIZE,
            "sortDirection": "desc",
            "itemsView": "notLoaded",
        });
        if let Some(cursor) = &cursor {
            params["cursor"] = Value::String(cursor.clone());
        }
        let response = client.call("thread/turns/list", params, deadline).await?;
        let data = response
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::new(ErrorCode::NativeReadback, "Codex turn page omitted data"))?;
        if let Some(turn) = data
            .iter()
            .find(|turn| turn.get("id").and_then(Value::as_str) == Some(turn_id))
        {
            return Ok(Some(turn.clone()));
        }
        match response.get("nextCursor").and_then(Value::as_str) {
            Some(next) if !next.is_empty() && seen_cursors.insert(next.to_owned()) => {
                cursor = Some(next.to_owned());
            }
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Codex turn cursor repeated",
                ));
            }
            None => break,
        }
    }
    Ok(None)
}

pub(super) async fn read_owned_turn(
    client: &NativeClient,
    thread_id: &str,
    turn_id: &str,
    command_id: &str,
    secrets: &[String],
) -> Result<Option<TurnFacts>> {
    let Some(turn) =
        find_owned_turn(client, thread_id, turn_id, Instant::now() + RPC_TIMEOUT).await?
    else {
        return Ok(None);
    };
    let status = turn.get("status").and_then(Value::as_str).ok_or_else(|| {
        Error::new(
            ErrorCode::NativeReadback,
            "Codex turn omitted native status",
        )
    })?;
    let terminal = matches!(status, "completed" | "interrupted" | "failed");
    if !terminal && status != "inProgress" {
        return Ok(None);
    }
    let turn_error = if status == "failed" {
        turn.get("error").and_then(|error| {
            serde_json::from_value::<crate::native::types::NativeTurnError>(error.clone()).ok()
        })
    } else {
        None
    };
    let withheld_evidence = turn_error
        .as_ref()
        .and_then(|error| error.response_withheld_fact());
    let mut diagnostics = json!({});
    events::attach_native_error(
        &mut diagnostics,
        turn_error.as_ref(),
        &SecretPolicy::new(secrets.iter().cloned()),
    );
    let final_text = if terminal && withheld_evidence.is_none() {
        read_final_text(client, thread_id, turn_id, secrets).await?
    } else {
        None
    };
    let failed_origin = (status == "failed")
        .then(|| events::failed_turn_origin(turn_error.as_ref(), withheld_evidence.is_some()));
    Ok(Some(TurnFacts {
        command_id: command_id.to_owned(),
        turn_id: turn_id.to_owned(),
        status: Some(status.to_owned()),
        final_text,
        terminal,
        native_error: diagnostics.get("native_error").cloned(),
        origin: failed_origin.map(|(origin, _)| origin),
        origin_evidence: failed_origin.map(|(_, evidence)| evidence),
        provider_response_withheld_evidence: withheld_evidence
            .as_ref()
            .map(|_| crate::native::types::WITHHELD_LEGACY_EVIDENCE),
        provider_response_withheld_fact: withheld_evidence,
    }))
}

pub(super) async fn read_final_text(
    client: &NativeClient,
    thread_id: &str,
    turn_id: &str,
    secrets: &[String],
) -> Result<Option<String>> {
    let policy = SecretPolicy::new(secrets.iter().cloned());
    let mut cursor: Option<String> = None;
    let mut seen_cursors = HashSet::new();
    let mut final_text = None;
    let mut phase_unknown_text = None;
    for _ in 0..MAX_ITEM_PAGES {
        let mut params = json!({
            "threadId": thread_id,
            "turnId": turn_id,
            "limit": ITEM_PAGE_SIZE,
            "sortDirection": "desc",
        });
        if let Some(cursor) = &cursor {
            params["cursor"] = Value::String(cursor.clone());
        }
        let response = client
            .call("thread/items/list", params, Instant::now() + RPC_TIMEOUT)
            .await?;
        let data = response
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::new(ErrorCode::NativeReadback, "Codex item page omitted data"))?;
        for entry in data {
            let item = entry.get("item").unwrap_or(entry);
            if item.get("type").and_then(Value::as_str) == Some("agentMessage") {
                let text = item.get("text").and_then(Value::as_str).ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex final message omitted its text",
                    )
                })?;
                match item.get("phase").and_then(Value::as_str) {
                    Some("final_answer") => {
                        if text.len() <= MAX_EVENT_BYTES {
                            final_text = Some(policy.redact_text(text));
                        }
                        return Ok(final_text);
                    }
                    None if phase_unknown_text.is_none() && text.len() <= MAX_EVENT_BYTES => {
                        phase_unknown_text = Some(policy.redact_text(text));
                    }
                    _ => {}
                }
            }
        }
        match response.get("nextCursor").and_then(Value::as_str) {
            Some(next) if !next.is_empty() && seen_cursors.insert(next.to_owned()) => {
                cursor = Some(next.to_owned());
            }
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Codex item cursor repeated",
                ));
            }
            None => break,
        }
    }
    Ok(final_text.or(phase_unknown_text))
}

pub(super) fn thread_state(thread: &Value) -> &'static str {
    match thread
        .get("status")
        .and_then(|status| status.get("type"))
        .and_then(Value::as_str)
    {
        Some("idle") => "idle",
        Some("active") => {
            let waiting = thread
                .get("status")
                .and_then(|status| status.get("activeFlags"))
                .and_then(Value::as_array)
                .is_some_and(|flags| {
                    flags.iter().any(|flag| {
                        matches!(
                            flag.as_str(),
                            Some("waitingOnApproval" | "waitingOnUserInput")
                        )
                    })
                });
            if waiting { "waiting" } else { "busy" }
        }
        _ => "unknown",
    }
}

pub(super) async fn verify_resume_preflight(
    client: &NativeClient,
    thread_id: &str,
    retained_turn: Option<&str>,
    retained_unknown: bool,
) -> Result<()> {
    let thread = read_owned_thread(client, thread_id).await?;
    let newest_turn = if retained_unknown {
        read_latest_native_turn_status(client, thread_id).await?
    } else {
        read_latest_turn_status(client, thread_id, retained_turn, true).await?
    };
    ResumePreflight {
        vendor: "Codex",
        subject: "thread",
        runtime_resumable: matches!(
            thread.pointer("/status/type").and_then(Value::as_str),
            Some("idle" | "notLoaded")
        ),
        retained_turn,
        retained_unknown,
        newest_turn: newest_turn.as_ref().map(|(id, status)| {
            (
                id.as_str(),
                matches!(status.as_str(), "completed" | "interrupted" | "failed"),
            )
        }),
        active_turn: false,
        proves_no_turn: newest_turn.is_none(),
    }
    .verify()
}

pub(super) async fn read_latest_native_turn_status(
    client: &NativeClient,
    thread_id: &str,
) -> Result<Option<(String, String)>> {
    read_latest_turn_status(client, thread_id, None, false).await
}

pub(super) async fn read_latest_turn_status(
    client: &NativeClient,
    thread_id: &str,
    retained_turn: Option<&str>,
    skip_compactions: bool,
) -> Result<Option<(String, String)>> {
    let deadline = Instant::now() + RPC_TIMEOUT;
    let mut cursor = None;
    let mut seen_cursors = HashSet::new();
    for _ in 0..MAX_TURN_PAGES {
        let mut params = json!({
            "threadId": thread_id,
            "limit": if skip_compactions { 8 } else { 1 },
            "sortDirection": "desc",
            "itemsView": "notLoaded",
        });
        if let Some(cursor) = cursor.take() {
            params["cursor"] = Value::String(cursor);
        }
        let response = client.call("thread/turns/list", params, deadline).await?;
        let turns = response
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Codex newest-turn page omitted data",
                )
            })?;
        for turn in turns {
            let id = resume_readback_field(turn, "id")?;
            let status = resume_readback_field(turn, "status")?;
            // Manual compaction persists a native turn without a Swarm work turn.
            // Only skip a completed turn proved to contain a single compaction item.
            if !skip_compactions
                || retained_turn == Some(id)
                || status != "completed"
                || !is_standalone_compaction(client, thread_id, id, deadline).await?
            {
                return Ok(Some((id.to_owned(), status.to_owned())));
            }
        }
        match response.get("nextCursor") {
            None | Some(Value::Null) => return Ok(None),
            Some(Value::String(next))
                if !turns.is_empty() && !next.is_empty() && seen_cursors.insert(next.clone()) =>
            {
                cursor = Some(next.clone());
            }
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Codex newest-turn page has an invalid continuation",
                ));
            }
        }
    }
    Err(Error::new(
        ErrorCode::NativeReadback,
        "Codex newest-turn read exceeded the pagination limit",
    ))
}

fn resume_readback_field<'a>(turn: &'a Value, key: &str) -> Result<&'a str> {
    turn.get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                format!("Codex newest turn omitted its {key}"),
            )
        })
}

async fn is_standalone_compaction(
    client: &NativeClient,
    thread_id: &str,
    turn_id: &str,
    deadline: Instant,
) -> Result<bool> {
    let response = client
        .call(
            "thread/items/list",
            json!({"threadId": thread_id, "turnId": turn_id, "limit": 2}),
            deadline,
        )
        .await?;
    let items = response
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex compaction item page omitted data",
            )
        })?;
    Ok(matches!(items.as_slice(), [entry]
        if entry.get("turnId").and_then(Value::as_str) == Some(turn_id)
            && entry.pointer("/item/type").and_then(Value::as_str) == Some("contextCompaction"))
        && response.get("nextCursor").is_some_and(Value::is_null))
}
