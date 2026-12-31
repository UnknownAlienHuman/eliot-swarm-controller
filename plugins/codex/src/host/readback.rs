use super::*;

pub(crate) async fn read_owned_thread(client: &NativeClient, thread_id: &str) -> Result<Value> {
    let response = client
        .call(
            &crate::settings::load_or_defaults()
                .protocol
                .thread_read_method,
            json!({"threadId":thread_id,"includeTurns":false}),
            Instant::now() + rpc_timeout(),
        )
        .await?;
    Ok(response["thread"].clone())
}
pub(crate) async fn find_task_detector_turn(
    client: &NativeClient,
    thread_id: &str,
    operation_id: &str,
    previous_turn_id: &str,
) -> Result<Option<String>> {
    let settings = crate::settings::load_or_defaults();
    let response = client
        .call(
            &settings.protocol.thread_turns_list_method,
            json!({"threadId": thread_id, "limit": settings.readback.turns_limit,
                "sortDirection": settings.dictionaries.sort_direction,
                "itemsView": settings.readback.turns_items_view}),
            Instant::now() + rpc_timeout(),
        )
        .await?;
    let turns = response["data"]
        .as_array()
        .ok_or_else(|| Error::new(ErrorCode::NativeReadback, "Codex turn page omitted data"))?;
    Ok(turns
        .iter()
        .find(|t| t["id"] != previous_turn_id && has_input(t, operation_id))
        .and_then(|t| t["id"].as_str())
        .map(str::to_owned))
}

fn has_input(turn: &Value, id: &str) -> bool {
    turn["items"].as_array().is_some_and(|items| {
        items
            .iter()
            .any(|item| item["type"] == "userMessage" && item["clientId"] == id)
    })
}

pub(crate) async fn find_owned_turn(
    client: &NativeClient,
    thread_id: &str,
    turn_id: &str,
    command_id: Option<&str>,
    deadline: Instant,
) -> Result<Option<Value>> {
    let mut cursor = Value::Null;
    loop {
        let settings = crate::settings::load_or_defaults();
        let page = client
            .call(
                &settings.protocol.thread_turns_list_method,
                json!({"threadId":thread_id,"limit":settings.readback.turns_limit,"cursor":cursor,
                    "sortDirection":settings.dictionaries.sort_direction,
                    "itemsView":settings.readback.turns_items_view}),
                deadline,
            )
            .await?;
        let turns = page["data"]
            .as_array()
            .ok_or_else(|| Error::new(ErrorCode::NativeReadback, "Codex omitted turn list"))?;
        if let Some(turn) = turns
            .iter()
            .find(|t| command_id.map_or_else(|| t["id"] == turn_id, |id| has_input(t, id)))
        {
            return Ok(Some(turn.clone()));
        }
        cursor = page["nextCursor"].clone();
        if cursor.is_null() {
            return Ok(None);
        }
    }
}
pub(super) fn thread_state(thread: &Value) -> &str {
    thread["status"]["type"].as_str().unwrap_or("unknown")
}
