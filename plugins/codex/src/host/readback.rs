use super::*;

pub(crate) async fn read_owned_thread(client: &NativeClient, thread_id: &str) -> Result<Value> {
    let response = client
        .call(
            "thread/read",
            json!({"threadId":thread_id,"includeTurns":false}),
            Instant::now() + RPC_TIMEOUT,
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
        let page=client.call("thread/turns/list",json!({"threadId":thread_id,"limit":8,"cursor":cursor,"sortDirection":"desc","itemsView":"full"}),deadline).await?;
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
