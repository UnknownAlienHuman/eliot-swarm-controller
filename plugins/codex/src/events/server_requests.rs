use super::*;
use eliot_plugin::session::request_event_id;
pub(super) struct PendingNativeRequest {
    request: PendingRequest,
    transport_id: Value,
    command: Option<String>,
}
impl EventProcessor {
    pub(super) async fn process_request(
        &mut self,
        id: Value,
        method: String,
        params: Value,
    ) -> Result<()> {
        let thread = self.status.thread_id.as_deref().unwrap_or_default();
        let turn = self.status.active_turn_id.as_deref().unwrap_or_default();
        let Ok(request) = requests::describe_request(&method, &params, &id, thread, turn) else {
            return self
                .native
                .reject_unsupported_request(id, &method, &params, Instant::now() + EVENT_DEADLINE)
                .await;
        };
        self.turn_has_work_or_uncertain_effects = true;
        if self.task_attempt {
            let reply = if request.kind == "user_input" {
                json!({"answers":{}})
            } else {
                requests::reply_for(&request, "deny", &json!({}))?
            };
            return self
                .native
                .reply_server_request(id, reply, Instant::now() + EVENT_DEADLINE)
                .await;
        }
        let (kind, details) = requests::public_request_view(&request)?;
        let mut data = json!({"command_id":self.status.active_command_id,"request_id":request.id,"turn_id":turn,"kind":kind,"details":details});
        if request.kind == "command_execution_approval"
            && let Some(command) = request.details["command"].as_str()
        {
            data[eliot_core::COMMAND_GUARD_CONTEXT_FIELD] = json!({"commands":[command]});
        }
        let key = request_event_id(&request.id, "request.opened", "codex", "Codex")?;
        self.commit_event("request.opened", key, data).await?;
        self.pending_requests.insert(
            request.id.clone(),
            PendingNativeRequest {
                request,
                transport_id: id,
                command: None,
            },
        );
        Ok(())
    }
    pub(crate) async fn reply_request(
        &mut self,
        command: &str,
        id: &str,
        turn: &str,
        verb: &str,
        args: &Value,
    ) -> Result<Value> {
        let Some(entry) = self
            .pending_requests
            .get_mut(id)
            .filter(|e| e.request.turn_id == turn && e.command.is_none())
        else {
            return Ok(rejected_control("Codex request no longer pending"));
        };
        let reply = match requests::reply_for(&entry.request, verb, args) {
            Ok(value) => value,
            Err(e) => return Ok(rejected_control(&e.message)),
        };
        self.native
            .reply_server_request(
                entry.transport_id.clone(),
                reply,
                Instant::now() + EVENT_DEADLINE,
            )
            .await?;
        entry.command = Some(command.into());
        Ok(request_reply_applied(command, id, turn))
    }
    pub(super) async fn resolve_server_request(&mut self, p: Value) -> Result<()> {
        let Some(id) = self
            .pending_requests
            .iter()
            .find(|(_, e)| e.transport_id == p["requestId"])
            .map(|(id, _)| id.clone())
        else {
            return Ok(());
        };
        let entry = self
            .pending_requests
            .remove(&id)
            .expect("matched pending request");
        let (kind, data) =
            request_settlement_event(&id, &entry.request.turn_id, entry.command.as_deref());
        self.commit_event(kind, request_event_id(&id, kind, "codex", "Codex")?, data)
            .await
    }
}
