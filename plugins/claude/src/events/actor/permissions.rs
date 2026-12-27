use super::super::hooks::approval_summary;
use super::{EventProcessor, NativeControlRequestSubtype, NativeReplyState, PendingNativeRequest};
use crate::native::ClaudeClient;
use crate::native::types::{CanUseToolBody, PermissionResult};
use eliot_core::requests::{ApprovalChoice, ApprovalDecision, ApprovalRequest};
use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use eliot_plugin::MAX_EVENT_BYTES;
use eliot_plugin::session::{
    EVENT_DEADLINE, approval_reply_args, native_no_write, rejected_control, request_event_id,
    request_reply_applied, request_settlement_event, unknown_control,
};
use serde_json::{Value, json};
use tokio::time::Instant;

const MAX_PENDING_REQUESTS: usize = 16;
const DENY_MESSAGE: &str = "Eliot denied this tool call.";
const APPROVE_CHOICE_ID: &str = "approve";
const DENY_CHOICE_ID: &str = "deny";

impl EventProcessor {
    /// One native callback exists per request ID; a possible write fences it.
    /// Neither a conflicting ask nor a turn result proves that ID safe to reuse.
    async fn deny_stray_request(&mut self, request_id: &str) {
        self.deny_stray_request_with_message(request_id, DENY_MESSAGE)
            .await;
    }

    async fn deny_stray_request_with_message(&mut self, request_id: &str, message: &str) {
        if self.permission_admission_fenced || self.deny_uncertain.contains(request_id) {
            return;
        }
        if self.pending_requests.get(request_id).is_some_and(|entry| {
            matches!(
                entry.reply_state,
                NativeReplyState::Writing | NativeReplyState::Unknown
            )
        }) {
            self.retain_uncertain_id(request_id).await;
            return;
        }
        let Some(native) = self.native.clone() else {
            return;
        };
        if self.status.session_id.is_none() || self.status.stopped {
            return;
        }
        if !self.retain_uncertain_id(request_id).await {
            return;
        }
        let result = native
            .respond_control(
                request_id,
                PermissionResult::Deny {
                    message: message.to_owned(),
                },
                Instant::now() + EVENT_DEADLINE,
            )
            .await;
        if let Err(error) = result
            && matches!(
                error.code.as_str(),
                "native_not_dispatched" | "frame_too_large" | "native_encode"
            )
        {
            self.deny_uncertain.remove(request_id);
        }
    }

    pub(super) async fn retain_uncertain_id(&mut self, request_id: &str) -> bool {
        if self.permission_admission_fenced {
            return false;
        }
        if self.deny_uncertain.contains(request_id) {
            return true;
        }
        if self.deny_uncertain.len() >= MAX_PENDING_REQUESTS {
            self.fence_permission_session().await;
            return false;
        }
        self.deny_uncertain.insert(request_id.to_owned());
        true
    }

    async fn fence_permission_session(&mut self) {
        if self.permission_admission_fenced {
            return;
        }
        self.permission_admission_fenced = true;
        self.status.source_unknown = true;
        self.status.failure = Some(
            "Claude permission identity tracking is exhausted; native outcome is unknown"
                .to_owned(),
        );
        self.publish_now();
        if !self.gap_reported && !self.writes_blocked {
            let _ = self
                .record_gap("Claude permission identity tracking is exhausted")
                .await;
        }
        if let Some(native) = self.native.clone() {
            // EOF fences further callback delivery. Only host custody/stop can
            // establish process exit and publish session.ended after its drain.
            let _ = native.shutdown_input(Instant::now() + EVENT_DEADLINE).await;
        }
    }

    async fn retain_unknown_reply(&mut self, request_id: &str, command_id: &str) {
        if let Some(entry) = self.pending_requests.get_mut(request_id) {
            entry.reply_state = NativeReplyState::Unknown;
            entry.reply_command_id = Some(command_id.to_owned());
        }
        self.retain_uncertain_id(request_id).await;
    }

    /// Identical retained asks are no-ops. A conflicting ID cannot establish
    /// whether the original or replacement callback would consume a decision;
    /// an in-flight or uncertain owner reply therefore forbids a second write.
    async fn handle_retained_duplicate(
        &mut self,
        request_id: &str,
        body: &CanUseToolBody,
    ) -> Option<Result<()>> {
        let existing = self.pending_requests.get(request_id)?;
        let same = existing.tool_name == body.tool_name
            && existing.tool_use_id == body.tool_use_id
            && Some(&existing.input) == body.input.as_ref();
        if same {
            return Some(Ok(()));
        }
        if self.deny_uncertain.contains(request_id)
            || matches!(
                existing.reply_state,
                NativeReplyState::Writing | NativeReplyState::Unknown
            )
        {
            if let Some(entry) = self.pending_requests.get_mut(request_id) {
                entry.reply_state = NativeReplyState::Unknown;
            }
            self.retain_uncertain_id(request_id).await;
            return Some(
                self.record_gap("Claude permission ask reused a fenced native request id")
                    .await,
            );
        }
        self.deny_stray_request(request_id).await;
        if let Some(entry) = self.pending_requests.get_mut(request_id) {
            entry.reply_state = NativeReplyState::Unknown;
        }
        Some(
            self.record_gap("Claude permission ask reused its native request id")
                .await,
        )
    }

    /// One CLI `control_request`: only the `can_use_tool` permission ask is
    /// connected. It binds to the exact active turn and opens a retained
    /// request under the CLI's exact native `request_id`; any other subtype
    /// is retained as an unclassified observation without inventing a reply.
    pub(super) async fn observe_control_request(&mut self, record: &Value) -> Result<()> {
        if let Some(session_id) = record.get("session_id").and_then(Value::as_str)
            && self.status.session_id.is_some()
        {
            self.check_session(session_id)?;
        }
        let subtype = record
            .get("request")
            .and_then(|request| request.get("subtype"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        if subtype.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::NativeProtocol,
                "Claude control_request omitted its subtype",
            ));
        }
        let subtype_kind = NativeControlRequestSubtype::from_native(subtype);
        if subtype_kind == NativeControlRequestSubtype::HookCallback {
            return self.observe_hook_callback(record).await;
        }
        let request_id = record
            .get("request_id")
            .and_then(Value::as_str)
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Claude control_request omitted its exact native request id",
                )
            })?;
        if subtype_kind == NativeControlRequestSubtype::Other {
            if !self.deny_uncertain.contains(request_id)
                && self.retain_uncertain_id(request_id).await
            {
                let Some(native) = self.native.clone() else {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "Claude could not refuse an unsupported control request",
                    ));
                };
                if let Err(error) = native
                    .refuse_control(
                        request_id,
                        "Unsupported Claude control request subtype",
                        Instant::now() + EVENT_DEADLINE,
                    )
                    .await
                {
                    if matches!(
                        error.code.as_str(),
                        "native_not_dispatched" | "frame_too_large" | "native_encode"
                    ) {
                        self.deny_uncertain.remove(request_id);
                    }
                    return Err(error);
                }
            }
            return self
                .record_unclassified("claude.control_request.subtype", subtype)
                .await;
        }
        let body = record
            .get("request")
            .cloned()
            .map(serde_json::from_value::<CanUseToolBody>)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Claude control_request omitted its request body",
                )
            })?
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeProtocol,
                    "Claude control_request did not match its envelope",
                )
            })?;
        if body.tool_name.trim().is_empty() || body.input.is_none() {
            return Err(Error::new(
                ErrorCode::NativeProtocol,
                "Claude can_use_tool omitted its tool name or input",
            ));
        }
        if self.task.is_some() {
            let tool = SecretPolicy::new(&self.secrets)
                .redact_bounded(&body.tool_name, eliot_core::limits::MAX_TOOL_COMMAND_BYTES);
            let reason = format!(
                "Claude Task lacks permission for {tool}; interactive approval is unavailable"
            );
            self.deny_stray_request_with_message(request_id, &reason)
                .await;
            let digest = eliot_core::task_revision_digest(request_id.as_bytes());
            return self
                .commit_event(
                    "turn.notice",
                    format!("claude:permission:{digest}"),
                    json!({"turn_id":self.status.active_turn_id, "code":"permission_unavailable", "message":reason}),
                )
                .await;
        }
        if self.permission_admission_fenced {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude native permission admission is fenced",
            ));
        }
        if let Some(result) = self.handle_retained_duplicate(request_id, &body).await {
            return result;
        }
        if self.deny_uncertain.contains(request_id) {
            return self
                .record_gap("Claude permission ask reused a fenced native request id")
                .await;
        }
        if self.pending_requests.len() >= MAX_PENDING_REQUESTS {
            self.deny_stray_request(request_id).await;
            return self
                .record_gap("Claude pending native request bound was exceeded")
                .await;
        }
        let Some(turn_id) = self.status.active_turn_id.clone() else {
            self.deny_stray_request(request_id).await;
            return self
                .record_gap("Claude permission ask arrived outside the exact active turn")
                .await;
        };
        let command_id = self.status.active_command_id.clone();
        if let Err(error) = ClaudeClient::preflight_control_response(
            request_id,
            PermissionResult::Allow {
                updated_input: body.input.clone().unwrap_or(Value::Null),
            },
        ) {
            if error.code == ErrorCode::FrameTooLarge {
                self.deny_stray_request_with_message(
                    request_id,
                    "Claude permission input exceeds the outbound allow-response limit; denied without truncation",
                )
                .await;
                return Ok(());
            }
            return Err(error);
        }
        let policy = SecretPolicy::new(self.secrets.iter().cloned());
        // The public approval fact carries only a neutral summary (the
        // decision-relevant operation: command/description/cwd and file/path
        // targets from the native ask, composed as plain text, not a native
        // record. The native transport ids and the full native input stay
        // private in the retained pending struct below. The composed
        // summary is redacted before commit and bounded; an oversized event
        // takes the existing event-bound gap path via the size check below.
        let summary = policy.redact_text(&approval_summary(&body.tool_name, body.input.as_ref()));
        let approval = ApprovalRequest {
            summary,
            choices: vec![
                ApprovalChoice {
                    id: APPROVE_CHOICE_ID.to_owned(),
                    label: "Approve".to_owned(),
                    decision: ApprovalDecision::Approve,
                    feedback_allowed: false,
                    scope: None,
                },
                ApprovalChoice {
                    id: DENY_CHOICE_ID.to_owned(),
                    label: "Deny".to_owned(),
                    decision: ApprovalDecision::Deny,
                    feedback_allowed: false,
                    scope: None,
                },
            ],
            feedback_allowed: false,
            guard_refusal: None,
        };
        let details = serde_json::to_value(&approval).map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Claude approval details could not be encoded",
            )
        })?;
        let data = json!({
            "command_id": command_id.clone(),
            "request_id": request_id,
            "turn_id": turn_id.clone(),
            "kind": "approval",
            "details": details,
        });
        if serde_json::to_vec(&data).map_or(usize::MAX, |bytes| bytes.len()) > MAX_EVENT_BYTES {
            self.deny_stray_request(request_id).await;
            return self
                .record_gap("Claude normalized request exceeded the persisted-event bound")
                .await;
        }
        let guard_command =
            eliot_plugin::session::shell_permission_command(&body.tool_name, body.input.as_ref());
        let mut event_data = data;
        self.scope_turn_command(&mut event_data);
        if let Some(command) = guard_command {
            event_data[eliot_core::COMMAND_GUARD_CONTEXT_FIELD] = json!({"commands": [command]});
        }
        let native_id = match request_event_id(request_id, "request.opened", "claude", "Claude") {
            Ok(native_id) => native_id,
            Err(_) => {
                self.deny_stray_request(request_id).await;
                return self
                    .record_gap("Claude native request event identity exceeded its bound")
                    .await;
            }
        };
        let refusal = self.commit_request_event(native_id, event_data).await?;
        if refusal
            .as_ref()
            .is_some_and(|refusal| refusal.request_id != request_id || refusal.turn_id != turn_id)
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude guard refusal did not bind to its exact permission request",
            ));
        }
        self.pending_requests.insert(
            request_id.to_owned(),
            PendingNativeRequest {
                turn_id: turn_id.clone(),
                tool_name: body.tool_name,
                tool_use_id: body.tool_use_id,
                input: body.input.unwrap_or(Value::Null),
                reply_command_id: None,
                reply_state: NativeReplyState::Available,
            },
        );
        if let Some(refusal) = refusal {
            self.refuse_guarded_permission(request_id, &turn_id, &refusal.message)
                .await?;
        }
        Ok(())
    }

    /// Deliver a daemon refusal through Claude's one-shot can_use_tool
    /// response. A write with uncertain delivery is retained and never
    /// retried; the persisted guard refusal also blocks a later approval.
    async fn refuse_guarded_permission(
        &mut self,
        request_id: &str,
        turn_id: &str,
        message: &str,
    ) -> Result<()> {
        if self.status.active_turn_id.as_deref() != Some(turn_id) {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude guard refusal lost its exact turn",
            ));
        }
        let Some(native) = self.native.clone() else {
            self.record_gap("Claude guard refusal has no live native control channel")
                .await?;
            return Ok(());
        };
        if let Some(entry) = self.pending_requests.get_mut(request_id) {
            if entry.turn_id != turn_id || entry.reply_state != NativeReplyState::Available {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "Claude guarded permission binding changed",
                ));
            }
            entry.reply_state = NativeReplyState::Writing;
        } else {
            return Err(Error::new(
                ErrorCode::Unknown,
                "Claude guarded permission was not retained",
            ));
        }
        let result = PermissionResult::Deny {
            message: message.to_owned(),
        };
        match native
            .respond_control(request_id, result, Instant::now() + EVENT_DEADLINE)
            .await
        {
            Ok(()) => {
                let (kind, data) = request_settlement_event(request_id, turn_id, None);
                let native_id = request_event_id(request_id, kind, "claude", "Claude")?;
                if let Err(error) = self.commit_event(kind, native_id, data).await {
                    if let Some(entry) = self.pending_requests.get_mut(request_id) {
                        entry.reply_state = NativeReplyState::Unknown;
                    }
                    return Err(error);
                }
                self.pending_requests.remove(request_id);
            }
            Err(error) if native_no_write(error.code.as_str()) => {
                if let Some(entry) = self.pending_requests.get_mut(request_id) {
                    entry.reply_state = NativeReplyState::Available;
                }
                self.record_gap(
                    "Claude guard refusal was not dispatched; guarded request remains blocked from approval",
                )
                .await?;
            }
            Err(_) => {
                if let Some(entry) = self.pending_requests.get_mut(request_id) {
                    entry.reply_state = NativeReplyState::Unknown;
                }
                self.record_gap(
                    "Claude guard refusal outcome is unresolved and will not be repeated",
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Refuse a stale, unbound, or malformed request reply before any
    /// native write, else plan the exact `control_response` decision. `Err`
    /// is the early outcome value to answer with.
    fn check_request_reply(
        &self,
        request_id: &str,
        turn_id: &str,
        verb: &str,
        args: &Value,
    ) -> std::result::Result<PermissionResult, Value> {
        if self.permission_admission_fenced {
            return Err(unknown_control(
                "Claude native permission admission is fenced and unresolved",
            ));
        }
        let Some(entry) = self.pending_requests.get(request_id) else {
            return Err(rejected_control("Claude request is no longer pending"));
        };
        if entry.turn_id != turn_id {
            return Err(rejected_control(
                "Claude request reply does not match the captured turn",
            ));
        }
        if self.status.active_turn_id.as_deref() != Some(turn_id) {
            return Err(rejected_control(
                "Claude request is no longer attached to the active turn",
            ));
        }
        match entry.reply_state {
            NativeReplyState::Writing | NativeReplyState::Unknown => {
                return Err(unknown_control(
                    "Claude request reply outcome is unresolved and will not be repeated",
                ));
            }
            NativeReplyState::Available => {}
        }
        if self.status.session_id.is_none() || self.status.stopped {
            return Err(rejected_control(
                "Claude request session is no longer writable",
            ));
        }
        if !matches!(verb, "approve" | "deny") {
            return Err(rejected_control(
                "Claude request reply verb is not implemented",
            ));
        }
        let args = match approval_reply_args(args) {
            Ok(args) => args,
            Err(error) => return Err(rejected_control(&error.message)),
        };
        let choice_id = match args.get("choice_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(choice)) if !choice.trim().is_empty() => Some(choice.as_str()),
            Some(_) => {
                return Err(rejected_control(
                    "Claude approval choice_id must be a non-empty string",
                ));
            }
        };
        // The binary native offer: an explicit canonical choice, when
        // provided, must name one of these two ids and must match the verb.
        // No autochoice: an omitted choice follows the verb, as before, and
        // a choice that disagrees with the verb is rejected, never silently
        // remapped to the other native decision.
        let decision = match (verb, choice_id) {
            ("approve", None | Some("approve")) => PermissionResult::Allow {
                updated_input: entry.input.clone(),
            },
            ("deny", None | Some("deny")) => PermissionResult::Deny {
                message: DENY_MESSAGE.to_owned(),
            },
            _ => {
                return Err(rejected_control(
                    "Claude approval choice does not match the reply verb",
                ));
            }
        };
        if args.contains_key("feedback") {
            return Err(rejected_control("Claude approval feedback is not allowed"));
        }
        if self.stop_drain.is_drained() && !self.stop_drain.is_planned() {
            return Err(unknown_control(
                "Claude event stream was lost before the request reply; outcome is unresolved and will not be repeated",
            ));
        }
        Ok(decision)
    }

    /// Decide one open permission: write the exact `control_response`, then
    /// commit the exact `request.resolved`. The write has no transport ack,
    /// so a queued write is the delivery; only a proven no-write keeps the
    /// ask available, anything uncertain latches unknown without a rewrite.
    pub(super) async fn reply_request(
        &mut self,
        command_id: &str,
        request_id: &str,
        turn_id: &str,
        verb: &str,
        args: &Value,
        native: &ClaudeClient,
    ) -> Result<Value> {
        if command_id.trim().is_empty() || request_id.trim().is_empty() || turn_id.trim().is_empty()
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Claude request reply requires exact command, request, and turn ids",
            ));
        }
        let result = match self.check_request_reply(request_id, turn_id, verb, args) {
            Ok(result) => result,
            Err(outcome) => return Ok(outcome),
        };
        // The destination may be unavailable after admission but before
        // any write: an unavailable destination is unknown, never a live
        // refusal, and no permission frame is attempted.
        if native.process_unavailable() {
            self.retain_unknown_reply(request_id, command_id).await;
            return Ok(unknown_control(
                "Claude request reply destination is unavailable before dispatch; it will not be repeated",
            ));
        }
        let Some(entry) = self.pending_requests.get_mut(request_id) else {
            return Ok(rejected_control("Claude request is no longer pending"));
        };
        entry.reply_state = NativeReplyState::Writing;
        if let Err(error) = native
            .respond_control(request_id, result, Instant::now() + EVENT_DEADLINE)
            .await
        {
            // Proven not written (bound, encode, or deadline before
            // dispatch): the ask stays available for a later reply. An
            // unavailable destination under the write leaves a stale ask:
            // latch unknown instead of restoring availability.
            if matches!(
                error.code.as_str(),
                "native_not_dispatched" | "frame_too_large" | "native_encode"
            ) {
                if native.process_unavailable() {
                    self.retain_unknown_reply(request_id, command_id).await;
                    return Ok(unknown_control(
                        "Claude request reply destination is unavailable; it will not be repeated",
                    ));
                }
                if let Some(entry) = self.pending_requests.get_mut(request_id)
                    && entry.reply_state == NativeReplyState::Writing
                {
                    entry.reply_state = NativeReplyState::Available;
                    entry.reply_command_id = None;
                }
                return Ok(rejected_control("Claude request reply was not admitted"));
            }
            self.retain_unknown_reply(request_id, command_id).await;
            return Ok(unknown_control(
                "Claude request reply may have been dispatched; it will not be repeated",
            ));
        }
        // The decision is delivered: bind the exact resolution to this reply.
        // A failed commit still latches unknown without a rewrite — the CLI
        // already holds the decision.
        let (kind, data) = request_settlement_event(request_id, turn_id, Some(command_id));
        let native_id = match request_event_id(request_id, kind, "claude", "Claude") {
            Ok(native_id) => native_id,
            Err(_) => {
                self.retain_unknown_reply(request_id, command_id).await;
                self.record_gap("Claude native request event identity exceeded its bound")
                    .await?;
                return Ok(unknown_control(
                    "Claude request resolution identity exceeded its bound",
                ));
            }
        };
        if let Err(error) = self.commit_event(kind, native_id, data).await {
            self.retain_unknown_reply(request_id, command_id).await;
            return Ok(unknown_control(&format!(
                "Claude request resolution was not committed: {}",
                error.message
            )));
        }
        self.pending_requests.remove(request_id);
        Ok(request_reply_applied(command_id, request_id, turn_id))
    }

    /// Close every retained ask of one finished turn (or of the stopped
    /// session) without a command binding: the CLI ended the turn without
    /// consuming them, so they resolve to nothing. Runs before the terminal
    /// commit it precedes.
    pub(super) async fn close_pending_requests(&mut self, turn_id: Option<&str>) -> Result<()> {
        let ids: Vec<String> = self
            .pending_requests
            .iter()
            .filter(|(_, entry)| turn_id.is_none_or(|turn| entry.turn_id == turn))
            .map(|(id, _)| id.clone())
            .collect();
        for request_id in ids {
            let Some(entry) = self.pending_requests.get(&request_id) else {
                continue;
            };
            let (kind, data) = request_settlement_event(&request_id, &entry.turn_id, None);
            let native_id = request_event_id(&request_id, kind, "claude", "Claude")?;
            self.commit_event(kind, native_id, data).await?;
            self.pending_requests.remove(&request_id);
        }
        Ok(())
    }
}
