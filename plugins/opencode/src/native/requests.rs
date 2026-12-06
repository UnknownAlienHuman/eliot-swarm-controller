//! Native request describe/reply for the OpenCode permission and form families.
//!
//! `permission.asked` opens an Eliot `approval` request and `form.created`
//! opens a `question` request, both bound to the exact session, the active
//! turn and the native request id (the public request id IS the native
//! `per_...`/`frm_...` id). Replies decide from the currently retained
//! offer; every staging error becomes a rejected (never applied, never
//! unknown) reply. Installed shapes come from `GET /openapi.json` of
//! `opencode serve` v2.2.7 (`Permission.Request`, `Permission.Reply`,
//! `Form.Info`) plus the `permission.ts` / `form.ts` event definitions at
//! tag `v2.2.7`, verified against a locally started server with a live model
//! call. No I/O: the event processor owns the stream and the HTTP writes.

use eliot_core::ErrorCode;
use eliot_core::requests::{
    AnswerArgs, ApprovalChoice, ApprovalDecision, ApprovalRequest, Question, QuestionKind,
    QuestionOption, QuestionRequest,
};
use eliot_core::{Error, PendingRequest, Result};
use serde_json::{Map, Value};

use crate::native::types::{FormInfo, PermissionRequest};

/// Project the retained native offer to its public request.opened kind and
/// details: approval with the shared ApprovalRequest, or question with the
/// shared QuestionRequest. Native binding and offers stay private in the
/// pending entry; every initial, refresh and reopen branch publishes
/// through this projection.
pub(crate) fn public_request_view(request: &PendingRequest) -> Result<(String, Value)> {
    let details = request.details.as_object().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "pending request details are not an object",
        )
    })?;
    match request.kind.as_str() {
        "approval" => Ok(("approval".to_owned(), public_approval_details(details)?)),
        "question" => Ok(("question".to_owned(), public_question_details(details)?)),
        _ => Err(Error::new(
            ErrorCode::SourceIntegrity,
            "pending request kind is neither approval nor question",
        )),
    }
}

fn public_approval_details(details: &Map<String, Value>) -> Result<Value> {
    let action = details
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let resources: Vec<&str> = details
        .get("resources")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let mut summary = format!("Approval to {action}");
    if !resources.is_empty() {
        summary.push_str(" for ");
        summary.push_str(&resources.join(", "));
    }
    if let Some(message) = details
        .get("message")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        summary.push_str(": ");
        summary.push_str(message);
    }
    serde_json::to_value(ApprovalRequest {
        summary,
        choices: vec![
            ApprovalChoice {
                id: "once".to_owned(),
                label: "Approve once".to_owned(),
                decision: ApprovalDecision::Approve,
                feedback_allowed: true,
                scope: None,
            },
            ApprovalChoice {
                id: "always".to_owned(),
                label: "Approve always".to_owned(),
                decision: ApprovalDecision::Approve,
                feedback_allowed: true,
                scope: None,
            },
            ApprovalChoice {
                id: "reject".to_owned(),
                label: "Reject".to_owned(),
                decision: ApprovalDecision::Deny,
                feedback_allowed: true,
                scope: None,
            },
        ],
        feedback_allowed: true,
        guard_refusal: None,
    })
    .map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "approval public details could not be encoded",
        )
    })
}

fn public_question_details(details: &Map<String, Value>) -> Result<Value> {
    let form: FormInfo = serde_json::from_value(Value::Object(details.clone())).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "pending request omitted its offered form",
        )
    })?;
    let questions = form
        .fields
        .iter()
        .map(|field| {
            let (kind, free_entry) = match field.field_type.as_str() {
                "number" | "integer" => (QuestionKind::Number, false),
                "boolean" => (QuestionKind::Boolean, false),
                "multiselect" => (QuestionKind::Multiple, field.custom),
                "external" => (QuestionKind::Resource, false),
                _ if !field.options.is_empty() => (QuestionKind::Single, field.custom),
                _ => (QuestionKind::Text, true),
            };
            Ok(Question {
                id: field.key.clone(),
                kind,
                title: field.title.clone().or_else(|| Some(form.title.clone())),
                prompt: field.description.clone().or_else(|| field.title.clone()),
                options: field
                    .options
                    .iter()
                    .map(|option| QuestionOption {
                        id: option.value.clone(),
                        label: option.label.clone(),
                        description: option.description.clone(),
                    })
                    .collect(),
                free_entry,
                is_secret: false,
                min_selections: field.min_items,
                max_selections: field.max_items,
            })
        })
        .collect::<Result<Vec<Question>>>()?;
    serde_json::to_value(QuestionRequest { questions }).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "question public details could not be encoded",
        )
    })
}

/// One validated native reply: which route to write and its exact payload.
/// The Eliot command id is retained host-side; HTTP has no idempotency
/// handle, so a lost reply settles unknown and is never written again.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct StagedReply {
    pub route: ReplyRoute,
    pub native_id: String,
}

/// The exact native write a staged reply performs.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ReplyRoute {
    Permission {
        decision: String,
        message: Option<String>,
    },
    Form {
        answer: Map<String, Value>,
    },
    FormCancel,
}

/// Describe a `permission.asked` payload as an `approval` request bound to
/// the exact owned session and the active turn. The event carries no turn;
/// the caller binds its current active turn (an ask with no active turn is
/// foreign or pre-readiness and never reaches describe).
pub(crate) fn describe_permission(
    asked: &PermissionRequest,
    expected_session: &str,
    active_turn: &str,
) -> Result<PendingRequest> {
    if asked.session_id != expected_session {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "OpenCode permission request named another native session",
        ));
    }
    require_nonempty(&asked.id, "permission id")?;
    require_nonempty(&asked.action, "permission action")?;
    for resource in &asked.resources {
        require_nonempty(resource, "permission resource")?;
    }
    Ok(PendingRequest {
        id: asked.id.clone(),
        turn_id: active_turn.to_owned(),
        kind: "approval".to_owned(),
        details: serde_json::json!({
            "permission_id": asked.id,
            "action": asked.action,
            "resources": asked.resources,
            "save": asked.save,
            "message": asked.message,
        }),
    })
}

/// Describe a `form.created` payload as a `question` request bound to the
/// exact owned session and the active turn. The wire `sessionID` may carry
/// the upstream `"global"` sentinel for MCP elicitation; anything but the
/// exact owned session never binds.
pub(crate) fn describe_form(
    form: &FormInfo,
    expected_session: &str,
    active_turn: &str,
) -> Result<PendingRequest> {
    if form.session_id != expected_session {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "OpenCode form named another native session",
        ));
    }
    require_nonempty(&form.id, "form id")?;
    require_nonempty(&form.title, "form title")?;
    if form.fields.is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "OpenCode form offered no fields",
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for field in &form.fields {
        require_nonempty(&field.key, "form field key")?;
        require_nonempty(&field.field_type, "form field type")?;
        if !seen.insert(field.key.as_str()) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "OpenCode form offered a duplicate field key",
            ));
        }
        for option in &field.options {
            require_nonempty(&option.value, "form option value")?;
            require_nonempty(&option.label, "form option label")?;
        }
    }
    let details = serde_json::to_value(form).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "OpenCode form details could not be encoded",
        )
    })?;
    Ok(PendingRequest {
        id: form.id.clone(),
        turn_id: active_turn.to_owned(),
        kind: "question".to_owned(),
        details,
    })
}

/// Stage the one-shot native write for a previously described request.
/// Every error here becomes a rejected reply: the caller's choice/answer
/// did not match the currently offered set.
pub(crate) fn reply_for(request: &PendingRequest, verb: &str, args: &Value) -> Result<StagedReply> {
    match (request.kind.as_str(), verb) {
        ("approval", "approve") => reply_to_approval(request, true, args),
        ("approval", "deny") => reply_to_approval(request, false, args),
        ("question", "answer") => reply_to_form(request, args),
        ("question", "deny") => reply_to_form_cancel(request, args),
        _ => Err(Error::new(
            ErrorCode::Unsupported,
            "reply verb is unsupported for this native request",
        )),
    }
}

/// Approval replies: the installed offer is always the three decisions
/// (`once`, `always`, `reject`). Approve offers two decisions, so it must
/// name one with `choice_id` (no default choice); deny has only `reject`.
/// An explicit `choice_id` must name an offered decision the verb can
/// decide. `feedback` travels as the reply `message`.
fn reply_to_approval(request: &PendingRequest, approve: bool, args: &Value) -> Result<StagedReply> {
    let args = eliot_plugin::session::approval_reply_args(args)?;
    let offered = ["once", "always", "reject"];
    let wanted = match args.get("choice_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(choice)) if !choice.is_empty() => Some(choice.as_str()),
        Some(_) => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "approval choice_id must be a non-empty string",
            ));
        }
    };
    if let Some(wanted) = wanted
        && !offered.contains(&wanted)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "approval choice was not among the offered choices",
        ));
    }
    let verb = if approve { "approve" } else { "deny" };
    let decision = match (approve, wanted) {
        (true, None) => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "approve must name its choice_id: the offer has two approving decisions (once, always)",
            ));
        }
        (false, None) => "reject",
        (true, Some("once" | "always")) => wanted.expect("checked offered decision"),
        (false, Some("reject")) => "reject",
        _ => {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!(
                    "approval choice {} cannot be decided by {verb}",
                    wanted.unwrap_or_default()
                ),
            ));
        }
    };
    let message = match args.get("feedback") {
        None | Some(Value::Null) => None,
        Some(Value::String(feedback)) => Some(feedback.clone()),
        Some(_) => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "approval feedback must be a string",
            ));
        }
    };
    let native_id = request
        .details
        .get("permission_id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "pending request omitted its permission id",
            )
        })?;
    Ok(StagedReply {
        route: ReplyRoute::Permission {
            decision: decision.to_owned(),
            message,
        },
        native_id: native_id.to_owned(),
    })
}

/// Canonical answers via the shared DTO, converted to native scalar,
/// string-array, number or boolean by the offered field type. Unknown
/// fields and non-offered option values reject before any write; the
/// native endpoint enforces required, when, formats, bounds and defaults.
fn reply_to_form(request: &PendingRequest, args: &Value) -> Result<StagedReply> {
    let parsed = AnswerArgs::parse(args)?;
    let form: FormInfo = serde_json::from_value(request.details.clone()).map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "pending request omitted its offered form",
        )
    })?;
    let offered = form
        .fields
        .iter()
        .map(|field| (field.key.as_str(), field))
        .collect::<std::collections::BTreeMap<_, _>>();
    let mut answer = Map::new();
    for (key, entry) in &parsed.answers {
        let field = offered.get(key.as_str()).ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "answer names a field that was not offered",
            )
        })?;
        let value = native_value(field, &entry.answers)?;
        answer.insert(key.clone(), value);
    }
    let native_id = request
        .details
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "pending request omitted its form id",
            )
        })?;
    Ok(StagedReply {
        route: ReplyRoute::Form { answer },
        native_id: native_id.to_owned(),
    })
}

fn native_value(field: &crate::native::types::FormField, answers: &[String]) -> Result<Value> {
    fn single(answers: &[String]) -> Result<&str> {
        match answers {
            [one] => Ok(one.as_str()),
            _ => Err(Error::new(
                ErrorCode::Invalid,
                "answer must contain exactly one value for this field type",
            )),
        }
    }
    fn offered(field: &crate::native::types::FormField, values: &[&str]) -> Result<()> {
        if field.custom || field.options.is_empty() {
            return Ok(());
        }
        for value in values {
            if !field.options.iter().any(|option| option.value == *value) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "answer was not among the offered choices",
                ));
            }
        }
        Ok(())
    }
    match field.field_type.as_str() {
        "number" | "integer" => {
            let one = single(answers)?;
            let value = serde_json::from_str::<serde_json::Number>(one)
                .map_err(|_| Error::new(ErrorCode::Invalid, "answer must be a number"))?;
            if value.as_f64().is_none_or(|n| !n.is_finite()) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "answer must be a finite number",
                ));
            }
            Ok(Value::Number(value))
        }
        "boolean" => {
            let one = single(answers)?;
            match one {
                "true" => Ok(Value::Bool(true)),
                "false" => Ok(Value::Bool(false)),
                _ => Err(Error::new(ErrorCode::Invalid, "answer must be a boolean")),
            }
        }
        "multiselect" => {
            let values: Vec<&str> = answers.iter().map(String::as_str).collect();
            offered(field, &values)?;
            if let Some(min) = field.min_items
                && (values.len() as u64) < min
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "answer has fewer selections than the offered minimum",
                ));
            }
            if let Some(max) = field.max_items
                && (values.len() as u64) > max
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "answer has more selections than the offered maximum",
                ));
            }
            Ok(Value::Array(
                values
                    .into_iter()
                    .map(Into::into)
                    .map(Value::String)
                    .collect(),
            ))
        }
        "external" => Err(Error::new(
            ErrorCode::Unsupported,
            "external form field has no verified value submission; the form can still be denied or partially answered without it",
        )),
        _ => {
            let one = single(answers)?;
            offered(field, &[one])?;
            Ok(Value::String(one.to_owned()))
        }
    }
}

/// Deny on a question cancels the native form. No answers travel.
fn reply_to_form_cancel(request: &PendingRequest, args: &Value) -> Result<StagedReply> {
    if args.as_object().is_none_or(|args| !args.is_empty()) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "form cancel args must be an empty object",
        ));
    }
    let native_id = request
        .details
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "pending request omitted its form id",
            )
        })?;
    Ok(StagedReply {
        route: ReplyRoute::FormCancel,
        native_id: native_id.to_owned(),
    })
}

fn require_nonempty(value: &str, what: &str) -> Result<()> {
    eliot_plugin::session::require_nonempty(value, "OpenCode", what)
}
