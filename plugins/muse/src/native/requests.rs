use crate::native::types::{
    NativeApprovalDecideParams, NativeApprovalRequestParams, NativeUserInputAnswer,
    NativeUserInputAnswerParams, NativeUserInputCancelParams, NativeUserInputRequestParams,
};
use eliot_core::ErrorCode;
use eliot_core::requests::{
    AnswerArgs, ApprovalChoice, ApprovalDecision, ApprovalRequest, Question, QuestionKind,
    QuestionOption, QuestionRequest,
};
use eliot_core::{Error, PendingRequest, Result};
use eliot_plugin::{MAX_EVENT_BYTES, protocol::MAX_COMMAND_ID_BYTES};
use serde::Deserialize;
use serde_json::{Map, Value};

const APPROVAL_REQUEST: &str = "approval/request";
const USER_INPUT_REQUEST: &str = "userInput/request";

/// One validated native reply: the exact command-lane method plus its params.
/// The decision/answer never travels as the transport response — the receipt
/// (`{}`) only acknowledges presentation (SS5.3.3).
#[derive(Debug)]
pub(crate) struct NativeReply {
    pub method: &'static str,
    pub params: Value,
}

/// Describe only the two server-request families Eliot can answer.
/// Rejects anything outside the exact owned session and active turn; child
/// (subagent-origin) approvals are described like parent-own ones — the
/// origin is provenance in `details`, the decision still targets the exact
/// approval id on this session.
pub(crate) fn describe_request(
    method: &str,
    params: &Value,
    expected_session: &str,
    active_turn: &str,
) -> Result<PendingRequest> {
    validate_request_scope(expected_session, active_turn)?;
    match method {
        APPROVAL_REQUEST => describe_approval(params, expected_session, active_turn),
        USER_INPUT_REQUEST => describe_user_input(params, expected_session, active_turn),
        _ => Err(Error::new(
            ErrorCode::Unsupported,
            "Muse server request method is unsupported",
        )),
    }
}

fn describe_approval(
    params: &Value,
    expected_session: &str,
    active_turn: &str,
) -> Result<PendingRequest> {
    let request: NativeApprovalRequestParams =
        decode_params(params, "approval request params are invalid")?;
    validate_session_turn(
        &request.session_id,
        &request.turn_id,
        expected_session,
        active_turn,
    )?;
    require_nonempty(&request.approval_id, "approval id")?;
    require_nonempty(&request.view_cursor, "approval view cursor")?;
    if request.available_choices.is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Muse approval offered no choices",
        ));
    }
    {
        let mut seen = std::collections::HashSet::new();
        for choice in &request.available_choices {
            require_nonempty(&choice.choice_id, "approval choice id")?;
            require_nonempty(&choice.decision, "approval choice decision")?;
            require_nonempty(&choice.label, "approval choice label")?;
            require_nonempty(&choice.scope, "approval choice scope")?;
            if !seen.insert(choice.choice_id.as_str()) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Muse approval offered a duplicate choice id",
                ));
            }
        }
    }
    if request.current_requirement_id.approval_id != request.approval_id {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Muse approval requirement does not belong to its approval",
        ));
    }
    if !request.subject.is_object() {
        return Err(Error::new(
            ErrorCode::NativeProtocol,
            "Muse approval subject is not an object",
        ));
    }
    let raw_args_bytes = params
        .get("rawArgs")
        .and_then(Value::as_str)
        .map(str::len)
        .unwrap_or(0);
    let mut details = Map::new();
    details.insert(
        "session_id".to_owned(),
        Value::String(request.session_id.clone()),
    );
    details.insert("turn_id".to_owned(), Value::String(request.turn_id.clone()));
    details.insert(
        "approval_id".to_owned(),
        Value::String(request.approval_id.clone()),
    );
    details.insert("item_id".to_owned(), Value::String(request.item_id.clone()));
    details.insert(
        "tool_name".to_owned(),
        Value::String(request.tool_name.clone()),
    );
    details.insert(
        "tool_call_id".to_owned(),
        Value::String(request.tool_call_id.clone()),
    );
    if let Some(task_id) = request.task_id.as_deref() {
        details.insert("task_id".to_owned(), Value::String(task_id.to_owned()));
    }
    if let Some(judge_escalated) = request.judge_escalated {
        details.insert("judge_escalated".to_owned(), Value::Bool(judge_escalated));
    }
    if let Some(protected_write) = request.protected_write {
        details.insert("protected_write".to_owned(), Value::Bool(protected_write));
    }
    details.insert("subject".to_owned(), request.subject.clone());
    details.insert(
        "raw_args_bytes".to_owned(),
        Value::from(raw_args_bytes as u64),
    );
    // Raw validated JSON: future additive-optional choice members (rule
    // previews) survive without DTO churn; the reply path parses defensively.
    details.insert(
        "available_choices".to_owned(),
        params
            .get("availableChoices")
            .cloned()
            .unwrap_or(Value::Null),
    );
    details.insert(
        "current_requirement".to_owned(),
        params
            .get("currentRequirementId")
            .cloned()
            .unwrap_or(Value::Null),
    );
    details.insert(
        "offer_seq".to_owned(),
        Value::from(request.current_requirement_id.source_index),
    );
    if let Some(origin) = request.subagent_origin.clone() {
        details.insert("subagent_origin".to_owned(), origin);
    }
    details.insert(
        "view_cursor".to_owned(),
        Value::String(request.view_cursor.clone()),
    );
    make_pending(
        expected_session,
        active_turn,
        &request.approval_id,
        "approval",
        details,
    )
}

fn describe_user_input(
    params: &Value,
    expected_session: &str,
    active_turn: &str,
) -> Result<PendingRequest> {
    let request: NativeUserInputRequestParams =
        decode_params(params, "user-input request params are invalid")?;
    validate_session_turn(
        &request.session_id,
        &request.turn_id,
        expected_session,
        active_turn,
    )?;
    require_nonempty(&request.user_input_id, "user-input id")?;
    require_nonempty(&request.view_cursor, "user-input view cursor")?;
    if request.questions.is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Muse user-input request offered no questions",
        ));
    }
    {
        let mut seen = std::collections::HashSet::new();
        for question in &request.questions {
            require_nonempty(&question.id, "user-input question id")?;
            if !seen.insert(question.id.as_str()) {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "Muse user-input request has a duplicate question id",
                ));
            }
            if !matches!(question.selection.mode.as_str(), "single" | "multiple") {
                return Err(Error::new(
                    ErrorCode::NativeProtocol,
                    "Muse user-input selection mode is not single or multiple",
                ));
            }
            if question
                .selection
                .min_selections
                .is_some_and(|bound| bound < 0)
                || question
                    .selection
                    .max_selections
                    .is_some_and(|bound| bound < 0)
            {
                return Err(Error::new(
                    ErrorCode::NativeProtocol,
                    "Muse user-input selection bound is negative",
                ));
            }
            for option in &question.options {
                require_nonempty(&option.label, "user-input option label")?;
            }
        }
    }
    let mut details = Map::new();
    details.insert(
        "session_id".to_owned(),
        Value::String(request.session_id.clone()),
    );
    details.insert("turn_id".to_owned(), Value::String(request.turn_id.clone()));
    details.insert(
        "user_input_id".to_owned(),
        Value::String(request.user_input_id.clone()),
    );
    details.insert("item_id".to_owned(), Value::String(request.item_id.clone()));
    details.insert(
        "tool_name".to_owned(),
        Value::String(request.tool_name.clone()),
    );
    details.insert(
        "tool_call_id".to_owned(),
        Value::String(request.tool_call_id.clone()),
    );
    if let Some(auto_ms) = request.auto_resolution_ms {
        details.insert("auto_resolution_ms".to_owned(), Value::from(auto_ms));
    }
    details.insert(
        "questions".to_owned(),
        params.get("questions").cloned().unwrap_or(Value::Null),
    );
    details.insert(
        "view_cursor".to_owned(),
        Value::String(request.view_cursor.clone()),
    );
    make_pending(
        expected_session,
        active_turn,
        &request.user_input_id,
        "user_input",
        details,
    )
}

/// Project the retained native offer to its public `request.opened` kind and
/// details: kind `approval` with the shared `ApprovalRequest`, or kind
/// `question` with the shared `QuestionRequest`. Native binding, offers,
/// requirement and view metadata stay private in the pending entry; every
/// initial, refresh and reopen branch publishes through this projection.
/// Unknown future approval decisions stay out of the public offer: no verb
/// can decide them, so presenting them would invite an undecidable choice.
pub(crate) fn public_request_view(request: &PendingRequest) -> Result<(String, Value)> {
    let details = request.details.as_object().ok_or_else(|| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "pending request details are not an object",
        )
    })?;
    match request.kind.as_str() {
        "approval" => Ok(("approval".to_owned(), public_approval_details(details)?)),
        "user_input" => Ok(("question".to_owned(), public_question_details(details)?)),
        _ => Err(Error::new(
            ErrorCode::SourceIntegrity,
            "pending request kind is neither approval nor user input",
        )),
    }
}

fn public_approval_details(details: &Map<String, Value>) -> Result<Value> {
    let offered: Vec<OfferedChoice> = details
        .get("available_choices")
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "pending request omitted its offered choices",
            )
        })?;
    let choices = offered
        .iter()
        .filter_map(|choice| {
            public_decision(choice.decision.as_str()).map(|decision| ApprovalChoice {
                id: choice.choice_id.clone(),
                label: choice.label.clone(),
                decision,
                feedback_allowed: choice.accepts_feedback,
            })
        })
        .collect::<Vec<_>>();
    let feedback_allowed = offered.iter().any(|choice| choice.accepts_feedback);
    let mut summary = approval_summary(details);
    if choices.is_empty() && !offered.is_empty() {
        summary.push_str(" (no currently decidable choice)");
    }
    serde_json::to_value(ApprovalRequest {
        summary,
        choices,
        feedback_allowed,
        guard_refusal: None,
    })
    .map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "approval public details could not be encoded",
        )
    })
}

fn public_decision(decision: &str) -> Option<ApprovalDecision> {
    match decision {
        "approved" | "approvedForSession" | "approvedPolicyAmendment" => {
            Some(ApprovalDecision::Approve)
        }
        "denied" | "deniedPolicyAmendment" => Some(ApprovalDecision::Deny),
        _ => None,
    }
}

/// Neutral owner-facing approval context: the tool name, the subject fields
/// the offer actually carries (command, cwd, paths and other plain string
/// values), escalation flags and child provenance. Nested values and
/// binding-id keys stay out; known secrets are redacted again before commit.
fn approval_summary(details: &Map<String, Value>) -> String {
    let mut summary = match details
        .get("tool_name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
    {
        Some(tool) => format!("Approval for tool '{tool}'"),
        None => "Approval requested".to_owned(),
    };
    if let Some(subject) = details.get("subject").and_then(Value::as_object) {
        for (key, value) in subject {
            if is_binding_id_key(key) {
                continue;
            }
            match value {
                Value::String(text) if !text.is_empty() => {
                    summary.push_str(", ");
                    summary.push_str(key);
                    summary.push_str(" '");
                    summary.push_str(text);
                    summary.push('\'');
                }
                Value::Array(items) if !items.is_empty() && items.iter().all(Value::is_string) => {
                    let shown = items
                        .iter()
                        .filter_map(Value::as_str)
                        .filter(|item| !item.is_empty())
                        .collect::<Vec<_>>();
                    if let Some((first, rest)) = shown.split_first() {
                        summary.push_str(", ");
                        summary.push_str(key);
                        summary.push_str(" '");
                        summary.push_str(first);
                        summary.push('\'');
                        for item in rest {
                            summary.push_str(", '");
                            summary.push_str(item);
                            summary.push('\'');
                        }
                    }
                }
                _ => {}
            }
        }
    }
    if details.get("judge_escalated").and_then(Value::as_bool) == Some(true) {
        summary.push_str(" [judge-escalated]");
    }
    if details.get("protected_write").and_then(Value::as_bool) == Some(true) {
        summary.push_str(" [protected-write]");
    }
    if details
        .get("subagent_origin")
        .is_some_and(|origin| !origin.is_null())
    {
        summary.push_str(" (requested by a child agent)");
    }
    summary
}

/// Binding-id shaped subject keys stay out of the public summary; the
/// pending identity already carries the exact native binding.
fn is_binding_id_key(key: &str) -> bool {
    let lower = key.to_lowercase();
    lower == "id"
        || lower == "ids"
        || lower.ends_with("_id")
        || lower.ends_with("_ids")
        || lower.ends_with("-id")
        || lower.ends_with(".id")
        || key.ends_with("Id")
        || key.ends_with("ID")
        || key.ends_with("Ids")
        || key.ends_with("IDS")
}

fn public_question_details(details: &Map<String, Value>) -> Result<Value> {
    let offered: Vec<OfferedQuestion> = details
        .get("questions")
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "pending request omitted question offers",
            )
        })?;
    let mut questions = Vec::with_capacity(offered.len());
    for question in &offered {
        // The native offer carries labels but no option ids, so the label is
        // the canonical option id; it carries no secrecy marker either.
        // Native option descriptions are preserved verbatim for display.
        let options = question
            .options
            .iter()
            .map(|option| QuestionOption {
                id: option.label.clone(),
                label: option.label.clone(),
                description: option.description.clone(),
            })
            .collect::<Vec<_>>();
        let kind = if options.is_empty() {
            QuestionKind::Text
        } else {
            match question.selection.mode.as_str() {
                "single" => QuestionKind::Single,
                "multiple" => QuestionKind::Multiple,
                _ => {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "pending request carries an unknown selection mode",
                    ));
                }
            }
        };
        questions.push(Question {
            id: question.id.clone(),
            kind,
            title: Some(question.header.clone()),
            prompt: Some(question.question.clone()),
            options,
            // The MSP wire always allows the free-text alternative
            // (`freeText` <=500 chars) alongside offered options, so the
            // public surface always exposes free entry.
            free_entry: true,
            is_secret: false,
            min_selections: question
                .selection
                .min_selections
                .and_then(|bound| u64::try_from(bound).ok()),
            max_selections: question
                .selection
                .max_selections
                .and_then(|bound| u64::try_from(bound).ok()),
        });
    }
    serde_json::to_value(QuestionRequest { questions }).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "question public details could not be encoded",
        )
    })
}

/// Build the one-shot native command for a previously described request.
/// Every error here becomes a rejected (never applied, never unknown) reply:
/// the caller's choice/answer did not match the currently offered set.
pub(crate) fn reply_for(
    request: &PendingRequest,
    verb: &str,
    args: &Value,
    command_id: &str,
    session_id: &str,
) -> Result<NativeReply> {
    match (request.kind.as_str(), verb) {
        ("approval", "approve") => reply_to_approval(request, true, args, command_id, session_id),
        ("approval", "deny") => reply_to_approval(request, false, args, command_id, session_id),
        ("user_input", "answer") => reply_to_user_input(request, args, command_id, session_id),
        ("user_input", "deny") => reply_to_user_input_cancel(request, args, command_id, session_id),
        _ => Err(Error::new(
            ErrorCode::Unsupported,
            "reply verb is unsupported for this native request",
        )),
    }
}

fn reply_to_approval(
    request: &PendingRequest,
    approve: bool,
    args: &Value,
    command_id: &str,
    session_id: &str,
) -> Result<NativeReply> {
    let args = eliot_plugin::session::approval_reply_args(args)?;
    let choices: Vec<OfferedChoice> = request
        .details
        .get("available_choices")
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "pending request omitted its offered choices",
            )
        })?;
    let requirement: NativeApprovalRequirementGuard = serde_json::from_value(
        request
            .details
            .get("current_requirement")
            .cloned()
            .unwrap_or(Value::Null),
    )
    .map_err(|_| {
        Error::new(
            ErrorCode::SourceIntegrity,
            "pending request omitted its current requirement",
        )
    })?;
    let wanted = args
        .get("choice_id")
        .map(|value| {
            value
                .as_str()
                .filter(|text| !text.is_empty())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::Invalid,
                        "approval choice_id must be a non-empty string",
                    )
                })
        })
        .transpose()?;
    let choice = resolve_choice(&choices, approve, wanted)?;
    let feedback = match args.get("feedback") {
        None => None,
        Some(Value::String(text)) => {
            if !choice.accepts_feedback {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "approval feedback is only valid on a choice that accepts it",
                ));
            }
            Some(text.clone())
        }
        Some(_) => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "approval feedback must be a string",
            ));
        }
    };
    let approval_id = request
        .details
        .get("approval_id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "pending request omitted its approval id",
            )
        })?;
    let params = NativeApprovalDecideParams {
        approval_id: approval_id.to_owned(),
        choice_id: choice.choice_id.clone(),
        command_id: command_id.to_owned(),
        requirement_id: crate::native::types::NativeApprovalRequirementRef {
            approval_id: requirement.approval_id,
            source_index: requirement.source_index,
        },
        session_id: session_id.to_owned(),
        feedback,
    };
    let params = serde_json::to_value(params).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "approval decide params could not be encoded",
        )
    })?;
    Ok(NativeReply {
        method: "approval/decide",
        params,
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OfferedChoice {
    choice_id: String,
    decision: String,
    label: String,
    #[serde(default)]
    accepts_feedback: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeApprovalRequirementGuard {
    approval_id: String,
    source_index: i64,
}

fn resolve_choice<'a>(
    choices: &'a [OfferedChoice],
    approve: bool,
    wanted: Option<&str>,
) -> Result<&'a OfferedChoice> {
    let verb = if approve { "approve" } else { "deny" };
    let compatible = |decision: &str| {
        if approve {
            matches!(
                decision,
                "approved" | "approvedForSession" | "approvedPolicyAmendment"
            )
        } else {
            matches!(decision, "denied" | "deniedPolicyAmendment")
        }
    };
    if let Some(wanted) = wanted {
        let choice = choices
            .iter()
            .find(|choice| choice.choice_id == wanted)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Invalid,
                    "approval choice was not among the offered choices",
                )
            })?;
        if !compatible(choice.decision.as_str()) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("approval choice {wanted} cannot be decided by {verb}"),
            ));
        }
        return Ok(choice);
    }
    let compatible: Vec<&OfferedChoice> = choices
        .iter()
        .filter(|choice| compatible(&choice.decision))
        .collect();
    match compatible.as_slice() {
        [] => Err(Error::new(
            ErrorCode::Invalid,
            format!("no approval choice is currently offered for {verb}"),
        )),
        [only] => Ok(*only),
        // The owner inbox offers bare verbs without a choice id, and native
        // offers routinely pair a one-shot choice with a session/policy
        // variant. Rejecting here strands the decision: the same bare verb
        // rejects identically on every retry while the native turn waits.
        // Prefer the narrowest compatible scope so a bare verb always means
        // "this once". Ties at the narrowest rank stay ambiguous.
        many => {
            let mut best = many[0];
            let mut tied = false;
            for choice in many[1..].iter().copied() {
                let (rank, best_rank) = (
                    choice_scope_rank(&choice.decision),
                    choice_scope_rank(&best.decision),
                );
                if rank < best_rank {
                    best = choice;
                    tied = false;
                } else if rank == best_rank {
                    tied = true;
                }
            }
            if tied {
                Err(Error::new(
                    ErrorCode::Invalid,
                    format!("more than one approval choice is offered for {verb}; name choice_id"),
                ))
            } else {
                Ok(best)
            }
        }
    }
}

/// Narrowness rank for an approve/deny-compatible native decision: a bare
/// verb decides the smallest scope offered (one-shot before session before
/// policy amendment). Unknown decisions rank last and never win.
fn choice_scope_rank(decision: &str) -> u8 {
    match decision {
        "approved" | "denied" => 0,
        "approvedForSession" => 1,
        "approvedPolicyAmendment" | "deniedPolicyAmendment" => 2,
        _ => u8::MAX,
    }
}

fn reply_to_user_input(
    request: &PendingRequest,
    args: &Value,
    command_id: &str,
    session_id: &str,
) -> Result<NativeReply> {
    let parsed = AnswerArgs::parse(args)?;
    let answers = &parsed.answers;
    let questions: Vec<OfferedQuestion> = request
        .details
        .get("questions")
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "pending request omitted question offers",
            )
        })?;
    let offered = questions
        .iter()
        .map(|question| (question.id.clone(), question))
        .collect::<std::collections::BTreeMap<_, _>>();
    if answers.len() != offered.len() {
        return Err(Error::new(
            ErrorCode::Invalid,
            "answer must answer every offered question exactly once",
        ));
    }
    let mut wire = Vec::with_capacity(answers.len());
    for (question_id, answer) in answers {
        let question = offered.get(question_id).ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                "answer names a question that was not offered",
            )
        })?;
        wire.push(answer_for_canonical(question, &answer.answers)?);
    }
    // Deterministic wire order: the offered question order, not the JSON map
    // order, so value-identical replays stay byte-identical.
    wire.sort_by_key(|answer: &NativeUserInputAnswer| {
        offered
            .get(&answer.question_id)
            .and_then(|question| {
                questions
                    .iter()
                    .position(|offered| offered.id == question.id)
            })
            .unwrap_or(usize::MAX)
    });
    let user_input_id = request
        .details
        .get("user_input_id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "pending request omitted its user-input id",
            )
        })?;
    let params = NativeUserInputAnswerParams {
        answers: wire,
        command_id: command_id.to_owned(),
        session_id: session_id.to_owned(),
        user_input_id: user_input_id.to_owned(),
    };
    let params = serde_json::to_value(params).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "user-input answer params could not be encoded",
        )
    })?;
    Ok(NativeReply {
        method: "userInput/answer",
        params,
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OfferedQuestion {
    id: String,
    header: String,
    question: String,
    #[serde(default)]
    options: Vec<OfferedOption>,
    selection: OfferedSelection,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OfferedOption {
    label: String,
    #[serde(default)]
    description: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OfferedSelection {
    mode: String,
    #[serde(default)]
    min_selections: Option<i64>,
    #[serde(default)]
    max_selections: Option<i64>,
}

fn answer_for_canonical(
    question: &OfferedQuestion,
    answers: &[String],
) -> Result<NativeUserInputAnswer> {
    let labels = question
        .options
        .iter()
        .map(|option| option.label.as_str())
        .collect::<Vec<_>>();
    // The universal shape carries no note, so the wire note stays empty.
    let mut wire = NativeUserInputAnswer {
        question_id: question.id.clone(),
        selected_label: None,
        selected_labels: None,
        free_text: None,
        note: None,
    };
    if labels.is_empty() {
        let [text] = answers else {
            return Err(Error::new(
                ErrorCode::Invalid,
                "a text question takes exactly one answer",
            ));
        };
        if text.chars().count() > 500 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "answer text exceeds 500 chars",
            ));
        }
        wire.free_text = Some(text.clone());
    } else if question.selection.mode == "single" {
        let [label] = answers else {
            return Err(Error::new(
                ErrorCode::Invalid,
                "a single-mode question takes exactly one answer",
            ));
        };
        if labels.contains(&label.as_str()) {
            wire.selected_label = Some(label.clone());
        } else {
            // Upstream-supported free-text alternative: a non-option
            // string answers with the user's own wording.
            if label.chars().count() > 500 || label.is_empty() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "answer text exceeds 500 chars",
                ));
            }
            wire.free_text = Some(label.clone());
        }
    } else if question.selection.mode == "multiple" {
        // Answer-type rule: every offered label is a checked option and
        // travels as `selectedLabels`, even one: a single checkbox selection
        // stays a selection, subject to the offered bounds. Only a single
        // non-option string is typed text and travels as `freeText`. The
        // desktop upholds the other half (typing a label checks that option
        // instead of submitting label-identical free text), so the two shapes
        // never share a payload and neither is conflated with the other.
        if answers.len() == 1 && !labels.contains(&answers[0].as_str()) {
            let text = &answers[0];
            if text.is_empty() || text.chars().count() > 500 {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "answer text exceeds 500 chars",
                ));
            }
            wire.free_text = Some(text.clone());
            return Ok(wire);
        }
        if answers.is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "a multiple-mode answer takes at least one answer",
            ));
        }
        let mut picked: Vec<String> = Vec::with_capacity(answers.len());
        for label in answers {
            if !labels.contains(&label.as_str()) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "answer names an option that was not offered",
                ));
            }
            picked.push(label.clone());
        }
        if let Some(min) = question.selection.min_selections
            && (picked.len() as i64) < min
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "answer names fewer options than the offered minimum",
            ));
        }
        if let Some(max) = question.selection.max_selections
            && (picked.len() as i64) > max
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "answer names more options than the offered maximum",
            ));
        }
        wire.selected_labels = Some(picked);
    } else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "pending request carries an unknown selection mode",
        ));
    }
    Ok(wire)
}

fn reply_to_user_input_cancel(
    request: &PendingRequest,
    args: &Value,
    command_id: &str,
    session_id: &str,
) -> Result<NativeReply> {
    // Deny commands arrive in the universal approve/deny shape
    // ({choice_id?, feedback?}, enforced at admission): a bare inbox deny
    // carries nulls. A cancel takes no choice; owner feedback, when given,
    // travels as the native cancel reason.
    let args = eliot_plugin::session::approval_reply_args(args)?;
    if args
        .get("choice_id")
        .is_some_and(|choice_id| !choice_id.is_null())
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "cancel reply takes no choice",
        ));
    }
    let reason = match args.get("feedback") {
        None => None,
        Some(Value::Null) => None,
        Some(Value::String(reason)) if !reason.is_empty() => Some(reason.clone()),
        Some(_) => {
            return Err(Error::new(
                ErrorCode::Invalid,
                "cancel reason must be a non-empty string",
            ));
        }
    };
    let user_input_id = request
        .details
        .get("user_input_id")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "pending request omitted its user-input id",
            )
        })?;
    let params = NativeUserInputCancelParams {
        command_id: command_id.to_owned(),
        session_id: session_id.to_owned(),
        user_input_id: user_input_id.to_owned(),
        reason,
    };
    let params = serde_json::to_value(params).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "user-input cancel params could not be encoded",
        )
    })?;
    Ok(NativeReply {
        method: "userInput/cancel",
        params,
    })
}

/// Refresh the in-memory offer after `approval/updated`: the available
/// choices, current requirement and view cursor are replaced wholesale from
/// the validated raw params, plus the subject when the raw offer carries it
/// (stage resolutions advance with the requirement). The caller persists the
/// same refreshed offer to the Store under the exact pending id so the owner
/// projection exposes the current requirement; the reply path always decides
/// from this refreshed offer.
pub(crate) fn refresh_offer_from_raw(details: &mut Value, raw: &Value) -> Result<()> {
    let Some(fields) = details.as_object_mut() else {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "pending request details are not an object",
        ));
    };
    for key in ["availableChoices", "currentRequirementId", "viewCursor"] {
        let Some(value) = raw.get(key) else {
            return Err(Error::new(
                ErrorCode::NativeProtocol,
                "Muse approval update omitted its refreshed offer",
            ));
        };
        let camel = match key {
            "availableChoices" => "available_choices",
            "currentRequirementId" => "current_requirement",
            "viewCursor" => "view_cursor",
            _ => unreachable!("refresh keys"),
        };
        fields.insert(camel.to_owned(), value.clone());
    }
    if let Some(subject) = raw.get("subject") {
        fields.insert("subject".to_owned(), subject.clone());
    }
    if let Some(index) = raw
        .get("currentRequirementId")
        .and_then(|value| value.get("sourceIndex"))
        .and_then(Value::as_i64)
    {
        fields.insert("offer_seq".to_owned(), Value::from(index));
    }
    Ok(())
}

/// Whether `raw` proves a strictly newer multi-stage requirement than the
/// retained offer: same approval id, strictly greater source index. Anything
/// else (same or older index, another approval, malformed) is not newer.
pub(crate) fn is_newer_approval_requirement(existing_details: &Value, raw: &Value) -> bool {
    let current = existing_details
        .get("current_requirement")
        .and_then(|value| {
            Some((
                value.get("approvalId")?.as_str()?,
                value.get("sourceIndex")?.as_i64()?,
            ))
        });
    let incoming = raw.get("currentRequirementId").and_then(|value| {
        Some((
            value.get("approvalId")?.as_str()?,
            value.get("sourceIndex")?.as_i64()?,
        ))
    });
    match (current, incoming) {
        (Some((old_approval, old_index)), Some((new_approval, new_index))) => {
            !old_approval.is_empty() && old_approval == new_approval && new_index > old_index
        }
        _ => false,
    }
}

/// Whether a re-issued `approval/request` carries the same offer the entry
/// already holds (same choices and requirement): an idempotent re-presentation
/// refreshes nothing, a different offer replaces the in-memory snapshot.
pub(crate) fn same_approval_offer(
    existing_details: &Value,
    raw: &Value,
    policy: &eliot_core::SecretPolicy,
) -> bool {
    let existing = (
        existing_details.get("available_choices"),
        existing_details.get("current_requirement"),
    );
    let incoming = (raw.get("availableChoices"), raw.get("currentRequirementId"));
    match (existing, incoming) {
        ((Some(old_choices), Some(old_requirement)), (Some(choices), Some(requirement))) => {
            old_requirement == requirement && policy.same_redacted_values(old_choices, choices)
        }
        _ => false,
    }
}

fn make_pending(
    expected_session: &str,
    active_turn: &str,
    native_id: &str,
    kind: &str,
    details: Map<String, Value>,
) -> Result<PendingRequest> {
    let id = format!("muse-request:{expected_session}:{active_turn}:{native_id}");
    if id.len() > MAX_COMMAND_ID_BYTES {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "native request identity exceeds the public id limit",
        ));
    }
    let details = Value::Object(details);
    let encoded_details = serde_json::to_vec(&details).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "native request details could not be encoded",
        )
    })?;
    if encoded_details.len() > MAX_EVENT_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "native request details exceed the persisted-event limit",
        ));
    }
    Ok(PendingRequest {
        id,
        turn_id: active_turn.to_owned(),
        kind: kind.to_owned(),
        details,
    })
}

fn validate_request_scope(expected_session: &str, active_turn: &str) -> Result<()> {
    if expected_session.trim().is_empty() || active_turn.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "native request has no exact owned session and active turn",
        ));
    }
    Ok(())
}

fn validate_session_turn(
    actual_session: &str,
    actual_turn: &str,
    expected_session: &str,
    active_turn: &str,
) -> Result<()> {
    if actual_session != expected_session || actual_turn != active_turn {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "native request does not match the owned session and active turn",
        ));
    }
    Ok(())
}

fn require_nonempty(value: &str, what: &str) -> Result<()> {
    eliot_plugin::session::require_nonempty(value, "Muse", what)
}

fn decode_params<T: for<'de> Deserialize<'de>>(params: &Value, message: &str) -> Result<T> {
    serde_json::from_value(params.clone())
        .map_err(|_| Error::new(ErrorCode::NativeProtocol, message))
}
