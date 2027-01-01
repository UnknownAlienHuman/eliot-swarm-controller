use eliot_core::{
    Error, ErrorCode, PendingRequest, Result,
    requests::{AnswerArgs, ApprovalArgs, Question, QuestionKind, QuestionOption},
};
use eliot_plugin::session::{decode_native_request, make_pending_request};
use serde_json::{Value, json};

pub(crate) fn describe_request(
    method: &str,
    params: &Value,
    transport_id: &Value,
    thread: &str,
    turn: &str,
) -> Result<PendingRequest> {
    if params["threadId"] != thread || params["turnId"] != turn {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Codex request is outside the active turn",
        ));
    }
    let mut details = json!({"transport_id":transport_id});
    let kind = match method {
        "item/commandExecution/requestApproval"
            if params["kind"].is_null() || params["kind"] == "command" =>
        {
            details["command"] = params["command"].clone();
            details["cwd"] = params["cwd"].clone();
            "command_execution_approval"
        }
        "item/fileChange/requestApproval" if params["grantRoot"].is_null() => {
            "file_change_approval"
        }
        "item/tool/requestUserInput" => {
            let questions = params["questions"]
                .as_array()
                .ok_or_else(|| Error::new(ErrorCode::NativeProtocol, "Missing Codex questions"))?;
            let mut offers = Vec::new();
            for q in questions {
                let secret = q["isSecret"] == true;
                let mut options = Vec::new();
                if !secret && let Some(choices) = q["options"].as_array() {
                    for choice in choices {
                        let label: String =
                            decode_native_request(&choice["label"], "Missing Codex option label")?;
                        options.push(QuestionOption {
                            id: label.clone(),
                            label,
                            description: choice["description"]
                                .as_str()
                                .filter(|v| !v.is_empty())
                                .map(str::to_owned),
                        });
                    }
                }
                let visible = |key: &str| q[key].as_str().filter(|_| !secret).map(str::to_owned);
                offers.push(Question {
                    id: decode_native_request(&q["id"], "Missing Codex question id")?,
                    kind: if options.is_empty() {
                        QuestionKind::Text
                    } else {
                        QuestionKind::Single
                    },
                    title: visible("header"),
                    prompt: visible("question"),
                    options,
                    free_entry: secret || q["isOther"] == true,
                    is_secret: secret,
                    min_selections: None,
                    max_selections: None,
                });
            }
            details["questions"] = json!(offers);
            "user_input"
        }
        _ => {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Unsupported Codex request",
            ));
        }
    };
    details["reason"] = params["reason"].clone();
    let id = format!("codex-request:{}", json!([thread, turn, transport_id]));
    make_pending_request(id, turn, kind, || {
        std::mem::take(details.as_object_mut().expect("request object"))
    })
}

pub(crate) fn public_request_view(request: &PendingRequest) -> Result<(String, Value)> {
    let details = &request.details;
    if request.kind == "user_input" {
        return Ok(("question".into(), json!({"questions":details["questions"]})));
    }
    let question = if request.kind == "command_execution_approval" {
        "Run this command?"
    } else {
        "Change these files?"
    };
    let text = |key: &str| details[key].as_str();
    let mut summary = text("reason").unwrap_or(question).to_owned();
    for (key, before) in [("command", "\n"), ("cwd", "\nFolder: ")] {
        if let Some(value) = text(key) {
            summary.push_str(before);
            summary.push_str(value);
        }
    }
    Ok((
        "approval".into(),
        json!({"summary":summary,"feedback_allowed":false,"choices":[
            {"id":"approve","label":"Approve","decision":"approve","feedback_allowed":false},
            {"id":"deny","label":"Deny","decision":"deny","feedback_allowed":false}
        ]}),
    ))
}

pub(crate) fn reply_for(request: &PendingRequest, verb: &str, args: &Value) -> Result<Value> {
    match (request.kind.as_str(), verb) {
        ("command_execution_approval" | "file_change_approval", "approve" | "deny") => {
            let reply = ApprovalArgs::parse(args)?;
            if reply.feedback.is_some() || reply.choice_id.as_deref().is_some_and(|id| id != verb) {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "Invalid Codex approval choice",
                ));
            }
            let decisions = crate::settings::load_or_defaults()
                .protocol
                .approval_decisions;
            Ok(
                json!({"decision":if verb=="approve"{decisions[0].clone()}else{decisions[1].clone()}}),
            )
        }
        ("user_input", "answer") => {
            let answers = AnswerArgs::parse(args)?;
            let questions: Vec<Question> =
                decode_native_request(&request.details["questions"], "Invalid Codex question")?;
            for (id, answer) in &answers.answers {
                let question = questions
                    .iter()
                    .find(|q| &q.id == id)
                    .ok_or_else(|| Error::new(ErrorCode::Invalid, "Unknown Codex question"))?;
                if question.is_secret {
                    return Err(Error::new(
                        ErrorCode::SecretInPayload,
                        "Secret answers are unsupported",
                    ));
                }
                if !question.free_entry
                    && !question.options.is_empty()
                    && answer
                        .answers
                        .iter()
                        .any(|value| !question.options.iter().any(|o| o.id == *value))
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "Answer is not among the offered options",
                    ));
                }
            }
            Ok(json!(answers))
        }
        _ => Err(Error::new(
            ErrorCode::Unsupported,
            "Unsupported Codex reply",
        )),
    }
}
