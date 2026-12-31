//! Executor results share one transition to a scoped stop and proven park.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskBlocker {
    Input,
    Access,
    Dependency,
    Unclear,
    Cant,
}

impl TaskBlocker {
    /// Untyped explanations are requests for input.
    pub fn parse(text: &str) -> (Self, &str) {
        let text = text.trim();
        let (tag, detail) = text.split_once(':').unwrap_or((text, ""));
        let kind = match tag.trim() {
            "cant" => Self::Cant,
            "access" => Self::Access,
            "dependency" => Self::Dependency,
            "unclear" => Self::Unclear,
            "input" => Self::Input,
            _ => return (Self::Input, text),
        };
        (kind, detail.trim())
    }

    pub fn reason(self) -> &'static str {
        match self {
            Self::Input => "blocked:input",
            Self::Access => "blocked:access",
            Self::Dependency => "blocked:dependency",
            Self::Unclear => "blocked:unclear",
            Self::Cant => "blocked:cant",
        }
    }

    pub fn is_hold(reason: &str) -> bool {
        [
            Self::Input,
            Self::Access,
            Self::Dependency,
            Self::Unclear,
            Self::Cant,
        ]
        .into_iter()
        .any(|kind| kind.reason() == reason)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, JsonSchema, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TaskResultTransition {
    Change,
    NoChange,
    MissingReport {
        repeated: bool,
    },
    Report,
    ReportOwnerGate,
    Rejected,
    Blocked {
        blocker: TaskBlocker,
        repeated: bool,
    },
}

impl TaskResultTransition {
    pub(super) fn apply(
        self,
        state: &mut TaskExecutionState,
        scope: &CommandScope,
        park_op_id: &str,
    ) -> Result<TaskExecutionIntent> {
        let attempt = validate_current_attempt(state, scope)?;
        if let Self::Blocked { blocker, .. } = self
            && attempt.role == AttemptRole::Manager
            && attempt.status == AttemptStatus::Running
            && state.held_reason.as_deref() == Some("children")
        {
            MANAGER_BLOCKED.apply_task(state)?;
            state.held_reason = Some(blocker.reason().to_owned());
            return request_stop(
                current_attempt_mut(state, scope)?,
                park_op_id,
                "manager_blocked",
            );
        }
        if attempt.role != AttemptRole::Executor || attempt.status != AttemptStatus::Running {
            return Err(invalid_transition(
                "A result requires the running executor Attempt",
            ));
        }
        let rule = match self {
            Self::Change | Self::NoChange => RESULT_CHANGE,
            Self::Report => RESULT_REPORT_REVIEW,
            Self::ReportOwnerGate => RESULT_REPORT_GATE,
            Self::Rejected => RESULT_REJECTED,
            Self::Blocked {
                blocker: TaskBlocker::Cant | TaskBlocker::Input,
                repeated: true,
            } => RESULT_BLOCKER_ANALYSIS,
            Self::Blocked { blocker, .. } => {
                state.held_reason = Some(blocker.reason().to_owned());
                RESULT_BLOCKED
            }
            Self::MissingReport { repeated: false } => RESULT_MISSING,
            Self::MissingReport { repeated: true } => RESULT_MISSING_ANALYSIS,
        };
        rule.apply_task(state)?;
        let reason = match self {
            Self::MissingReport { .. } => "false_done",
            _ => "task_result",
        };
        let attempt = current_attempt_mut(state, scope)?;
        request_stop(attempt, park_op_id, reason)
    }
}
