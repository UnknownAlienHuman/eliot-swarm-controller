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
    /// Task facts carry text. Untyped explanations need Owner input. Never
    /// let submitted text name a controller-owned hold such as secret_scan.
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
    MissingChange,
    MissingReport,
    Report,
    ReportOwnerGate,
    Unavailable,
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
        if attempt.role != AttemptRole::Executor || attempt.status != AttemptStatus::Running {
            return Err(invalid_transition(
                "A result requires the running executor Attempt",
            ));
        }
        let rule = match self {
            Self::Change | Self::NoChange => RESULT_CHANGE,
            Self::Report => RESULT_REPORT_REVIEW,
            Self::ReportOwnerGate => RESULT_REPORT_GATE,
            Self::Unavailable => RESULT_UNAVAILABLE,
            Self::Blocked {
                blocker: TaskBlocker::Cant,
                repeated: true,
            } => RESULT_CANT_ANALYSIS,
            Self::Blocked { blocker, .. } => {
                state.held_reason = Some(blocker.reason().to_owned());
                RESULT_BLOCKED
            }
            Self::MissingChange | Self::MissingReport => {
                state.false_done = state.false_done.saturating_add(1);
                if state.false_done < 2 {
                    RESULT_MISSING
                } else {
                    RESULT_MISSING_ANALYSIS
                }
            }
        };
        rule.apply_task(state)?;
        if matches!(self, Self::Report | Self::ReportOwnerGate) {
            state.false_done = 0;
        }
        let reason = match self {
            Self::MissingChange | Self::MissingReport => "false_done",
            _ => "task_result",
        };
        let attempt = current_attempt_mut(state, scope)?;
        ATTEMPT_STOP.apply(&mut attempt.status)?;
        Ok(TaskExecutionIntent::Stop {
            scope: stop_scope(attempt, park_op_id.to_owned())?,
            reason: reason.to_owned(),
        })
    }
}
