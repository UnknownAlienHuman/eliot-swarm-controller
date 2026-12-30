//! One call to the Owner's local-model program (the `local` extension):
//! list its models, load one, unload one, or stop the server it started.
//! The daemon knows only these four verbs; the program owns the server.

use crate::{Error, ErrorCode, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalAction {
    Models,
    Load,
    Unload,
    Stop,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalRequest {
    pub action: LocalAction,
    /// Required for `load` and `unload`; ignored otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
}

impl LocalRequest {
    pub fn validate(&self) -> Result<()> {
        if matches!(self.action, LocalAction::Load | LocalAction::Unload) {
            match self.model.as_deref() {
                Some(model) if !model.is_empty() && model.len() <= 256 => {}
                _ => {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "local load and unload require a model id of 1..=256 bytes",
                    ));
                }
            }
        }
        Ok(())
    }
}

/// The program's own JSON answer, passed through unchanged.
#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalResponse {
    pub result: Value,
}
