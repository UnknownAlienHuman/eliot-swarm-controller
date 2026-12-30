//! Process custody decisions remain separate from command and turn outcomes.

use crate::ErrorCode;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailedCustodyResolveRequest {
    pub id: String,
    pub agent: String,
    pub generation: i64,
    pub reason: String,
}

impl FailedCustodyResolveRequest {
    pub fn validate(&self) -> Result<()> {
        crate::ids::validate_mutation_id(&self.id)?;
        crate::parse_agent_id(&self.agent)?;
        if self.generation <= 0 || self.reason.trim().is_empty() || self.reason.len() > 512 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "custody resolution requires a generation and a reason of at most 512 bytes",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct FailedCustodyResolveResponse {
    pub id: String,
    pub agent: String,
    pub generation: i64,
    pub basis: String,
}
