//! Owner provider-hold reads and resets.

use super::{DEFAULT_LIMIT, MAX_LIMIT, mutations::nullable, reads::validate_identifier};
use crate::ErrorCode;
use crate::{Error, ProviderHold, Result, validate_retained_provider_scope};
use serde::{Deserialize, Serialize};

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderHoldsRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

impl ProviderHoldsRequest {
    pub fn effective_limit(&self) -> usize {
        self.limit.unwrap_or(DEFAULT_LIMIT)
    }

    pub fn validate(&self) -> Result<()> {
        if self
            .after
            .as_deref()
            .is_some_and(|scope| validate_retained_provider_scope(scope).is_err())
            || !(1..=MAX_LIMIT).contains(&self.effective_limit())
        {
            return Err(Error::new(ErrorCode::Invalid, "invalid provider hold page"));
        }
        Ok(())
    }

    pub fn validate_response(&self, response: &ProviderHoldsResponse) -> Result<()> {
        if response.holds.len() > self.effective_limit()
            || response.next.as_deref() != response.holds.last().map(|hold| hold.scope.as_str())
        {
            return Err(unproven());
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderHoldsResponse {
    pub holds: Vec<ProviderHold>,
    #[serde(deserialize_with = "nullable")]
    pub next: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderClearHoldRequest {
    pub id: String,
    pub scope: String,
}

impl ProviderClearHoldRequest {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.id, "invalid provider hold write id")?;
        validate_retained_provider_scope(&self.scope)?;
        Ok(())
    }

    pub fn validate_response(&self, response: &ProviderClearHoldResponse) -> Result<()> {
        if self.validate().is_err()
            || validate_retained_provider_scope(&response.scope).is_err()
            || response.id != self.id
            || response.scope != self.scope
        {
            return Err(unproven());
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderClearHoldResponse {
    pub id: String,
    pub scope: String,
    pub cleared: bool,
}

fn unproven() -> Error {
    Error::new(
        ErrorCode::Unknown,
        "provider response does not match its requested binding",
    )
}
