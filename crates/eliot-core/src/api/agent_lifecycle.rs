//! Owner-only durable Agent tree presentation and record removal.
use crate::ErrorCode;
use crate::{Error, Result, parse_agent_id};
pub(crate) fn validate_ulid(id: &str) -> Result<()> {
    if id.len() == 26
        && id
            .bytes()
            .all(|b| b"0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(&b))
    {
        Ok(())
    } else {
        Err(Error::new(ErrorCode::Invalid, "id must be a ULID"))
    }
}
use serde::{Deserialize, Serialize};

#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ArchivedFilter {
    #[default]
    Exclude,
    Only,
    Include,
}

/// Explicit `agent.list` order: `id` is the stable Agent-ID order every
/// existing caller reads, `recent` is newest activity first (`updated_at`
/// descending, then ID descending) for human surfaces.
#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum AgentListOrder {
    #[default]
    Id,
    Recent,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentArchiveRequest {
    pub id: String,
    pub agent: String,
    pub archived: bool,
}
impl AgentArchiveRequest {
    pub fn validate(&self) -> Result<()> {
        validate_ulid(&self.id)?;
        parse_agent_id(&self.agent)?;
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentDeleteRequest {
    pub id: String,
    pub agent: String,
    /// Explicitly include permanent native effects on the frozen spawned
    /// subtree, which may be broader than the observed Swarm registrations.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub native_subtree: bool,
    /// The producer generation reviewed by the Owner when approving that scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_subtree_generation: Option<i64>,
}
impl AgentDeleteRequest {
    pub fn validate(&self) -> Result<()> {
        validate_ulid(&self.id)?;
        parse_agent_id(&self.agent)?;
        if self.native_subtree != self.native_subtree_generation.is_some()
            || self
                .native_subtree_generation
                .is_some_and(|generation| generation <= 0)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "native subtree authorization requires the reviewed Agent generation",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct AgentTreeResponse {
    pub affected: usize,
    pub agent: String,
    pub archived: Option<bool>,
    pub deleted: bool,
}
