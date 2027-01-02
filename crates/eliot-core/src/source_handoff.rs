//! Native-family handoff wire data and pure acknowledgement/readback checks.
//! Store remains authoritative for the transaction and successor publication.

use crate::ErrorCode;
use crate::{Error, Result, SecretPolicy, parse_agent_id};
use serde::{Deserialize, Serialize};

/// An explicit uncovered interval committed with the ownership transfer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceHandoffGap {
    pub gap_id: String,
    pub reason: String,
    pub from: Option<String>,
    pub to: Option<String>,
}

/// `source` names the expected predecessor. Families are a semantic set; no
/// other arrays or opaque identifiers are normalized by this contract.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceHandoff {
    pub agent_id: String,
    pub generation: i64,
    pub source: String,
    pub families: Vec<String>,
    pub successor: String,
    pub mechanism: String,
    pub cursor: Option<String>,
    pub gap: Option<SourceHandoffGap>,
}

/// The committed transfer, not a receipt for native input or successor facts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceHandoffAck {
    pub agent_id: String,
    pub generation: i64,
    pub source: String,
    pub families: Vec<String>,
    pub successor: String,
    pub mechanism: String,
    pub cursor: Option<String>,
    pub gap_id: Option<String>,
    pub seq: i64,
}

impl SourceHandoff {
    /// Protect the handoff before recording the boundary.
    pub fn prepare(&mut self, policy: &SecretPolicy) -> Result<()> {
        let immutable_secret = [
            self.agent_id.as_str(),
            self.source.as_str(),
            self.successor.as_str(),
            self.mechanism.as_str(),
        ]
        .into_iter()
        .any(|value| policy.contains_sensitive_output(value))
            || self
                .families
                .iter()
                .any(|family| policy.contains_sensitive_output(family))
            || self
                .cursor
                .as_deref()
                .is_some_and(|cursor| policy.contains_sensitive_output(cursor))
            || self.gap.as_ref().is_some_and(|gap| {
                policy.contains_sensitive_output(&gap.gap_id)
                    || [&gap.from, &gap.to]
                        .into_iter()
                        .flatten()
                        .any(|cursor| policy.contains_sensitive_output(cursor))
            });
        // Check every immutable field before redacting even the mutable reason.
        if immutable_secret {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "source.handoff contains a credential in immutable metadata",
            ));
        }
        if let Some(gap) = self.gap.as_mut() {
            gap.reason = policy.redact_text(&gap.reason);
        }
        Ok(())
    }

    pub fn validate(&mut self) -> Result<i64> {
        self.families.sort_unstable();
        if self.generation < 0
            || self.source.trim().is_empty()
            || self.successor.trim().is_empty()
            || self.mechanism.trim().is_empty()
            || self.source == self.successor
            || self.cursor.is_some() == self.gap.is_some()
            || self
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.trim().is_empty())
            || self
                .gap
                .as_ref()
                .is_some_and(|gap| gap.gap_id.trim().is_empty() || gap.reason.trim().is_empty())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid native source handoff",
            ));
        }
        if self.families.is_empty() || self.families.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "handoff families must be nonempty and unique",
            ));
        }
        parse_agent_id(&self.agent_id)
    }
}
