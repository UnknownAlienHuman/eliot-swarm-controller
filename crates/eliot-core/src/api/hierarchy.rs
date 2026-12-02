//! Controller-launched hierarchy: fanout limits and tree selectors (L5.3 part 1).
//!
//! Limits gate launch, selector and re-parent admission; they never hide an Agent row that
//! already exists. A tree selector names the subtree of one Agent
//! (`tree:<agent-id>`, root first, then descendants in Agent-id order) and
//! is snapshotted to concrete members once at admission.

use crate::ErrorCode;
use crate::{Error, Result, parse_agent_id};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Default maximum depth of a controller-launched tree (root is depth 0).
pub const DEFAULT_MAX_DEPTH: i64 = 8;
/// Default maximum direct children of one Agent.
pub const DEFAULT_MAX_CHILDREN_PER_AGENT: i64 = 20;
/// Default maximum Agents in one tree.
pub const DEFAULT_MAX_TREE_AGENTS: i64 = 100;
/// Default maximum members of one selector expansion.
pub const DEFAULT_MAX_SELECTOR_TARGETS: i64 = 1000;

/// Owner-configured fanout bounds (`[daemon.limits]` config).
/// Deserialized directly from the config table: absent fields keep their
/// coordination-contract defaults, unknown fields are rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct HierarchyLimits {
    pub max_depth: i64,
    pub max_children_per_agent: i64,
    pub max_tree_agents: i64,
    pub max_selector_targets: i64,
}

impl Default for HierarchyLimits {
    fn default() -> Self {
        Self {
            max_depth: DEFAULT_MAX_DEPTH,
            max_children_per_agent: DEFAULT_MAX_CHILDREN_PER_AGENT,
            max_tree_agents: DEFAULT_MAX_TREE_AGENTS,
            max_selector_targets: DEFAULT_MAX_SELECTOR_TARGETS,
        }
    }
}

impl HierarchyLimits {
    pub fn validate(&self) -> Result<()> {
        if self.max_depth <= 0
            || self.max_children_per_agent <= 0
            || self.max_tree_agents <= 0
            || self.max_selector_targets <= 0
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "hierarchy limits must be positive integers",
            ));
        }
        Ok(())
    }
}

/// Parse a tree selector (`tree:<agent-id>`) to its root Agent number.
/// Well-formed non-tree selectors are `unsupported` future kinds; a malformed
/// tree selector is `invalid`.
pub fn parse_tree_selector(selector: &str) -> Result<i64> {
    if selector.is_empty() {
        return Err(Error::new(ErrorCode::Invalid, "selector must not be empty"));
    }
    match selector.strip_prefix("tree:") {
        Some(root) if !root.is_empty() => parse_agent_id(root).map_err(|_| {
            Error::new(
                ErrorCode::Invalid,
                "tree selector must name an Agent id after tree:",
            )
        }),
        Some(_) => Err(Error::new(
            ErrorCode::Invalid,
            "tree selector must name an Agent id after tree:",
        )),
        None => Err(Error::new(
            ErrorCode::Unsupported,
            format!("unsupported selector {selector}"),
        )),
    }
}

/// Deterministic derived id of one selector child, mirroring mail's
/// `<write-id>/<recipient-agent>` deliveries.
pub fn selector_child_id(parent_id: &str, agent_id: &str) -> String {
    format!("{parent_id}/{agent_id}")
}

/// Owner-only atomic hierarchy edit; exactly one source form is required.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReparentRequest {
    pub id: String,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub children_of: Option<String>,
    /// Generation of `agent`, or of the manager named by `children_of`.
    pub expected_generation: i64,
    pub parent: String,
    pub parent_generation: i64,
}

impl ReparentRequest {
    pub fn source(&self) -> Result<&str> {
        match (&self.agent, &self.children_of) {
            (Some(agent), None) | (None, Some(agent)) => Ok(agent),
            _ => Err(Error::new(
                ErrorCode::Invalid,
                "name exactly one of agent or children_of",
            )),
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "reparent id must be non-empty",
            ));
        }
        parse_agent_id(self.source()?)?;
        parse_agent_id(&self.parent)?;
        if self.expected_generation < 0 || self.parent_generation < 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "generations must be nonnegative",
            ));
        }
        Ok(())
    }
}

/// Every affected row, including descendants and terminal historical rows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReparentedAgent {
    pub agent: String,
    pub generation: i64,
    pub previous_parent: Option<String>,
    pub parent: Option<String>,
    pub root: String,
    pub depth: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReparentResponse {
    pub id: String,
    pub moved: Vec<ReparentedAgent>,
}
