//! Bounded, generation-owned artifact cleanup. Effects and path policy live in the daemon.
use crate::ErrorCode;
use crate::{Error, Result};
use serde::{Deserialize, Serialize};

/// A bundled file that older adapters installed under their private instance.
#[derive(Clone, Copy, Debug)]
pub struct RetiredInstanceFile {
    pub directories: &'static [&'static str],
    pub name: &'static str,
    pub sha256: &'static [&'static str],
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKind {
    Build,
    DataDir,
    Temp,
    RuntimeScratch,
    IntegrationScratch,
    ReaderScratch,
    Worktree,
    Branch,
    NativeSession,
    ProjectRegistration,
    Other,
}
impl ArtifactKind {
    /// Candidate priority band for cleanup display order: ordinary rows
    /// first, then worktrees, then branches and native sessions. The Store
    /// mirrors this order in SQL; keep the two in sync.
    pub fn cleanup_rank(&self) -> u8 {
        match self {
            ArtifactKind::Worktree => 1,
            ArtifactKind::Branch | ArtifactKind::NativeSession => 2,
            _ => 0,
        }
    }
}

pub const MAX_CLEANUP_ITEMS: usize = 64;
pub const SWARM_RETIRED_OPENCODE_STORE_PURPOSE: &str = "Swarm retired OpenCode store";

pub const SWARM_STAND_ARTIFACT_PURPOSE: &str = "Swarm private stand";
pub const SWARM_CARGO_TARGET_ARTIFACT_PURPOSE: &str = "Swarm regenerable Cargo target";
pub const MAX_ARTIFACT_TTL_MS: i64 = 30 * 24 * 60 * 60 * 1000;
pub const DEFAULT_STAND_TTL_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactRegisterRequest {
    pub id: String,
    pub path: String,
    pub kind: ArtifactKind,
    pub purpose: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
}
impl ArtifactRegisterRequest {
    pub fn validate(&self) -> Result<()> {
        cleanup_id(&self.id)?;
        if self.path.is_empty()
            || self.path.len() > 4096
            || self.path.contains('\0')
            || self.purpose.trim().is_empty()
            || self.purpose.len() > 512
            || self.expires_at.is_some_and(|ts| ts <= 0)
            || matches!(
                self.kind,
                ArtifactKind::Branch
                    | ArtifactKind::RuntimeScratch
                    | ArtifactKind::IntegrationScratch
                    | ArtifactKind::ReaderScratch
                    | ArtifactKind::NativeSession
                    | ArtifactKind::Worktree
                    | ArtifactKind::ProjectRegistration
            )
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid artifact path, kind, purpose or expiry",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactReconcileRequest {
    pub id: String,
    pub artifact: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_custody: Option<String>,
}

impl ArtifactReconcileRequest {
    pub fn validate(&self) -> Result<()> {
        cleanup_id(&self.id)?;
        cleanup_id(&self.artifact)?;
        if self.release_custody.as_ref().is_some_and(|reason| {
            reason.trim().is_empty() || reason.len() > 512 || reason.chars().any(char::is_control)
        }) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid Owner custody release reason",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactReconciliation {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_reason: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactView {
    pub id: String,
    pub agent: String,
    pub generation: i64,
    pub project: String,
    pub tree: Vec<String>,
    pub path: String,
    pub kind: ArtifactKind,
    pub purpose: String,
    pub identity: String,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciliation: Option<ArtifactReconciliation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git: Option<CleanupGitBinding>,
}

impl ArtifactView {
    pub fn workspace_native_session(&self) -> bool {
        self.kind == ArtifactKind::NativeSession
            && super::HarnessCapabilities::of(&self.purpose).native_archive
                == Some(super::harness::NativeArchiveBinding::Workspace)
    }

    /// Directory classes discovered under an exact generation's owned root.
    pub fn is_owned_cleanup_child(&self) -> bool {
        (self.kind == ArtifactKind::Build && self.purpose == SWARM_CARGO_TARGET_ARTIFACT_PURPOSE)
            || (self.kind == ArtifactKind::DataDir && self.purpose == SWARM_STAND_ARTIFACT_PURPOSE)
    }

    pub fn cleanup_byte_class(&self) -> &'static str {
        match self.kind {
            ArtifactKind::Build => "build_targets",
            ArtifactKind::Worktree => "worktrees",
            ArtifactKind::DataDir if self.purpose == SWARM_STAND_ARTIFACT_PURPOSE => "qa_stands",
            ArtifactKind::DataDir => "data_dirs",
            ArtifactKind::Temp => "temp",
            ArtifactKind::Other if self.purpose == "Swarm chat directory" => "chats",
            _ => "other",
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupGitBinding {
    pub repo: String,
    pub common: String,
    pub branch: String,
    pub worktree: String,
    pub admin: String,
    pub admin_identity: String,
    /// Exact branch tip classified for a safe worktree plan item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planned_tip: Option<String>,
}

#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum CleanupScope {
    #[default]
    Default,
    SelfTree,
    Project,
    All,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupPlanRequest {
    #[serde(default)]
    pub scope: CleanupScope,
    #[serde(default)]
    pub project: Option<String>,
    /// Unix epoch milliseconds, exclusive creation cutoff.
    #[serde(default)]
    pub older_than: Option<i64>,
    /// Refresh legacy ownership before the first page; Owner and preview only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub refresh_inventory: bool,
    /// Owner-only custody and cache measurements for stopped managed worktrees.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stopped_worktree_holds: bool,
    /// Owner-only exclusive cutoff in Unix milliseconds for stopped worktree retirement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_older_than: Option<i64>,
    /// Owner nomination of a retired OpenCode store by its archived Agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retire_native_store: Option<String>,
    /// Opt in to cache preview with the advertising daemon's instance identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_cache_boot: Option<String>,
    /// Opaque continuation token from a previous `cleanup.plan` response.
    /// It encodes the displayed-artifact cursor, bounded inventory cursor,
    /// consumed registration offsets and pinned snapshots. New tokens bind
    /// the caller and filters; older JSON-text tokens and continuation
    /// objects remain accepted on input.
    #[serde(default, deserialize_with = "deserialize_cleanup_continuation")]
    #[schemars(
        description = "Opaque cleanup continuation string. Legacy JSON text or a continuation object is accepted on input."
    )]
    #[schemars(with = "Option<CleanupContinuationInputSchema>")]
    pub continuation: Option<String>,
}
impl CleanupPlanRequest {
    pub fn validate(&self) -> Result<()> {
        if self.refresh_inventory
            && (self.scope == CleanupScope::SelfTree
                || self.stopped_worktree_holds
                || self.stopped_older_than.is_some()
                || self.retire_native_store.is_some()
                || self.worktree_cache_boot.is_some())
        {
            return Err(Error::invalid_field(
                "refresh_inventory",
                "ordinary all or project preview",
            ));
        }
        if let Some(agent) = &self.retire_native_store {
            crate::parse_agent_id(agent)?;
            if self.scope != CleanupScope::All
                || self.continuation.is_some()
                || self.older_than.is_some()
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "native store retirement requires an unfiltered all-scope plan",
                ));
            }
        }
        if self.stopped_older_than.is_some_and(|cutoff| cutoff < 0)
            || (self.stopped_older_than.is_some() && self.stopped_worktree_holds)
        {
            return Err(Error::invalid_field(
                "stopped_older_than",
                "exclusive stop-time cutoff",
            ));
        }
        if (self.stopped_worktree_holds || self.stopped_older_than.is_some())
            && (self.scope == CleanupScope::SelfTree
                || self.older_than.is_some()
                || self.retire_native_store.is_some()
                || self.worktree_cache_boot.is_some())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "stopped worktree plans require all or project scope without other cleanup filters",
            ));
        }
        if self.older_than.is_some_and(|v| v < 0)
            || self
                .worktree_cache_boot
                .as_ref()
                .is_some_and(|id| id.is_empty() || id.len() > 256)
            || (self.scope == CleanupScope::Project
                && self
                    .project
                    .as_ref()
                    .is_none_or(|p| p.is_empty() || p.len() > 4096))
            || (self.scope != CleanupScope::Project && self.project.is_some())
            || self
                .continuation
                .as_deref()
                .is_some_and(|token| PlanContinuation::decode(token).is_err())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "cleanup scope, cutoff or continuation is invalid",
            ));
        }
        Ok(())
    }
}

/// Keyset position within the pinned artifact ledger. Age-filtered listings
/// seek by creation time and sequence within each rank.
#[derive(schemars::JsonSchema, Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupInventoryKey {
    pub rank: u8,
    pub seq: Option<i64>,
    pub created_at: Option<i64>,
}

/// Inventory issue indicating that a fresh listing may include more artifacts.
pub const CLEANUP_DISCOVERY_PENDING: &str = "cleanup.plan.discovery_pending";

/// Explicit paging state for one `cleanup.plan` listing, serialized as an
/// opaque token in the plan response and echoed back in the next request.
/// The artifact cursor records the last displayed row for legacy callers.
/// The rank/sequence cursor advances through the ledger. The pinned ledger
/// snapshot excludes later registrations, while project offsets skip rows
/// whose ids are minted fresh on every plan.
#[derive(schemars::JsonSchema, Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanContinuation {
    /// Artifact id of the last shown candidate, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_after: Option<String>,
    /// Project registrations already emitted, in deterministic project order.
    #[serde(default)]
    pub safe_skipped: usize,
    #[serde(default)]
    pub kept_skipped: usize,
    /// Settings revision the registration offsets were computed against.
    /// A mismatch restarts the whole listing: offsets into a changed
    /// project set are meaningless.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub regs_revision: Option<String>,
    /// Ledger insertion bound the pages are pinned to. New registrations
    /// land past it and surface on a fresh listing, never inside a page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_seq: Option<i64>,
    /// Ordered project ids behind the registration offsets, split by the
    /// verdict band the router emitted. A page whose traversal reclassifies
    /// any project (a checkout appearing or disappearing moves it between
    /// kept and safe without changing the settings revision) is stale: the
    /// positional offsets would skip or repeat a registration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub safe_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kept_ids: Option<Vec<String>>,
    /// Agent-list position for backfill or stopped worktree diagnostics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backfill_after: Option<String>,
    /// Last completed owned-root sequence. Zero without a root cursor marks
    /// completion before the ordinary Agent backfill freezes the inventory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned_backfill_after: Option<i64>,
    /// Daemon-local cursor for an incomplete scan of the next owned root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned_root_scan: Option<String>,
    /// Daemon-local cursor for the rebuildable worktree cache inventory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_cache_scan: Option<String>,
    /// Enhanced cursor lifetime. Legacy continuations omit both cache fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_cache_boot: Option<String>,
    /// Rank and ledger sequence reached by the bounded Store inventory scan.
    /// This advances through empty/filtered pages without changing the
    /// displayed-artifact cursor above.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inventory_rank: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inventory_seq_after: Option<i64>,
    /// Version two cursor. It remains usable after the boundary row is pruned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inventory_key: Option<CleanupInventoryKey>,
    /// Binds new continuations to the caller and stable request filters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_binding: Option<String>,
}

#[derive(schemars::JsonSchema)]
#[schemars(untagged)]
#[doc(hidden)]
pub enum CleanupContinuationInputSchema {
    Token(String),
    State(Box<PlanContinuation>),
}

impl PlanContinuation {
    pub fn encode(&self) -> Result<String> {
        self.validate_fields()?;
        let payload = serde_json::to_vec(self).map_err(|_| {
            Error::new(ErrorCode::Internal, "cleanup continuation could not encode")
        })?;
        let mut token = String::with_capacity(3 + payload.len() * 2);
        token.push_str(if self.inventory_key.is_some() {
            "c2_"
        } else {
            "c1_"
        });
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for byte in payload {
            token.push(HEX[(byte >> 4) as usize] as char);
            token.push(HEX[(byte & 0x0f) as usize] as char);
        }
        Ok(token)
    }
    pub fn decode(text: &str) -> Result<Self> {
        let parsed = if let Some(encoded) = text
            .strip_prefix("c1_")
            .or_else(|| text.strip_prefix("c2_"))
        {
            let (pairs, trailing) = encoded.as_bytes().as_chunks::<2>();
            if pairs.is_empty() || !trailing.is_empty() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "cleanup continuation is invalid",
                ));
            }
            let mut payload = Vec::with_capacity(pairs.len());
            for &[high, low] in pairs {
                let high = cleanup_hex_value(high).ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "cleanup continuation is invalid")
                })?;
                let low = cleanup_hex_value(low).ok_or_else(|| {
                    Error::new(ErrorCode::Invalid, "cleanup continuation is invalid")
                })?;
                payload.push((high << 4) | low);
            }
            let parsed: PlanContinuation = serde_json::from_slice(&payload)
                .map_err(|_| Error::new(ErrorCode::Invalid, "cleanup continuation is invalid"))?;
            if parsed.encode()?.as_str() != text {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "cleanup continuation is invalid",
                ));
            }
            parsed
        } else {
            // Older releases emitted the continuation state as JSON text.
            // Some shells copied the JSON string quotes from the enclosing
            // response as well, so accept that representation too.
            serde_json::from_str::<PlanContinuation>(text)
                .or_else(|_| {
                    serde_json::from_str::<String>(text)
                        .and_then(|unquoted| serde_json::from_str::<PlanContinuation>(&unquoted))
                })
                .map_err(|_| Error::new(ErrorCode::Invalid, "cleanup continuation is invalid"))?
        };
        parsed.validate_fields()?;
        Ok(parsed)
    }

    fn validate_fields(&self) -> Result<()> {
        if self
            .artifact_after
            .as_deref()
            .is_some_and(|id| cleanup_id(id).is_err())
            || self
                .backfill_after
                .as_deref()
                .is_some_and(|id| crate::parse_agent_id(id).is_err())
            || self.snapshot_seq.is_some_and(|seq| seq < 0)
            || self.owned_backfill_after.is_some_and(|seq| seq < 0)
            || self.worktree_cache_scan.is_some() != self.worktree_cache_boot.is_some()
            || self
                .worktree_cache_boot
                .as_ref()
                .is_some_and(|id| id.is_empty() || id.len() > 256)
            || self.worktree_cache_scan.as_deref().is_some_and(|id| {
                id != "done" && (cleanup_id(id).is_err() || self.request_binding.is_none())
            })
            || self.owned_root_scan.as_deref().is_some_and(|id| {
                cleanup_id(id).is_err()
                    || self.owned_backfill_after.is_none()
                    || self.snapshot_seq.is_some()
                    || self.request_binding.is_none()
            })
            || self.inventory_rank.is_some_and(|rank| rank > 3)
            || (self.inventory_rank.is_none() && self.inventory_seq_after.is_some())
            || self.inventory_seq_after.is_some_and(|seq| seq <= 0)
            || (self.inventory_rank == Some(3) && self.inventory_seq_after.is_some())
            || self.inventory_key.is_some_and(|key| {
                key.rank > 3
                    || key.seq.is_some_and(|seq| seq <= 0 || key.rank == 3)
                    || (key.seq.is_none() && key.created_at.is_some())
                    || self.snapshot_seq.is_none()
                    || self.request_binding.is_none()
                    || self.artifact_after.is_some()
                    || self.inventory_rank.is_some()
            })
            || (self.snapshot_seq.is_none()
                && (self.inventory_rank.is_some() || self.inventory_seq_after.is_some()))
            || self.request_binding.as_deref().is_some_and(|binding| {
                binding.len() != 64
                    || binding
                        .bytes()
                        .any(|byte| cleanup_hex_value(byte).is_none())
            })
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "cleanup continuation is invalid",
            ));
        }
        Ok(())
    }
}

fn cleanup_hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

fn deserialize_cleanup_continuation<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    let token = match value {
        None => return Ok(None),
        Some(serde_json::Value::String(text)) => PlanContinuation::decode(&text)
            .and_then(|state| state.encode())
            .map_err(serde::de::Error::custom)?,
        Some(value @ serde_json::Value::Object(_)) => {
            let state: PlanContinuation =
                serde_json::from_value(value).map_err(serde::de::Error::custom)?;
            state.encode().map_err(serde::de::Error::custom)?
        }
        Some(_) => return Err(serde::de::Error::custom("invalid cleanup continuation")),
    };
    Ok(Some(token))
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupCandidate {
    pub artifact: ArtifactView,
    /// Proof binding for selected Owner retirement. A legacy reader sees no
    /// ordinary planned tip and cannot dispatch removal from this candidate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_retirement: Option<StoppedWorktreeRetirement>,
    /// Exact collateral subjects. None grants no recursive deletion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_cascade: Option<Vec<CleanupNativeChild>>,
    pub bytes: Option<u64>,
    pub verdict: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanupNativeChild {
    pub agent: String,
    pub generation: i64,
    pub native_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<ArtifactView>,
}

impl CleanupNativeChild {
    pub fn already_removed(&self) -> bool {
        self.artifact
            .as_ref()
            .is_some_and(|artifact| artifact.state == "removed")
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct StoppedWorktreeRetirement {
    pub generation: i64,
    pub tip: String,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupInventoryIssue {
    pub agent: String,
    pub generation: i64,
    pub path: Option<String>,
    pub reason: String,
    pub detail: String,
}

/// An automatically reclaimed cache, independent of whole-worktree removal.
#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupWorktreeCache {
    pub owner: crate::ExecutionScope,
    pub worktree: String,
    pub path: String,
    pub bytes: Option<u64>,
}

/// Advisory cache measurement for a held checkout. The plan cannot apply it.
#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupHeldWorktree {
    pub agent: String,
    pub generation: i64,
    pub worktree: String,
    pub reason: String,
    /// Measured bytes of verified, rebuildable caches in the checkout.
    pub measured_cache_bytes: Option<u64>,
    /// False if the number is a partial measurement or no measurement was possible.
    pub cache_measurement_complete: bool,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupPlan {
    pub plan_id: String,
    pub created_at: i64,
    pub items: Vec<CleanupCandidate>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub worktree_caches: Vec<CleanupWorktreeCache>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held_worktrees: Vec<CleanupHeldWorktree>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inventory_issues: Vec<CleanupInventoryIssue>,
    pub truncated: bool,
    /// Opaque token for the next page, absent when the listing is complete.
    /// Echo it as `continuation` to continue in final candidate order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupApplyRequest {
    pub id: String,
    pub plan_id: String,
    /// Delete an already-removed branch from its upstream remote as well.
    /// Owner-only and never automatic: managers and Agents always apply
    /// local-only deletions.
    #[serde(default)]
    pub delete_remote: bool,
    /// Apply only these safe candidates of the plan (artifact ids). The other
    /// safe candidates settle `skipped(not_selected)` with no attempt fence, so
    /// a later plan can offer them again. Omitted applies every safe candidate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 64))]
    pub artifacts: Option<Vec<String>>,
}
impl CleanupApplyRequest {
    pub fn validate(&self) -> Result<()> {
        cleanup_id(&self.id)?;
        cleanup_id(&self.plan_id)?;
        if let Some(artifacts) = &self.artifacts {
            let mut seen = std::collections::BTreeSet::new();
            if artifacts.len() > MAX_CLEANUP_ITEMS
                || artifacts.iter().any(|id| !seen.insert(id.as_str()))
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "cleanup artifact selection must be unique and at most 64 ids",
                ));
            }
            for id in artifacts {
                cleanup_id(id)?;
            }
        }
        Ok(())
    }

    /// Whether this apply attempts `artifact` (a safe candidate's id).
    pub fn selects(&self, artifact: &str) -> bool {
        self.artifacts
            .as_ref()
            .is_none_or(|selected| selected.iter().any(|id| id == artifact))
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupItemOutcome {
    pub artifact_id: String,
    pub outcome: String,
    pub reason: Option<String>,
    /// Original recursive effect, including children with no ledger row.
    /// Absence on a legacy receipt grants no recovery authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_cascade: Option<Vec<CleanupNativeChild>>,
    /// Proved native references, including the workspace root when absent.
    /// missing IDs are not successful (they stay unknown on a partial effect).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub native_effects: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub bytes_reclaimed: u64,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupApplyResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<CleanupJobState>,
    pub plan_id: String,
    pub items: Vec<CleanupItemOutcome>,
    pub bytes_reclaimed: u64,
}

#[derive(schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CleanupJobState {
    Running,
    Completed,
    Failed,
    Interrupted,
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupApplyAllRequest {
    pub id: String,
    #[serde(default)]
    pub scope: CleanupScope,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub older_than: Option<i64>,
}

impl CleanupApplyAllRequest {
    pub fn validate(&self) -> Result<()> {
        cleanup_id(&self.id)?;
        if self.scope == CleanupScope::SelfTree {
            return Err(Error::new(
                ErrorCode::Invalid,
                "bulk cleanup requires project or all scope",
            ));
        }
        self.plan_request().validate()
    }

    pub fn plan_request(&self) -> CleanupPlanRequest {
        CleanupPlanRequest {
            scope: self.scope,
            project: self.project.clone(),
            older_than: self.older_than,
            refresh_inventory: false,
            stopped_worktree_holds: false,
            stopped_older_than: None,
            retire_native_store: None,
            worktree_cache_boot: None,
            continuation: None,
        }
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupStatusRequest {
    pub id: String,
}

impl CleanupStatusRequest {
    pub fn validate(&self) -> Result<()> {
        cleanup_id(&self.id)
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, Serialize, Deserialize)]
pub struct CleanupTally {
    pub pages: u64,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub page_errors: std::collections::BTreeMap<String, u64>,
    pub inventory_issues: u64,
    pub applied: u64,
    pub skipped: std::collections::BTreeMap<String, u64>,
    pub failed: u64,
    pub unknown: u64,
    pub pending: u64,
    pub bytes_reclaimed: u64,
}

impl CleanupTally {
    pub fn count(&mut self, apply: &CleanupApplyResponse, running: bool) {
        for item in &apply.items {
            match item.outcome.as_str() {
                "removed" => self.applied += 1,
                "skipped" => {
                    *self
                        .skipped
                        .entry(item.reason.clone().unwrap_or_default())
                        .or_default() += 1;
                }
                "failed" => self.failed += 1,
                "unknown" if running && item.reason.as_deref() == Some("attempt_reserved") => {
                    self.pending += 1;
                }
                _ => self.unknown += 1,
            }
        }
        self.bytes_reclaimed += apply.bytes_reclaimed;
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, Serialize, Deserialize)]
pub struct CleanupJobStatus {
    pub id: String,
    pub state: CleanupJobState,
    pub tally: CleanupTally,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apply: Option<CleanupApplyResponse>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_apply_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

fn cleanup_id(id: &str) -> Result<()> {
    if !crate::ids::is_canonical_ulid(id) {
        return Err(Error::new(ErrorCode::Invalid, "cleanup id must be a ULID"));
    }
    Ok(())
}
