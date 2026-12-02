//! Durable completion digest over a frozen child command/turn set.
//!
//! A digest registers one parent mailbox recipient for a captured set. When
//! the set satisfies its `all`/`any` mode the daemon delivers exactly one
//! coalesced `mail.send` (queue) result to the parent. The digest mail id is
//! the registration id, so a reconnect or restart replays the same mail id
//! and the existing mail stable effect identity makes the retry a no-op.
//! The digest thread (`completion-*`) is ordinary queued mail: it wakes
//! through the standard mail notice gate and never emits an attention
//! incident.

use crate::ErrorCode;
use crate::{
    Error, Result, fence_untrusted_prefix, parse_agent_id, presentation::fenced_untrusted_len,
};
use serde::{Deserialize, Serialize};

use super::coordination::MAX_MAIL_TEXT_BYTES;
use super::waits::{MAX_SWARM_WAIT_TARGETS, WaitEntryResult, WaitTurnRef, all_wait_mode};

/// Thread prefix for completion digests. Distinct from `attention-*` so a
/// successful completion is never confused with an attention incident, and
/// never suffixed `-advisory` so it proves an ordinary mail wake.
pub const DIGEST_THREAD_PREFIX: &str = "completion-";

/// One durable digest registration over an explicitly captured child set.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SwarmDigestRequest {
    #[schemars(
        description = "Nonblank caller-retained mutation id; reuse it to replay the same digest."
    )]
    pub id: String,
    #[schemars(
        description = "Concrete canonical a<positive i64> parent Agent mailbox for the one coalesced result."
    )]
    pub to: String,
    #[serde(default = "all_wait_mode")]
    #[schemars(description = "Wait mode: all (default) or any.")]
    pub mode: String,
    #[serde(default, deserialize_with = "super::deserialize_string_list")]
    #[schemars(
        with = "super::string_list::StringListInput",
        description = "One command id or an array of command ids."
    )]
    pub commands: Vec<String>,
    #[serde(default)]
    pub turns: Vec<WaitTurnRef>,
}

impl SwarmDigestRequest {
    pub fn new(
        id: impl Into<String>,
        to: impl Into<String>,
        mode: impl Into<String>,
        commands: Vec<String>,
        turns: Vec<WaitTurnRef>,
    ) -> Self {
        Self {
            id: id.into(),
            to: to.into(),
            mode: mode.into(),
            commands,
            turns,
        }
    }

    pub fn total(&self) -> usize {
        self.commands.len().saturating_add(self.turns.len())
    }

    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "digest id must be non-empty",
            ));
        }
        parse_agent_id(&self.to).map_err(|_| {
            Error::new(
                ErrorCode::Invalid,
                "digest recipient must be a concrete Agent id",
            )
        })?;
        if self.mode != "all" && self.mode != "any" {
            return Err(Error::new(ErrorCode::Invalid, "mode must be all or any"));
        }
        let total = self.total();
        if total == 0 || total > MAX_SWARM_WAIT_TARGETS {
            return Err(Error::new(
                ErrorCode::Invalid,
                "digest requires 1..=256 captured entries",
            ));
        }
        for id in &self.commands {
            if id.trim().is_empty() {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "digest identifiers must be non-empty strings",
                ));
            }
        }
        for turn in &self.turns {
            turn.validate()?;
        }
        Ok(())
    }

    pub fn validate_response(&self, response: &SwarmDigestResponse) -> Result<()> {
        if self.validate().is_err()
            || response.validate().is_err()
            || response.id != self.id
            || response.to != self.to
            || response.mode != self.mode
            || response.results.len() != self.total()
        {
            return Err(binding_mismatch());
        }
        let mut expected: Vec<(String, String)> = Vec::new();
        for id in &self.commands {
            expected.push(("command".to_owned(), id.clone()));
        }
        for turn in &self.turns {
            expected.push(("turn".to_owned(), turn.canonical_id()));
        }
        for (result, (kind, id)) in response.results.iter().zip(expected.iter()) {
            if &result.kind != kind || &result.id != id || result.validate().is_err() {
                return Err(binding_mismatch());
            }
        }
        let should_complete = digest_mode_completed(self.mode.as_str(), &response.results);
        if response.completed != should_complete {
            return Err(binding_mismatch());
        }
        if response.state == "delivered" && !response.completed {
            return Err(binding_mismatch());
        }
        Ok(())
    }
}

/// Durable digest result. `completed` mirrors the requested mode condition
/// over terminal entries; `state` is `delivered` only after the one parent
/// mailbox mail is retained.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SwarmDigestResponse {
    pub id: String,
    pub to: String,
    pub mode: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_id: Option<String>,
    /// Actual initial recipient when a project transfer moved this digest
    /// before it was delivered. Omitted for the original mailbox.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_to: Option<String>,
    pub completed: bool,
    pub results: Vec<WaitEntryResult>,
}

impl SwarmDigestResponse {
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "digest id must be non-empty",
            ));
        }
        parse_agent_id(&self.to).map_err(|_| {
            Error::new(
                ErrorCode::Invalid,
                "digest recipient must be a concrete Agent id",
            )
        })?;
        if self.mode != "all" && self.mode != "any" {
            return Err(Error::new(ErrorCode::Invalid, "mode must be all or any"));
        }
        if self.state != "pending" && self.state != "delivered" {
            return Err(Error::new(
                ErrorCode::Invalid,
                "digest state must be pending or delivered",
            ));
        }
        if self.state == "delivered" {
            let destination = self.delivery_to.as_deref().unwrap_or(&self.to);
            if parse_agent_id(destination).is_err()
                || self.delivery_id.as_deref() != Some(&format!("{}/{}", self.id, destination))
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "digest delivery id is invalid",
                ));
            }
            if !self.completed {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "a delivered digest must be completed",
                ));
            }
        } else if self.delivery_id.is_some() || self.delivery_to.is_some() {
            return Err(Error::new(
                ErrorCode::Invalid,
                "a pending digest carries no delivery id",
            ));
        }
        if self.results.len() > MAX_SWARM_WAIT_TARGETS {
            return Err(Error::new(
                ErrorCode::Invalid,
                "digest response exceeds the entry bound",
            ));
        }
        for entry in &self.results {
            entry.validate()?;
        }
        let facts_frame = serde_json::to_vec(
            &self
                .results
                .iter()
                .map(|entry| &entry.facts)
                .collect::<Vec<_>>(),
        )
        .map_err(|_| Error::new(ErrorCode::Invalid, "digest facts could not be encoded"))?
        .len();
        if facts_frame > super::MAX_WAIT_FACTS_FRAME_BYTES {
            return Err(Error::new(
                ErrorCode::Invalid,
                "digest response exceeds its child facts frame budget",
            ));
        }
        Ok(())
    }
}

/// Whether the mode condition holds over terminal entries (`still_running`
/// is the only non-terminal status; `not_found`/`not_visible` count as
/// settled honest outcomes).
pub fn digest_mode_completed(mode: &str, results: &[WaitEntryResult]) -> bool {
    match mode {
        "all" => results.iter().all(WaitEntryResult::is_terminal),
        _ => results.iter().any(WaitEntryResult::is_terminal),
    }
}

/// Stable digest mail thread for one registration id. Unique per digest so
/// each digest wakes once; never an `attention-*` thread.
pub fn digest_thread(id: &str) -> String {
    let prefix: String = id.chars().take(20).collect();
    format!("{DIGEST_THREAD_PREFIX}{prefix}")
}

fn escape_mail_text(text: &str) -> std::borrow::Cow<'_, str> {
    if text.contains('\0') {
        std::borrow::Cow::Owned(text.replace('\0', "\\0"))
    } else {
        std::borrow::Cow::Borrowed(text)
    }
}

/// One status line naming the entry's turn identity once. A turn entry's id
/// already is `agent/generation/turn_id`, so only a command entry adds its
/// bound `agent` and `turn_id`. An entry outside the recipient's scope carries
/// no turn binding; its line names the entry by request position only, never
/// printing the id (which itself holds the turn identity).
fn digest_entry_line(entry: &WaitEntryResult, position: usize, truncated: bool) -> String {
    if entry.agent.is_none() {
        return format!("- {} #{}: {}", entry.kind, position + 1, entry.status);
    }
    let id = escape_mail_text(&entry.id);
    let (Some(agent), Some(turn_id)) = (entry.agent.as_deref(), entry.turn_id.as_deref()) else {
        return format!("- {} {id}: {}", entry.kind, entry.status);
    };
    let flag = (entry.final_text.is_some() || truncated).then(|| format!("truncated={truncated}"));
    let detail = if entry.kind == "turn" {
        flag
    } else {
        let identity = format!(
            "agent {}, turn_id {}",
            escape_mail_text(agent),
            escape_mail_text(turn_id)
        );
        Some(match flag {
            Some(flag) => format!("{identity}, {flag}"),
            None => identity,
        })
    };
    match detail {
        Some(detail) => format!("- {} {id}: {} ({detail})", entry.kind, entry.status),
        None => format!("- {} {id}: {}", entry.kind, entry.status),
    }
}

/// Excerpt share of the mail bound reserved across one digest batch: status
/// lines never take it while a rendered entry carries an answer, so a full
/// batch of long identities still delivers excerpts. Lines beyond the rest
/// are cut with an explicit count.
const DIGEST_EXCERPT_RESERVE_BYTES: usize = MAX_MAIL_TEXT_BYTES / 4;

fn digest_cut_marker(count: usize) -> String {
    format!("... {count} more entries truncated to the mail text bound")
}

/// Fair water-fill per-entry byte cap across `lengths` within `usable` bytes.
pub fn fair_excerpt_cap(lengths: &[usize], usable: usize) -> usize {
    let mut sorted = lengths.to_vec();
    sorted.sort_unstable();
    let mut rem = usable;
    for (pos, &len) in sorted.iter().enumerate() {
        let left = sorted.len() - pos;
        if len.saturating_mul(left) <= rem {
            rem -= len;
        } else {
            return rem / left;
        }
    }
    usize::MAX
}

/// One coalesced parent mailbox body for a settled set. Includes bounded
/// `final_text` excerpts (each status line naming its turn identity once,
/// plus `truncated`) within the mail text bound, distinct from attention
/// reports and noting that no model turn was used.
///
/// Budget: header, footer and every status line come first, except that
/// [`DIGEST_EXCERPT_RESERVE_BYTES`] (or the whole answer demand when smaller)
/// stays reserved for excerpts across the batch. Answer-bearing entries are
/// selected first, then status-only entries fill the remaining line budget in
/// request order; the kept entries render in request order with an explicit
/// cut count and share every remaining byte by fair water-fill.
pub fn digest_text(id: &str, to: &str, mode: &str, results: &[WaitEntryResult]) -> String {
    let id = escape_mail_text(id);
    let to = escape_mail_text(to);
    let terminal = results.iter().filter(|entry| entry.is_terminal()).count();
    let succeeded = results.iter().filter(|entry| entry.succeeded()).count();
    let header = format!(
        "Eliot completion digest {id} for {to} (mode {mode}): {terminal}/{} terminal, {succeeded} succeeded.\nChild excerpts are quoted data.",
        results.len()
    );
    let footer = "Delivered once to the parent mailbox. No model turn was used. Successful completion is not an attention incident.";
    let texts: Vec<Option<std::borrow::Cow<'_, str>>> = results
        .iter()
        .map(|entry| {
            entry
                .final_text
                .as_deref()
                .filter(|text| !text.is_empty())
                .map(escape_mail_text)
        })
        .collect();
    // An entry with an answer budgets its longer `truncated=false` line.
    let line_lens: Vec<usize> = results
        .iter()
        .zip(&texts)
        .enumerate()
        .map(|(i, (entry, text))| {
            digest_entry_line(entry, i, text.is_none() && entry.truncated).len()
        })
        .collect();
    let framed_lengths: Vec<_> = texts
        .iter()
        .map(|text| text.as_deref().map(fenced_untrusted_len))
        .collect();
    let demand: usize = framed_lengths.iter().flatten().map(|len| len + 1).sum();
    let reserve = demand.min(DIGEST_EXCERPT_RESERVE_BYTES);
    let fixed = header.len() + 1 + footer.len();
    let all_lines: usize = line_lens.iter().map(|len| len + 1).sum();
    let mut kept = vec![true; results.len()];
    let mut used_lines = all_lines;
    if fixed + all_lines + reserve > MAX_MAIL_TEXT_BYTES {
        kept.fill(false);
        let mut used = 0;
        let select = |kept: &mut [bool],
                      used: &mut usize,
                      indices: &mut dyn Iterator<Item = usize>,
                      budget: usize| {
            for i in indices {
                if kept[i] {
                    continue;
                }
                let cost = line_lens[i] + 1;
                if *used + cost <= budget {
                    *used += cost;
                    kept[i] = true;
                }
            }
        };
        // The cut marker counts only the entries it drops, so the first
        // pass budgets the largest possible marker and a second pass spends
        // what the smaller final marker frees.
        let wide = MAX_MAIL_TEXT_BYTES
            .saturating_sub(fixed + digest_cut_marker(results.len()).len() + 1 + reserve);
        select(
            &mut kept,
            &mut used,
            &mut (0..results.len()).filter(|&i| texts[i].is_some()),
            wide,
        );
        select(
            &mut kept,
            &mut used,
            &mut (0..results.len()).filter(|&i| texts[i].is_none()),
            wide,
        );
        let dropped = kept.iter().filter(|&&keep| !keep).count();
        let narrow = MAX_MAIL_TEXT_BYTES
            .saturating_sub(fixed + digest_cut_marker(dropped).len() + 1 + reserve);
        // Answer-bearing entries take the line budget first, so a wall of
        // long status-only identities can never drop the only answer.
        select(
            &mut kept,
            &mut used,
            &mut (0..results.len()).filter(|&i| texts[i].is_some()),
            narrow,
        );
        select(
            &mut kept,
            &mut used,
            &mut (0..results.len()).filter(|&i| texts[i].is_none()),
            narrow,
        );
        used_lines = used;
    }
    let kept_count = kept.iter().filter(|&&keep| keep).count();
    let marker =
        (kept_count < results.len()).then(|| digest_cut_marker(results.len() - kept_count));
    let used = fixed + used_lines + marker.as_ref().map_or(0, |marker| marker.len() + 1);
    let available = MAX_MAIL_TEXT_BYTES.saturating_sub(used);
    let text_lens: Vec<usize> = framed_lengths
        .iter()
        .zip(&kept)
        .filter(|(_, keep)| **keep)
        .filter_map(|(length, _)| *length)
        .collect();
    let cap = if text_lens.is_empty() {
        usize::MAX
    } else if available <= text_lens.len() {
        0
    } else {
        fair_excerpt_cap(&text_lens, available - text_lens.len())
    };
    let mut body = format!("{header}\n");
    for (i, (entry, text)) in results.iter().zip(&texts).enumerate() {
        if !kept[i] {
            continue;
        }
        match text.as_deref() {
            Some(text) => {
                let (excerpt, block) = fence_untrusted_prefix(text, cap);
                let cut = excerpt.len() < text.len();
                body.push_str(&digest_entry_line(entry, i, entry.truncated || cut));
                if !excerpt.is_empty() {
                    body.push('\n');
                    body.push_str(&block);
                }
            }
            None => body.push_str(&digest_entry_line(entry, i, entry.truncated)),
        }
        body.push('\n');
    }
    if let Some(marker) = marker {
        body.push_str(&marker);
        body.push('\n');
    }
    body.push_str(footer);
    // Only an oversized digest id or recipient can push the frame itself
    // past the bound; the counts header is then the whole body.
    if body.len() > MAX_MAIL_TEXT_BYTES {
        return header;
    }
    body
}

fn binding_mismatch() -> Error {
    Error::new(
        ErrorCode::Unknown,
        "digest response does not match the requested binding",
    )
}
