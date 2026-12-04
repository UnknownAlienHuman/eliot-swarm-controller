//! Swarm's own post-update harness check (#932 item 3).
//!
//! After a vendor harness update, Swarm runs one short scenario for that
//! harness and installed version on a daemon-owned isolated Agent: launch, a
//! turn with a tool call, steer, stop, resume. The scenario uses the cheapest
//! configured model for the harness, runs at most twice per harness and
//! version inside a hard time limit, and never touches production Agents,
//! worktrees or the Owner's harness sessions. A new installed version is
//! always accepted and marked "not checked"; it is never refused. Only a
//! confirmed failure removes the harness from automatic routing until a later
//! check passes; explicit Owner launches still work.

/// Ordered scenario steps. The check records the first step that fails with
/// the vendor's error. `select_profile` covers choosing the cheapest
/// configured model before any launch.
pub const CHECK_STEPS: &[&str] = &[
    "select_profile",
    "launch",
    "turn_with_tool_call",
    "steer",
    "stop",
    "resume",
];

/// Stored check outcomes in `harness_checks.outcome`.
pub const OUTCOME_NOT_CHECKED: &str = "not_checked";
pub const OUTCOME_PASSED: &str = "passed";
pub const OUTCOME_FAILED: &str = "failed";

/// Stored reasons for `not_checked` in `harness_checks.not_checked_reason`.
pub const NOT_CHECKED_NEW_VERSION: &str = "new_version";
pub const NOT_CHECKED_QUOTA: &str = "quota";
pub const NOT_CHECKED_NO_CHEAP_PROFILE: &str = "no_cheap_profile";
pub const NOT_CHECKED_ROUTE_UNAVAILABLE: &str = "route_unavailable";
pub const NOT_CHECKED_TRANSIENT: &str = "transient_failure";
pub const NOT_CHECKED_UNCONFIRMED: &str = "unconfirmed_failure";
pub const NOT_CHECKED_ATTEMPT_LIMIT: &str = "attempt_limit";

/// Snapshot marker naming the daemon-owned check Agent's harness and
/// version, mirroring the provider-probe launch argument.
pub const HARNESS_CHECK_LAUNCH_ARG: &str = "_harness_check";

/// Hard wall-clock budget for one harness check run, in seconds.
pub const HARNESS_CHECK_TIMEOUT_SECS: u64 = 600;

/// At most one harness check runs at a time: checks spend real model quota,
/// so they never run in parallel.
pub const HARNESS_CHECK_BATCH_LIMIT: usize = 1;

/// How often the daemon admits due checks and retries cleanup.
pub const HARNESS_CHECK_TICK_SECS: u64 = 60;
/// Minimum interval between installation inventories in a daemon process.
pub const HARNESS_CHECK_INVENTORY_SECS: u64 = 3600;

/// Cooldown before a quota-deferred check may run again, in seconds.
pub const HARNESS_CHECK_QUOTA_RETRY_SECS: i64 = 900;
/// Minimum spacing between two checks of the same installed version.
pub const HARNESS_CHECK_RETRY_SECS: i64 = 60;
pub const HARNESS_CHECK_MAX_ATTEMPTS: i64 = 2;

/// Prompt for the scenario's tool-call turn: read-only, no file writes.
pub const HARNESS_CHECK_TOOL_PROMPT: &str = "Use a built-in read-only tool to list files in the current directory. If there is no listing tool, invoke the built-in view_file or equivalent to try reading README.md in the current directory. An empty listing or a file-not-found tool response is fine. After the tool call, reply with exactly CHECK-OK. Do not use a shell, ask for approval, or modify files.";

/// Follow-up text for the scenario's steer step.
pub const HARNESS_CHECK_STEER_TEXT: &str = "Steer check: finish the original read-only tool call if it has not run yet, then reply with exactly STEER-OK.";

/// Follow-up text for the scenario's resume step.
pub const HARNESS_CHECK_RESUME_TEXT: &str = "Resume check: reply with exactly RESUME-OK.";

/// Maximum stored installed/checked version length.
pub const MAX_HARNESS_CHECK_VERSION_BYTES: usize = 256;

/// Maximum stored vendor failure text length.
pub const MAX_HARNESS_CHECK_ERROR_BYTES: usize = 1024;

/// Rank explicit free and known cheap model families by whole model-id tokens.
pub fn cheapest_model_rank(model: &str) -> Option<(u8, usize)> {
    let id = model.trim().rsplit('/').next()?;
    // Antigravity's free-tier Gemini 4 successor to Flash. Select only
    // the explicitly configured low reasoning variant for unattended checks.
    if id.eq_ignore_ascii_case("gemini-4-hydrogen-low") {
        return Some((3, id.len()));
    }
    id.split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter_map(|token| {
            ["free", "haiku", "mini", "flash", "nano"]
                .iter()
                .position(|family| token.eq_ignore_ascii_case(family))
        })
        .min()
        .map(|rank| (rank as u8, id.len()))
}

/// True for a terminal per-version outcome: the version must not run again.
pub fn is_terminal_outcome(outcome: &str) -> bool {
    matches!(outcome, OUTCOME_PASSED | OUTCOME_FAILED)
}

/// True for an error code that reports provider quota rather than a harness
/// failure: the check stays "not checked" and runs again after the hold ends.
pub fn is_quota_refusal(code: &str) -> bool {
    matches!(
        code,
        "provider_held" | "quota_exhausted" | "quota_wait" | "rate_limited" | "rate_limit" | "429"
    )
}
