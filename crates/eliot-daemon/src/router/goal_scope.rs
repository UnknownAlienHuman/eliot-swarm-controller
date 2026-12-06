//! Scope and write-bound findings used by Task verification and retained
//! Agent Goal observations.

use eliot_core::api::{
    GoalDefinition, claim_glob_matches_normalized, normalize_claim_glob, truncate_bytes,
};
use std::collections::BTreeSet;

/// Most paths one scope finding names; the rest are counted.
const LISTED_PATHS: usize = 20;
/// Room a scope finding keeps in the 4 KiB Goal observation.
const FINDING_BYTES: usize = 1536;
/// A Task continuation can carry a larger path list alongside its frozen scope.
const TASK_SCOPE_PATH_BYTES: usize = 8 * 1024;
/// Leave room in the persisted event for JSON escaping and submission metadata.
const TASK_SCOPE_FINDING_BYTES: usize = 10 * 1024;

pub(super) fn outside_scope<'a>(
    definition: &GoalDefinition,
    changed: &'a BTreeSet<String>,
) -> Vec<&'a str> {
    if definition.scope.is_empty() && definition.policy_scope.is_empty() {
        return Vec::new();
    }
    let scopes = [&definition.scope, &definition.policy_scope]
        .into_iter()
        .filter(|scope| !scope.is_empty())
        .map(|scope| normalized(scope))
        .collect::<Vec<_>>();
    changed
        .iter()
        .map(String::as_str)
        .filter(|path| {
            scopes.iter().any(|scope| {
                !scope
                    .iter()
                    .any(|glob| claim_glob_matches_normalized(glob, path))
            })
        })
        .collect()
}

pub(super) fn task_result_finding(
    paths: &[String],
    scope: &[String],
    policy: Option<&eliot_core::api::ProjectPolicyConfig>,
) -> Option<String> {
    let project_scope = policy.map_or(&[][..], |policy| policy.scope.as_slice());
    let scopes = [scope, project_scope].map(normalized);
    let outside = paths
        .iter()
        .map(String::as_str)
        .filter(|path| {
            *path == ".swarm/task.md"
                || scopes
                    .iter()
                    .filter(|scope| !scope.is_empty())
                    .any(|scope| {
                        !scope
                            .iter()
                            .any(|glob| claim_glob_matches_normalized(glob, path))
                    })
        })
        .collect::<Vec<_>>();
    if !outside.is_empty() {
        let paths = bounded_path_finding(
            "Task result changes paths outside its write scope",
            &outside,
            outside.len(),
            TASK_SCOPE_PATH_BYTES,
        );
        let scope = if scope.is_empty() {
            "<unrestricted>".to_owned()
        } else {
            scope.join(", ")
        };
        let policy_scope = if project_scope.is_empty() {
            "<unrestricted>".to_owned()
        } else {
            project_scope.join(", ")
        };
        let limits = format!("Task write scope: {scope}\nProject write scope: {policy_scope}");
        return Some(with_finding(
            &paths,
            Some(&limits),
            TASK_SCOPE_FINDING_BYTES,
        ));
    }
    let inputs = normalized(policy.map_or(&[][..], |policy| policy.check_inputs.as_slice()));
    let changed = paths
        .iter()
        .map(String::as_str)
        .filter(|path| {
            inputs
                .iter()
                .any(|glob| claim_glob_matches_normalized(glob, path))
        })
        .collect::<Vec<_>>();
    (!changed.is_empty()).then(|| finding("Task result changes protected check inputs", &changed))
}

/// Changed paths that are the check's own inputs.
pub(super) fn finding(title: &str, paths: &[&str]) -> String {
    bounded_path_finding(title, paths, LISTED_PATHS, FINDING_BYTES)
}

fn bounded_path_finding(title: &str, paths: &[&str], path_limit: usize, budget: usize) -> String {
    let mut text = format!("{title} ({} paths):", paths.len());
    let omission_bytes = format!("\n- … and {} more", paths.len()).len();
    let mut listed = 0;
    for path in paths.iter().take(path_limit) {
        if text.len() + "\n- ".len() + path.len() + omission_bytes > budget {
            break;
        }
        text.push_str("\n- ");
        text.push_str(path);
        listed += 1;
    }
    if paths.len() > listed {
        text.push_str(&format!("\n- … and {} more", paths.len() - listed));
    }
    text
}

/// The finding first, then as much of the check observation as fits.
pub(super) fn with_finding(finding: &str, observation: Option<&str>, bound: usize) -> String {
    match observation {
        Some(observation) => {
            let room = bound.saturating_sub(finding.len() + 2);
            format!("{finding}\n\n{}", truncate_bytes(observation, room).0)
        }
        None => finding.to_owned(),
    }
}

/// The scope line a continuation repeats so the limit survives every round.
fn normalized(globs: &[String]) -> Vec<String> {
    globs
        .iter()
        .filter_map(|glob| normalize_claim_glob(glob).ok())
        .collect()
}
