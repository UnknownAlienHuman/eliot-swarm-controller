//! Scope and write-bound findings used by Task verification.

use eliot_core::api::{claim_glob_matches_normalized, normalize_claim_glob, truncate_bytes};

/// Most paths one scope finding names; the rest are counted.
const LISTED_PATHS: usize = 20;
/// Bound the list of protected check inputs in a Task finding.
const FINDING_BYTES: usize = 1536;
/// A Task continuation can carry a larger path list alongside its frozen scope.
const TASK_SCOPE_PATH_BYTES: usize = 8 * 1024;
/// Leave room in the persisted event for JSON escaping and submission metadata.
const TASK_SCOPE_FINDING_BYTES: usize = 10 * 1024;

pub(super) fn task_result_finding(
    paths: &[String],
    scope: &[String],
    policy: Option<&eliot_core::api::ProjectPolicyConfig>,
    frozen_check_inputs: Option<&[String]>,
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
    let mut inputs = normalized(frozen_check_inputs.unwrap_or_default());
    inputs.extend(normalized(
        policy.map_or(&[][..], |policy| policy.check_inputs.as_slice()),
    ));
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
fn finding(title: &str, paths: &[&str]) -> String {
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
fn with_finding(finding: &str, observation: Option<&str>, bound: usize) -> String {
    match observation {
        Some(observation) => {
            let room = bound.saturating_sub(finding.len() + 2);
            format!("{finding}\n\n{}", truncate_bytes(observation, room).0)
        }
        None => finding.to_owned(),
    }
}

fn normalized(globs: &[String]) -> Vec<String> {
    globs
        .iter()
        .filter_map(|glob| normalize_claim_glob(glob).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::task_result_finding;
    use crate::git_monitor::GitProbe;
    use std::{fs, path::Path, process::Command};

    fn git(root: &Path, args: &[&str]) -> String {
        let output = Command::new("git").current_dir(root).args(args).output().unwrap();
        assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn commit(root: &Path, message: &str) -> String {
        git(root, &["-c", "commit.gpgsign=false", "commit", "--allow-empty", "-m", message]);
        git(root, &["rev-parse", "HEAD"])
    }

    #[tokio::test]
    async fn force_added_task_card_is_outside_scope() {
        let root = std::env::temp_dir().join(format!("swarm-card-scope-{}", ulid::Ulid::generate()));
        fs::create_dir(&root).unwrap();
        let root = fs::canonicalize(root).unwrap();
        git(&root, &["init", "--template="]);
        git(&root, &["config", "user.name", "Swarm Test"]);
        git(&root, &["config", "user.email", "swarm-test@example.invalid"]);
        let base = commit(&root, "base");

        fs::create_dir_all(root.join(".git/info")).unwrap();
        fs::write(root.join(".git/info/exclude"), b"/.swarm/task.md\n").unwrap();
        fs::create_dir(root.join(".swarm")).unwrap();
        fs::write(root.join(".swarm/task.md"), b"card\n").unwrap();
        fs::write(root.join(".swarm/neighbor"), b"product\n").unwrap();
        git(&root, &["check-ignore", "--", ".swarm/task.md"]);
        git(&root, &["add", "-f", "--", ".swarm/neighbor"]);
        let sibling = commit(&root, "neighbor");

        let probe = GitProbe::new().unwrap();
        let paths = probe.scope_committed(&root, &base, &sibling).await.unwrap();
        assert_eq!(paths, [".swarm/neighbor"]);
        assert!(task_result_finding(&paths, &[], None, None).is_none());

        git(&root, &["add", "-f", "--", ".swarm/task.md"]);
        let head = commit(&root, "card");
        let mut paths = probe.scope_committed(&root, &base, &head).await.unwrap();
        paths.sort_unstable();
        assert_eq!(paths, [".swarm/neighbor", ".swarm/task.md"]);
        let finding = task_result_finding(&paths, &[], None, None).unwrap();
        assert!(finding.contains("\n- .swarm/task.md"));
        assert!(!finding.contains(".swarm/neighbor"));
        fs::remove_dir_all(root).unwrap();
    }
}
