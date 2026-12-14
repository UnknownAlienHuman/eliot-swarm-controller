//! Verify retained and detached checkouts against prior identity and reflog evidence.

use super::create::unknown_workspace_readback;
use super::repository::{
    METADATA_BYTES, READ_TIME, Repository, Subject, WorkspaceGit, path_text, problem,
};
use crate::git_monitor::reject_links;
use eliot_core::api::is_git_oid;
use eliot_core::{Error, ErrorCode, Result, WorkspaceCreationOutcome, WorkspacePreparation};
use std::{collections::BTreeSet, fs, io::Read};
use tokio::time::Instant;

struct CheckoutReflogEntry {
    from: String,
    to: String,
    at_ms: i64,
    head: String,
    record: String,
}

impl CheckoutReflogEntry {
    fn matches_time(&self, started_at_ms: i64, completed_at_ms: i64) -> bool {
        started_at_ms <= completed_at_ms
            && self.at_ms >= started_at_ms.saturating_sub(1_000)
            && self.at_ms <= completed_at_ms.saturating_add(1_000)
    }
}

fn read_checkout_evidence(worktree: &Repository, start: &str) -> Result<String> {
    let key = eliot_core::api::inference::sha256_hex(start.as_bytes());
    let path = worktree.git_dir.join(format!("swarm-checkouts-{key}"));
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(String::new()),
        Ok(metadata) if metadata.is_file() => {}
        _ => {
            return Err(problem(
                ErrorCode::WorkspaceBranchUnattributed,
                "cannot read workspace checkout evidence",
            ));
        }
    }
    let mut evidence = String::new();
    fs::File::open(path)
        .and_then(|file| file.take(METADATA_BYTES + 1).read_to_string(&mut evidence))
        .map_err(|_| {
            problem(
                ErrorCode::WorkspaceBranchUnattributed,
                "cannot read workspace checkout evidence",
            )
        })?;
    if evidence.len() as u64 > METADATA_BYTES {
        return Err(problem(
            ErrorCode::WorkspaceBranchUnattributed,
            "workspace checkout evidence exceeds its read bound",
        ));
    }
    Ok(evidence)
}

fn owned_checkout(
    owned: &str,
    reflog: &[CheckoutReflogEntry],
    checkout: &CheckoutReflogEntry,
) -> bool {
    owned
        .lines()
        .any(|line| line.split_once('\t') == Some((&checkout.to, &checkout.record)))
        && reflog
            .iter()
            .filter(|entry| entry.record == checkout.record)
            .count()
            == 1
}

fn checkout_endpoint(value: &str, commit: &str) -> String {
    let value = value.strip_prefix("refs/heads/").unwrap_or(value);
    if value == "HEAD" && is_git_oid(commit)
        || (4..=64).contains(&value.len())
            && value.bytes().all(|byte| byte.is_ascii_hexdigit())
            && commit.starts_with(value)
    {
        commit.to_owned()
    } else {
        value.to_owned()
    }
}

/// Resolve the old side of one checkout from Git's raw HEAD reflog. The
/// formatted reflog gives only the new commit, but exact detached ancestry
/// requires binding the transition's source to the previously verified OID.
fn checkout_old_head(
    worktree: &Repository,
    checkout: &CheckoutReflogEntry,
) -> Result<Option<String>> {
    const MAX_HEAD_REFLOG_BYTES: u64 = 4 * 1024 * 1024;
    let path = worktree.git_dir.join("logs").join("HEAD");
    reject_links(&path).map_err(|_| {
        problem(
            ErrorCode::WorkspaceBranchUnattributed,
            "workspace HEAD reflog cannot be safely read",
        )
    })?;
    let mut raw = Vec::new();
    match fs::File::open(path) {
        Ok(file) => file
            .take(MAX_HEAD_REFLOG_BYTES + 1)
            .read_to_end(&mut raw)
            .map_err(|_| {
                problem(
                    ErrorCode::WorkspaceBranchUnattributed,
                    "workspace HEAD reflog cannot be read",
                )
            })?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => {
            return Err(problem(
                ErrorCode::WorkspaceBranchUnattributed,
                "workspace HEAD reflog cannot be read",
            ));
        }
    };
    if raw.len() as u64 > MAX_HEAD_REFLOG_BYTES {
        return Err(problem(
            ErrorCode::WorkspaceBranchUnattributed,
            "workspace HEAD reflog exceeds its read bound",
        ));
    }
    let expected_subject = checkout.record.split('\t').next().unwrap_or_default();
    let mut found = None;
    for line in raw
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
    {
        let Some(separator) = line.iter().position(|byte| *byte == b'\t') else {
            continue;
        };
        let (metadata, subject_with_tab) = line.split_at(separator);
        let subject = &subject_with_tab[1..];
        if subject != expected_subject.as_bytes() {
            continue;
        }
        let Ok(metadata) = std::str::from_utf8(metadata) else {
            continue;
        };
        let fields = metadata.split_whitespace().collect::<Vec<_>>();
        if fields.len() < 4
            || fields[1] != checkout.head
            || fields[fields.len() - 2]
                .parse::<i64>()
                .ok()
                .and_then(|seconds| seconds.checked_mul(1000))
                != Some(checkout.at_ms)
            || !is_git_oid(fields[0])
        {
            continue;
        }
        if found.is_some() {
            return Ok(None);
        }
        found = Some(fields[0].to_owned());
    }
    Ok(found)
}

fn prior_ready_branch(preparation: &WorkspacePreparation) -> Option<String> {
    prior_ready_result(preparation)?
        .get("branch")?
        .as_str()
        .map(str::to_owned)
}

fn prior_ready_result(preparation: &WorkspacePreparation) -> Option<&serde_json::Value> {
    let outcome = preparation
        .outcome
        .as_ref()?
        .get("resume_previous")?
        .get("outcome")?;
    let stage_creation_result = outcome
        .get("stage")
        .and_then(serde_json::Value::as_str)
        .filter(|stage| *stage == "creation")
        .and_then(|_| outcome.get("result"))
        .filter(|result| result.is_object());
    stage_creation_result
        .or_else(|| outcome.get("verified_creation"))
        .or_else(|| outcome.get("result"))
}

fn prior_ready_head_identity(
    preparation: &WorkspacePreparation,
) -> Option<eliot_core::WorkspaceHeadIdentity> {
    let outcome = serde_json::from_value::<WorkspaceCreationOutcome>(
        prior_ready_result(preparation)?.clone(),
    )
    .ok()?;
    match outcome {
        WorkspaceCreationOutcome::Verified { branch, head, .. } if is_git_oid(&head) => {
            Some(eliot_core::WorkspaceHeadIdentity::Symbolic { branch, head })
        }
        WorkspaceCreationOutcome::VerifiedDetached { head, .. } if is_git_oid(&head) => {
            Some(eliot_core::WorkspaceHeadIdentity::Detached { head })
        }
        _ => None,
    }
}

fn prior_detached_drift(
    preparation: &WorkspacePreparation,
) -> Option<eliot_core::WorkspaceDetachedDrift> {
    prior_ready_result(preparation)?
        .get("checkout_drift")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

fn prior_identity_head(identity: &eliot_core::WorkspaceHeadIdentity) -> &str {
    match identity {
        eliot_core::WorkspaceHeadIdentity::Symbolic { head, .. }
        | eliot_core::WorkspaceHeadIdentity::Detached { head } => head,
    }
}

impl WorkspaceGit {
    /// Resume-only readback. A clean changed checkout must agree with its Git
    /// registration and have native evidence for each switch from the prior branch.
    /// The frozen branch remains the cleanup identity.
    pub(crate) async fn inspect_resume_retained<F>(
        &self,
        preparation: &WorkspacePreparation,
        prior_drift: Option<&eliot_core::WorkspaceBranchDrift>,
        lookup: impl Fn(String, i64) -> F,
    ) -> WorkspaceCreationOutcome
    where
        F: std::future::Future<Output = Result<Vec<eliot_store::NativeBranchSwitchCandidate>>>,
    {
        let readback = async {
            let deadline = Instant::now() + READ_TIME;
            let subject = self.subject_inner(preparation, deadline, true).await?;
            if subject.branch.is_none() {
                let prior_identity = prior_ready_head_identity(preparation).ok_or_else(|| {
                    problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "prior generation has no exact verified HEAD identity",
                    )
                })?;
                return self
                    .inspect_resume_detached(
                        preparation,
                        &subject,
                        &prior_identity,
                        prior_detached_drift(preparation).as_ref(),
                        &lookup,
                        deadline,
                    )
                    .await;
            }
            let branch = subject.branch.as_deref().ok_or_else(|| {
                problem(ErrorCode::SourceIntegrity, "workspace HEAD is not a local branch")
            })?;
            let observed = branch
                .strip_prefix("refs/heads/")
                .ok_or_else(|| problem(ErrorCode::SourceIntegrity, "workspace HEAD is not a local branch"))?
                .to_owned();
            let prior_identity = prior_ready_head_identity(preparation);
            let prior_label = prior_identity.as_ref().map(|identity| match identity {
                eliot_core::WorkspaceHeadIdentity::Symbolic { branch, .. } => branch.clone(),
                eliot_core::WorkspaceHeadIdentity::Detached { head } => head.clone(),
            });
            let prior_branch = prior_label.or_else(|| prior_ready_branch(preparation)).or_else(|| {
                let prior_was_elsewhere = prior_drift.is_some_and(|drift| {
                    drift.observed_branch != preparation.requested_branch
                });
                (!prior_was_elsewhere).then(|| preparation.requested_branch.clone())
            }).ok_or_else(|| {
                problem(ErrorCode::WorkspaceBranchUnattributed,
                    &format!(
                        "prior generation branch is unavailable; original '{}' and observed '{}'",
                        preparation.requested_branch, observed
                    ),
                )
            })?;
            let branch_drift = if observed == prior_branch {
                if observed == preparation.requested_branch {
                    None
                } else {
                    let prior_drift = prior_drift
                        .filter(|drift| drift.observed_branch == observed)
                        .ok_or_else(|| {
                            problem(ErrorCode::WorkspaceBranchUnattributed,
                                &format!(
                                    "prior branch identity lacks validated native evidence; original '{}' and observed '{}'",
                                    preparation.requested_branch, observed
                                ),
                            )
                        })?;
                    self.verify_checkout_reflog(&subject.target, prior_drift, deadline).await?;
                    let mut retained = prior_drift.clone();
                    retained.prior_generation_branch = Some(prior_branch.clone());
                    Some(retained)
                }
            } else {
                let unattributed = || {
                    problem(ErrorCode::WorkspaceBranchUnattributed,
                        &format!(
                            "external or unattributed branch change: original '{}' and observed '{}'",
                            prior_branch, observed
                        ),
                    )
                };
                let checkouts = self.checkout_reflog(&subject.target, deadline).await?;
                let prior_generation = preparation.target_generation.saturating_sub(1);
                let prior_start = preparation.outcome.as_ref()
                    .and_then(|outcome| outcome["resume_previous"]["start_command_id"].as_str());
                let owned = prior_start.map(|start| read_checkout_evidence(&subject.target, start))
                    .transpose()?.unwrap_or_default();
                let mut expected_to = observed.as_str();
                let mut before_seq = i64::MAX;
                let mut drift = None;
                for checkout in &checkouts {
                    if checkout.to != expected_to {
                        return Err(unattributed());
                    }
                    let candidates = lookup(checkout.to.clone(), checkout.at_ms)
                        .await
                        .map_err(|mut error| {
                            error.message = Box::new(format!(
                                "{}; original '{}' and observed '{}'",
                                error.message, prior_branch, observed
                            ));
                            error
                        })?;
                    let mut matched = candidates.iter().filter(|candidate| {
                        checkout.matches_time(candidate.started_at_ms, candidate.completed_at_ms)
                    });
                    let mut others = matched
                        .clone()
                        .filter(|candidate| candidate.agent != preparation.agent);
                    if let Some(other) = others.next() {
                        if others.next().is_some() {
                            return Err(unattributed());
                        }
                        return Err(problem(ErrorCode::WorkspaceBranchOtherAgent,
                            &format!(
                                "branch change is attributed to Agent {} generation {}; original '{}' and observed '{}'",
                                other.agent, other.generation, prior_branch, observed
                            ),
                        ));
                    }
                    let evidence = matched
                        .find(|candidate| {
                            candidate.generation == prior_generation
                                && candidate.terminal_seq < before_seq
                        });
                    if checkout.from == prior_branch
                        && let Some(eliot_core::WorkspaceHeadIdentity::Detached { head }) =
                            prior_identity.as_ref()
                        && checkout_old_head(&subject.target, checkout)?.as_deref() != Some(head)
                    {
                        return Err(unattributed());
                    }
                    let git_checkout = prior_start.filter(|_| owned_checkout(&owned, &checkouts, checkout))
                        .map(|start| eliot_core::WorkspaceGitCheckout {
                            start_command_id: start.to_owned(),
                            head: checkout.head.clone(),
                            at_ms: checkout.at_ms,
                        });
                    if git_checkout.is_none() && evidence.is_none() {
                        return Err(unattributed());
                    }
                    if let Some(evidence) = evidence {
                        before_seq = evidence.start_seq;
                    }
                    drift.get_or_insert_with(|| eliot_core::WorkspaceBranchDrift {
                        original_branch: preparation.requested_branch.clone(),
                        observed_branch: observed.clone(),
                        prior_generation_branch: (!matches!(
                            prior_identity.as_ref(),
                            Some(eliot_core::WorkspaceHeadIdentity::Detached { .. })
                        ))
                        .then(|| prior_branch.clone()),
                        native_from_branch: Some(checkout.from.clone()),
                        git_checkout,
                        native_event_seq: evidence.map(|evidence| evidence.terminal_seq),
                        native_start_seq: evidence.map(|evidence| evidence.start_seq),
                        native_generation: Some(prior_generation),
                        native_at_ms: evidence.map(|evidence| evidence.completed_at_ms),
                        native_started_at_ms: evidence.map(|evidence| evidence.started_at_ms),
                    });
                    expected_to = &checkout.from;
                    if expected_to == prior_branch {
                        break;
                    }
                }
                if expected_to != prior_branch {
                    return Err(unattributed());
                }
                drift
            };
            if branch_drift.is_some() {
                self.require_workspace_clean(&subject, deadline, true)
                    .await
                    .map_err(|mut error| {
                        error.message = format!(
                            "{}; original branch '{}' and observed branch '{}'",
                            error.message, preparation.requested_branch, observed
                        )
                        .into();
                        error
                    })?;
            }
            self.confirm_subject_mode(preparation, &subject, deadline, true)
                .await?;
            Ok::<_, Error>(WorkspaceCreationOutcome::Verified {
                repo_path: path_text(&subject.source.root)?,
                repo_common_dir: path_text(&subject.source.common_dir)?,
                worktree_path: path_text(&subject.target.root)?,
                branch: observed,
                head: subject.head,
                worktree_identity: None,
                branch_drift: branch_drift.map(Box::new),
            })
        }
        .await;
        readback.unwrap_or_else(unknown_workspace_readback)
    }

    async fn inspect_resume_detached<F, Fut>(
        &self,
        preparation: &WorkspacePreparation,
        subject: &Subject,
        prior: &eliot_core::WorkspaceHeadIdentity,
        prior_proof: Option<&eliot_core::WorkspaceDetachedDrift>,
        lookup: &F,
        deadline: Instant,
    ) -> Result<WorkspaceCreationOutcome>
    where
        F: Fn(String, i64) -> Fut,
        Fut: std::future::Future<Output = Result<Vec<eliot_store::NativeBranchSwitchCandidate>>>,
    {
        let target_head = &subject.head;
        let prior_label = match prior {
            eliot_core::WorkspaceHeadIdentity::Symbolic { branch, head } => {
                if branch.is_empty() || !is_git_oid(head) {
                    return Err(problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "prior symbolic HEAD identity is malformed",
                    ));
                }
                branch.as_str()
            }
            eliot_core::WorkspaceHeadIdentity::Detached { head } => {
                if !is_git_oid(head) {
                    return Err(problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "prior detached HEAD identity is malformed",
                    ));
                }
                head.as_str()
            }
        };

        let proof = if let (eliot_core::WorkspaceHeadIdentity::Detached { head }, Some(proof)) =
            (prior, prior_proof)
        {
            self.verify_detached_checkout_reflog(
                &subject.target,
                proof,
                &proof.reflog_to,
                deadline,
            )
            .await?;
            if head != target_head {
                let start = preparation
                    .outcome
                    .as_ref()
                    .and_then(|outcome| outcome["resume_previous"]["start_command_id"].as_str())
                    .ok_or_else(|| {
                        problem(
                            ErrorCode::WorkspaceBranchUnattributed,
                            "prior detached generation has no start-bound commit evidence",
                        )
                    })?;
                self.verify_detached_commit_chain(
                    &subject.target,
                    start,
                    head,
                    target_head,
                    deadline,
                )
                .await?;
            }
            proof.clone()
        } else {
            let checkouts = self.checkout_reflog(&subject.target, deadline).await?;
            let prior_generation = preparation.target_generation.saturating_sub(1);
            let prior_start = preparation
                .outcome
                .as_ref()
                .and_then(|outcome| outcome["resume_previous"]["start_command_id"].as_str());
            let owned = prior_start
                .map(|start| read_checkout_evidence(&subject.target, start))
                .transpose()?
                .unwrap_or_default();
            let checkout_head = checkouts.first().map(|checkout| checkout.head.as_str());
            if let Some(checkout_head) = checkout_head
                && checkout_head != target_head
            {
                let start = prior_start.ok_or_else(|| {
                    problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "prior generation has no start-bound commit evidence",
                    )
                })?;
                self.verify_detached_commit_chain(
                    &subject.target,
                    start,
                    checkout_head,
                    target_head,
                    deadline,
                )
                .await?;
            }
            let mut expected_to = checkout_head.unwrap_or(target_head).to_owned();
            let mut before_seq = i64::MAX;
            let mut newest_proof = None;
            let mut reached_prior = false;

            for checkout in &checkouts {
                if checkout.to != expected_to
                    || !is_git_oid(&checkout.head)
                    || (is_git_oid(&checkout.to) && checkout.head != checkout.to)
                {
                    return Err(problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        &format!(
                            "detached checkout reflog does not continue the verified HEAD chain; original '{}' and observed detached HEAD '{}'",
                            preparation.requested_branch, target_head
                        ),
                    ));
                }
                let candidates =
                    lookup(checkout.to.clone(), checkout.at_ms)
                        .await
                        .map_err(|mut error| {
                            error.message = Box::new(format!(
                                "{}; original '{}' and observed detached HEAD '{}'",
                                error.message, preparation.requested_branch, target_head
                            ));
                            error
                        })?;
                let mut matched = candidates.iter().filter(|candidate| {
                    checkout.matches_time(candidate.started_at_ms, candidate.completed_at_ms)
                });
                let mut others = matched
                    .clone()
                    .filter(|candidate| candidate.agent != preparation.agent);
                if let Some(other) = others.next() {
                    if others.next().is_some() {
                        return Err(problem(
                            ErrorCode::WorkspaceBranchUnattributed,
                            "detached checkout transition has ambiguous native ownership",
                        ));
                    }
                    return Err(problem(
                        ErrorCode::WorkspaceBranchOtherAgent,
                        &format!(
                            "detached checkout is attributed to Agent {} generation {}",
                            other.agent, other.generation
                        ),
                    ));
                }
                let evidence = matched.find(|candidate| {
                    candidate.generation == prior_generation && candidate.terminal_seq < before_seq
                });
                let git_checkout = prior_start
                    .filter(|_| owned_checkout(&owned, &checkouts, checkout))
                    .map(|start| eliot_core::WorkspaceGitCheckout {
                        start_command_id: start.to_owned(),
                        head: checkout.head.clone(),
                        at_ms: checkout.at_ms,
                    });
                if git_checkout.is_none() && evidence.is_none() {
                    return Err(problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "detached checkout transition has no native candidate or start-bound hook receipt",
                    ));
                }
                if let Some(evidence) = evidence {
                    before_seq = evidence.start_seq;
                }

                let old_head = checkout_old_head(&subject.target, checkout)?.ok_or_else(|| {
                    problem(
                        ErrorCode::WorkspaceBranchUnattributed,
                        "detached checkout reflog entry has no unique raw HEAD predecessor",
                    )
                })?;
                if checkout.from == prior_label && old_head == prior_identity_head(prior) {
                    reached_prior = true;
                }
                newest_proof.get_or_insert_with(|| eliot_core::WorkspaceDetachedDrift {
                    original_branch: preparation.requested_branch.clone(),
                    prior: prior.clone(),
                    reflog_from: checkout.from.clone(),
                    reflog_to: checkout.to.clone(),
                    git_checkout,
                    native_event_seq: evidence.map(|evidence| evidence.terminal_seq),
                    native_start_seq: evidence.map(|evidence| evidence.start_seq),
                    native_generation: Some(prior_generation),
                    native_at_ms: evidence.map(|evidence| evidence.completed_at_ms),
                    native_started_at_ms: evidence.map(|evidence| evidence.started_at_ms),
                });

                if reached_prior {
                    break;
                }
                expected_to = checkout.from.clone();
            }

            if !reached_prior {
                return Err(problem(
                    ErrorCode::WorkspaceBranchUnattributed,
                    &format!(
                        "detached checkout chain does not reach the exact prior verified HEAD; original '{}' and observed detached HEAD '{}'",
                        preparation.requested_branch, target_head
                    ),
                ));
            }
            newest_proof.ok_or_else(|| {
                problem(
                    ErrorCode::WorkspaceBranchUnattributed,
                    "detached HEAD has no attributed checkout transition",
                )
            })?
        };

        self.require_workspace_clean(subject, deadline, true)
            .await
            .map_err(|mut error| {
                error.message = format!(
                    "{}; original branch '{}' and observed detached HEAD '{}'",
                    error.message, preparation.requested_branch, target_head
                )
                .into();
                error
            })?;
        self.confirm_subject_mode(preparation, subject, deadline, true)
            .await?;
        Ok(WorkspaceCreationOutcome::VerifiedDetached {
            repo_path: path_text(&subject.source.root)?,
            repo_common_dir: path_text(&subject.source.common_dir)?,
            worktree_path: path_text(&subject.target.root)?,
            head: subject.head.clone(),
            worktree_identity: None,
            checkout_drift: Some(Box::new(proof)),
        })
    }

    async fn verify_detached_checkout_reflog(
        &self,
        worktree: &Repository,
        proof: &eliot_core::WorkspaceDetachedDrift,
        head: &str,
        deadline: Instant,
    ) -> Result<()> {
        let checkouts = self.checkout_reflog(worktree, deadline).await?;
        let valid = if let Some(entry) = checkouts.first() {
            let owner_valid = if let Some(git_checkout) = &proof.git_checkout {
                entry.at_ms == git_checkout.at_ms
                    && entry.head == git_checkout.head
                    && owned_checkout(
                        &read_checkout_evidence(worktree, &git_checkout.start_command_id)?,
                        &checkouts,
                        entry,
                    )
            } else if let (Some(started), Some(completed)) =
                (proof.native_started_at_ms, proof.native_at_ms)
            {
                entry.matches_time(started, completed)
            } else {
                false
            };
            entry.from == proof.reflog_from
                && entry.to == proof.reflog_to
                && entry.to == head
                && entry.head == head
                && owner_valid
        } else {
            false
        };
        if !valid {
            return Err(problem(
                ErrorCode::WorkspaceBranchUnattributed,
                "latest detached checkout reflog no longer matches the retained proof",
            ));
        }
        Ok(())
    }

    /// A commit advances detached HEAD without a checkout transition. Each
    /// ordinary single-parent commit needs a receipt from the exact prior
    /// Runtime's Git hook; reset, rebase, and checkout records hold.
    async fn verify_detached_commit_chain(
        &self,
        worktree: &Repository,
        start: &str,
        prior: &str,
        head: &str,
        deadline: Instant,
    ) -> Result<()> {
        const MAX_HEAD_REFLOG_BYTES: u64 = 4 * 1024 * 1024;
        const MAX_COMMITS: usize = 32;
        let invalid = || {
            problem(
                ErrorCode::WorkspaceBranchUnattributed,
                "detached HEAD did not advance solely through retained commits",
            )
        };
        let path = worktree.git_dir.join("logs").join("HEAD");
        reject_links(&path).map_err(|_| invalid())?;
        let mut raw = Vec::new();
        fs::File::open(path)
            .and_then(|file| file.take(MAX_HEAD_REFLOG_BYTES + 1).read_to_end(&mut raw))
            .map_err(|_| invalid())?;
        if raw.len() as u64 > MAX_HEAD_REFLOG_BYTES || !raw.ends_with(b"\n") {
            return Err(invalid());
        }
        let owned = read_checkout_evidence(worktree, start)?;
        let mut chain = Vec::new();
        let mut expected = head;
        for line in raw[..raw.len() - 1].rsplit(|byte| *byte == b'\n') {
            if expected == prior {
                break;
            }
            if chain.len() == MAX_COMMITS {
                return Err(invalid());
            }
            let separator = line
                .iter()
                .position(|byte| *byte == b'\t')
                .ok_or_else(invalid)?;
            let (metadata, subject_with_tab) = line.split_at(separator);
            let subject = &subject_with_tab[1..];
            let subject = std::str::from_utf8(subject).map_err(|_| invalid())?;
            if !subject.starts_with("commit: ") || subject.contains(['\t', '\r', '\n']) {
                return Err(invalid());
            }
            let metadata = std::str::from_utf8(metadata).map_err(|_| invalid())?;
            let fields = metadata.split_whitespace().collect::<Vec<_>>();
            if fields.len() < 5 {
                return Err(invalid());
            }
            let (old, new) = (fields[0], fields[1]);
            if !is_git_oid(old) || !is_git_oid(new) || new != expected {
                return Err(invalid());
            }
            let at = fields[fields.len() - 2]
                .parse::<i64>()
                .map_err(|_| invalid())?;
            let receipt = format!("commit:{old}:{new}\t{subject}\tHEAD@{{{at}}}\t{new}");
            if owned.lines().filter(|line| *line == receipt).count() != 1 {
                return Err(invalid());
            }
            chain.push((new.to_owned(), old.to_owned()));
            expected = old;
        }
        if expected != prior || chain.is_empty() {
            return Err(invalid());
        }
        let mut args = vec!["rev-list", "--parents", "--no-walk=unsorted"];
        args.extend(chain.iter().map(|(oid, _)| oid.as_str()));
        let parents = self.read(&worktree.root, &args, deadline).await?;
        let parents = std::str::from_utf8(&parents).map_err(|_| invalid())?;
        let mut seen = BTreeSet::new();
        for line in parents.lines() {
            let mut fields = line.split_whitespace();
            let oid = fields.next().ok_or_else(invalid)?;
            let parent = fields.next().ok_or_else(invalid)?;
            if fields.next().is_some()
                || !chain.iter().any(|(new, old)| new == oid && old == parent)
                || !seen.insert(oid)
            {
                return Err(invalid());
            }
        }
        if seen.len() != chain.len() {
            return Err(invalid());
        }
        Ok(())
    }

    async fn verify_checkout_reflog(
        &self,
        worktree: &Repository,
        drift: &eliot_core::WorkspaceBranchDrift,
        deadline: Instant,
    ) -> Result<()> {
        let checkouts = self.checkout_reflog(worktree, deadline).await?;
        let prior_branch = drift.native_from_branch.as_deref().unwrap_or("");
        let observed_branch = &drift.observed_branch;
        let valid = if let Some(entry) = checkouts
            .first()
            .filter(|entry| entry.from == prior_branch && &entry.to == observed_branch)
        {
            if let Some(proof) = &drift.git_checkout {
                entry.at_ms == proof.at_ms
                    && entry.head == proof.head
                    && owned_checkout(
                        &read_checkout_evidence(worktree, &proof.start_command_id)?,
                        &checkouts,
                        entry,
                    )
            } else {
                entry.matches_time(
                    drift.native_started_at_ms.unwrap_or_default(),
                    drift.native_at_ms.unwrap_or_default(),
                )
            }
        } else {
            false
        };
        if !valid {
            return Err(problem(
                ErrorCode::WorkspaceBranchUnattributed,
                &format!(
                    "latest checkout reflog does not match the native operation; original '{}' and observed '{}'",
                    prior_branch, observed_branch
                ),
            ));
        }
        Ok(())
    }

    async fn checkout_reflog(
        &self,
        worktree: &Repository,
        deadline: Instant,
    ) -> Result<Vec<CheckoutReflogEntry>> {
        let output = self
            .read(
                &worktree.root,
                &[
                    "reflog",
                    "show",
                    "--date=unix",
                    "--format=%gs%x09%gD%x09%H",
                    "-n",
                    "32",
                    "HEAD",
                ],
                deadline,
            )
            .await?;
        let text = std::str::from_utf8(&output).map_err(|_| {
            problem(
                ErrorCode::SourceIntegrity,
                "HEAD checkout reflog is not UTF-8",
            )
        })?;
        // Git returns newest first. A current-branch rename also changes HEAD.
        let checkouts = text.lines().filter_map(|line| {
            let (subject, rest) = line.split_once('\t')?;
            let (selector, head) = rest.split_once('\t')?;
            let epoch = selector.strip_prefix("HEAD@{")?.strip_suffix('}')?;
            let (from, to) = if let Some(checkout) = subject.strip_prefix("checkout: moving from ")
            {
                checkout.split_once(" to ")?
            } else {
                let (from, to) = subject
                    .strip_prefix("Branch: renamed ")?
                    .split_once(" to ")?;
                (
                    from.strip_prefix("refs/heads/")?,
                    to.strip_prefix("refs/heads/")?,
                )
            };
            Some((from, to, epoch, head, line))
        });
        checkouts
            .filter(|(from, to, ..)| from != to)
            .map(|(from, to, epoch, head, line)| {
                let at_ms = epoch
                    .parse::<i64>()
                    .ok()
                    .and_then(|seconds| seconds.checked_mul(1000))
                    .ok_or_else(|| {
                        problem(
                            ErrorCode::SourceIntegrity,
                            "checkout reflog time is invalid",
                        )
                    })?;
                let mut entry = CheckoutReflogEntry {
                    from: from.to_owned(),
                    to: to.to_owned(),
                    at_ms,
                    head: head.to_owned(),
                    record: line.to_owned(),
                };
                if let Some(old_head) = checkout_old_head(worktree, &entry).ok().flatten() {
                    entry.from = checkout_endpoint(from, &old_head);
                }
                entry.to = checkout_endpoint(to, &entry.head);
                Ok(entry)
            })
            .collect()
    }
}
