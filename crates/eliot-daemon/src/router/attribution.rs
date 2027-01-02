//! Advisory work claims and `who` (L5.2).
//!
//! Claims live in the Store; the Router only authenticates the caller,
//! rejects known credentials in payloads, publishes committed events, and
//! queues bounded conflict details for each holder's next input.
//! Claims do not start a turn. `who` composes existing
//! L3 projections per current worker — current-generation edits still
//! dirty, dirty files of a singly owned worktree, committed paths against
//! the frozen base the workspace records, live claims, and optional bounded
//! recent history — plus unattributed dirty files of shared checkouts.

use super::{
    EVENT_RESPONSE_ENTRIES_MAX_BYTES, Principal, Router, coordination::decode_coordination_request,
    principal_name,
};
use super::{RpcParams, RpcReply};
use eliot_core::ErrorCode;
use eliot_core::{
    Agent, Error, GitPathStatus, Result,
    api::{
        ClaimConflict, ClaimListRequest, ClaimListResponse, ClaimReleaseRequest, ClaimSetRequest,
        ClaimSource, ClaimView, GitView, MAX_WHO_PATHS, MAX_WHO_TASKS, WhoAttempt, WhoRequest,
        WhoResponse, WhoSharedWorkspace, WhoTaskCommitEvidence, WhoWorker, advisory_claim_matches,
        claim_globs_overlap_normalized,
    },
};
use eliot_store::{WhoTaskAttributionRow, WhoWorkerRow};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::time::Duration;
use tokio::time::Instant;

fn truncate_paths(mut paths: Vec<String>) -> Vec<String> {
    paths.truncate(MAX_WHO_PATHS);
    paths
}

/// Project-relative paths of one dirty set, in observation order.
fn dirty_paths(dirty: &[GitPathStatus]) -> Vec<String> {
    dirty.iter().map(|path| path.path.clone()).collect()
}

/// Dirty paths of one dirty set as a lookup set, for edit attribution.
fn dirty_path_set(dirty: &[GitPathStatus]) -> HashSet<&str> {
    dirty.iter().map(|path| path.path.as_str()).collect()
}

/// Store-locked inputs for one `who` read: the roster, the project's live
/// claims, workspace ownership counts and the worker Agents.
struct WhoInputs {
    rows: Vec<WhoWorkerRow>,
    attempts: Vec<WhoAttempt>,
    truncated: bool,
    claims: ClaimListResponse,
    counts: HashMap<String, i64>,
    agents: HashMap<String, Agent>,
    task_attributions: Vec<WhoTaskAttributionRow>,
    task_attributions_truncated: bool,
}

impl Router {
    pub(super) async fn claim_set(
        &self,
        params: RpcParams<'_, eliot_core::api::ClaimSetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ClaimSetResponse>> {
        let request: ClaimSetRequest = params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "claim.set",
                ClaimSetRequest::validate,
            )
        })?;
        let name = principal_name(principal);
        let change = {
            let change = self
                .inner
                .store
                .write(|s, now| s.claim_set(&name, &request, now))?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        // The Store proves the response binding before retaining it. Only a
        // fresh admission notifies holders; a replay carries no events and
        // must not re-notify.
        if !change.events.is_empty() {
            self.notify_claim_conflicts(
                &change.value.agent,
                std::slice::from_ref(&change.value.glob),
                &change.value.conflicts,
            )
            .await;
        }
        RpcReply::encode_internal(change.value, "claim could not be encoded")
    }

    pub(super) async fn claim_list(
        &self,
        params: RpcParams<'_, eliot_core::api::ClaimListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ClaimListResponse>> {
        let request: ClaimListRequest = params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "claim.list",
                ClaimListRequest::validate,
            )
        })?;
        let name = principal_name(principal);
        // The Store proves the response binding before returning it.
        let response: ClaimListResponse = self
            .read_snapshot(move |store| store.claim_list(&name, &request, true))
            .await?;
        RpcReply::encode_internal(response, "claim list could not be encoded")
    }

    pub(super) async fn claim_release(
        &self,
        params: RpcParams<'_, eliot_core::api::ClaimReleaseRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ClaimReleaseResponse>> {
        let request: ClaimReleaseRequest = params.decode_with(|raw| {
            decode_coordination_request(
                raw,
                &self.inner.secrets,
                "claim.release",
                ClaimReleaseRequest::validate,
            )
        })?;
        let name = principal_name(principal);
        let change = {
            let change = self
                .inner
                .store
                .write(|s, now| s.claim_release(&name, &request, now))?;
            self.publish_locked(&change.events);
            change
        };
        self.signal_progress();
        // The Store proves the response binding before retaining it.
        RpcReply::encode_internal(change.value, "claim release could not be encoded")
    }

    pub(super) async fn who(
        &self,
        params: RpcParams<'_, eliot_core::api::WhoRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::WhoResponse>> {
        let request: WhoRequest = params.decode_with(|raw| {
            decode_coordination_request(raw, &self.inner.secrets, "who", WhoRequest::validate)
        })?;
        let caller = principal.clone();
        let project = request.project.clone();
        let filter = request.path.is_some();
        let inputs = self
            .read_snapshot(move |store| {
                Self::gather_who_inputs(store, &caller, project.as_deref(), filter)
            })
            .await?;
        let WhoInputs {
            rows,
            attempts,
            truncated: roster_truncated,
            claims,
            counts,
            agents,
            task_attributions,
            task_attributions_truncated,
        } = inputs;
        let path = request.path.as_deref().map(eliot_core::workspace_path_key);
        let path = path.as_deref().map(|p| p.trim_start_matches("./"));
        let mut by_agent: HashMap<String, Vec<ClaimView>> = HashMap::new();
        for claim in claims.claims {
            if path.is_none_or(|path| match claim.source {
                ClaimSource::Changed => eliot_core::workspace_path_key(&claim.glob) == path,
                _ => advisory_claim_matches(&claim.glob, path),
            }) {
                by_agent.entry(claim.agent.clone()).or_default().push(claim);
            }
        }
        let mut truncated = roster_truncated || claims.truncated || task_attributions_truncated;
        // The caller's own row carries the self mark, so an Agent can
        // answer "which one am I" from `who` alone. Owner/Run callers
        // authenticate without an Agent row and mark nothing.
        let caller = match principal {
            Principal::Agent { id, .. } => Some(id.as_str()),
            Principal::Attempt(scope, _) => attempts
                .iter()
                .find(|a| a.attempt_id == scope.attempt_id)
                .map(|a| a.agent.as_str()),
            _ => None,
        };

        let mut workers = Vec::new();
        let mut encoded_bytes = 0_usize;
        let mut workspace_dirty: HashMap<String, Vec<String>> = HashMap::new();
        for row in &rows {
            if filter
                && !by_agent
                    .get(&row.id)
                    .is_some_and(|claims| claims.iter().any(|c| c.source != ClaimSource::Scope))
            {
                continue;
            }
            let Some(agent) = agents.get(&row.id) else {
                continue;
            };
            let git = match self.inner.monitoring.git_view(agent).await {
                Ok(value) => value,
                Err(error) => GitView::unavailable(error.code.as_str().to_owned()),
            };
            if !filter {
                record_workspace_dirty(&mut workspace_dirty, row.workspace.as_deref(), &git);
            }
            let mut worker = build_who_worker(
                row,
                &git,
                by_agent.remove(row.id.as_str()).unwrap_or_default(),
                &counts,
                request.want_history(),
            )?;
            worker.is_self = caller == Some(worker.agent.as_str());
            if let Some(path) = path {
                for files in [
                    &mut worker.dirty,
                    &mut worker.attributed_edits,
                    &mut worker.committed_paths,
                ] {
                    files.retain(|file| eliot_core::workspace_path_key(file) == path);
                }
            }
            let row_bytes = serde_json::to_vec(&worker)
                .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode who worker"))?
                .len();
            if encoded_bytes.saturating_add(row_bytes + 1) > EVENT_RESPONSE_ENTRIES_MAX_BYTES {
                if workers.is_empty() {
                    return Err(Error::new(
                        ErrorCode::FrameTooLarge,
                        "who worker exceeds the page byte limit",
                    ));
                }
                truncated = true;
                break;
            }
            encoded_bytes += row_bytes + 1;
            workers.push(worker);
        }

        let (shared, shared_truncated) =
            build_shared_workspaces(&workers, &counts, &mut workspace_dirty, &mut encoded_bytes)?;
        truncated = truncated || shared_truncated;

        let attempts = attempt_paths(
            attempts,
            &workers,
            filter,
            &mut encoded_bytes,
            &mut truncated,
        );
        let (task_commits, task_commits_truncated) = verified_task_commits(
            task_attributions,
            EVENT_RESPONSE_ENTRIES_MAX_BYTES - encoded_bytes,
        )
        .await;
        truncated |= task_commits_truncated;
        let response = WhoResponse {
            attempts,
            workers,
            shared,
            task_commits,
            truncated,
        };
        RpcReply::encode_internal(response, "who response could not be encoded")
    }

    /// Roster, live claims, ownership counts and worker Agents from one
    /// committed snapshot. Verified edits are not re-read here: each worker's Git
    /// observation already carries them.
    fn gather_who_inputs(
        store: &eliot_store::Store,
        caller: &Principal,
        project: Option<&str>,
        filter: bool,
    ) -> Result<WhoInputs> {
        let name = principal_name(caller);
        let bound;
        let (principal, project) = if let Principal::Attempt(scope, _) = caller {
            bound = store.attempt_who_project(scope, project)?;
            // Use the registered Project ID for all four roster queries.
            ("owner", Some(bound.as_str()))
        } else {
            (name.as_str(), project)
        };
        let (rows, truncated) = store.who_workers(principal, project)?;
        let (attempts, attempts_truncated) = store.who_attempts(principal, project)?;
        let (task_attributions, task_attributions_truncated) = if filter {
            (Vec::new(), false)
        } else {
            store.who_task_attributions(principal, project)?
        };
        let claims = store.claim_list(
            principal,
            &ClaimListRequest {
                project: project.map(str::to_owned),
                agent: None,
            },
            true,
        )?;
        let counts = store.workspace_owner_counts()?;
        let mut agents = HashMap::new();
        for row in &rows {
            agents.insert(
                row.id.clone(),
                store
                    .get_agent(&row.id)?
                    .ok_or_else(|| Error::new(ErrorCode::Internal, "who worker vanished"))?,
            );
        }
        Ok(WhoInputs {
            rows,
            attempts,
            truncated: truncated || attempts_truncated,
            claims,
            counts,
            agents,
            task_attributions,
            task_attributions_truncated,
        })
    }

    pub(super) async fn notify_claim_conflicts(
        &self,
        claimant: &str,
        claimed_globs: &[String],
        conflicts: &[ClaimConflict],
    ) {
        const MAX_DETAILS_BYTES: usize = 8 * 1024;
        let mut holders: BTreeMap<(&str, i64), String> = BTreeMap::new();
        for conflict in conflicts {
            for glob in claimed_globs
                .iter()
                .filter(|glob| claim_globs_overlap_normalized(glob, &conflict.glob))
            {
                let text = holders
                    .entry((conflict.agent.as_str(), conflict.generation))
                    .or_insert_with(|| "Advisory work claim overlap at admission:".to_owned());
                let line = format!(
                    "\nAgent {claimant} holds {glob:?}, overlapping Agent {}'s {:?}.",
                    conflict.agent, conflict.glob,
                );
                if text.len() + line.len() > MAX_DETAILS_BYTES {
                    break;
                }
                text.push_str(&line);
            }
        }
        for ((holder, generation), text) in holders {
            let notice = json!({
                "id": ulid::Ulid::generate().to_string(),
                "verb": "inject",
                "target": holder,
                "expected_generation": generation,
                "args": {
                    "point": "next_input",
                    "text": text,
                },
            });
            let _ = self
                .submit(&notice, &Principal::Owner, "daemon.attribution_notice")
                .await;
        }
    }
}

fn attempt_paths(
    rows: Vec<WhoAttempt>,
    workers: &[WhoWorker],
    filter: bool,
    bytes: &mut usize,
    truncated: &mut bool,
) -> Vec<WhoAttempt> {
    let mut attempts = Vec::new();
    for mut attempt in rows {
        if let Some(worker) = workers.iter().find(|w| w.agent == attempt.agent) {
            let mut paths = worker
                .claims
                .iter()
                .filter(|c| c.source == ClaimSource::Changed);
            attempt.changed_paths = paths
                .by_ref()
                .take(MAX_WHO_PATHS)
                .map(|c| c.glob.clone())
                .collect();
            attempt.paths_complete = !filter
                && !*truncated
                && worker.attribution_complete
                && worker.singly_owned
                && paths.next().is_none();
        } else if filter {
            continue;
        }
        let size = |a: &eliot_core::api::WhoAttempt| {
            serde_json::to_vec(a).map_or(usize::MAX, |v| v.len() + 1)
        };
        if bytes.saturating_add(size(&attempt)) > EVENT_RESPONSE_ENTRIES_MAX_BYTES {
            attempt.changed_paths.clear();
            attempt.paths_complete = false;
        }
        let next = bytes.saturating_add(size(&attempt));
        if next > EVENT_RESPONSE_ENTRIES_MAX_BYTES {
            *truncated = true;
            break;
        }
        *bytes = next;
        attempts.push(attempt);
    }
    attempts
}

/// Probe only retained exact OIDs in Store-registered Git checkouts. The
/// response keeps every bounded Task scope even when no commit can be proven.
async fn verified_task_commits(
    rows: Vec<WhoTaskAttributionRow>,
    byte_budget: usize,
) -> (Vec<eliot_core::api::WhoTaskCommit>, bool) {
    const MAX_COMMIT_PROBES: usize = MAX_WHO_TASKS;
    const READ_BUDGET: Duration = Duration::from_secs(2);
    if rows.is_empty() {
        return (vec![], false);
    }
    let Ok(git) = crate::git_monitor::GitProbe::new() else {
        return bounded_task_rows(rows.into_iter().map(|row| row.attribution), byte_budget);
    };
    let mut probes = 0;
    let deadline = Instant::now() + READ_BUDGET;
    let mut truncated = false;
    let mut output = Vec::with_capacity(rows.len());
    for mut row in rows {
        for candidate in row.candidates {
            if probes >= MAX_COMMIT_PROBES || Instant::now() >= deadline {
                truncated = true;
                break;
            }
            probes += 1;
            let evidence = git
                .task_commit_attribution(
                    Path::new(&row.checkout),
                    Path::new(&row.repo_common_dir),
                    &candidate.oid,
                    &row.attribution.task,
                    candidate.generation,
                    deadline,
                )
                .await;
            if let Ok(Some((commit, paths_truncated))) = evidence {
                truncated |= paths_truncated;
                row.attribution.commits.push(WhoTaskCommitEvidence {
                    generation: candidate.generation,
                    commit,
                });
            }
        }
        row.attribution.commits.sort_by(|left, right| {
            right
                .generation
                .cmp(&left.generation)
                .then_with(|| right.commit.oid.cmp(&left.commit.oid))
        });
        output.push(row.attribution);
    }
    let (bounded, byte_truncated) = bounded_task_rows(output, byte_budget);
    (bounded, truncated || byte_truncated)
}

fn bounded_task_rows(
    rows: impl IntoIterator<Item = eliot_core::api::WhoTaskCommit>,
    byte_budget: usize,
) -> (Vec<eliot_core::api::WhoTaskCommit>, bool) {
    let mut bytes = 0_usize;
    let mut output = Vec::new();
    let mut truncated = false;
    for row in rows {
        let Ok(encoded) = serde_json::to_vec(&row) else {
            truncated = true;
            continue;
        };
        let separator = if output.is_empty() { 0 } else { 1 };
        if bytes.saturating_add(encoded.len() + separator) > byte_budget {
            truncated = true;
            continue;
        }
        bytes += encoded.len() + separator;
        output.push(row);
    }
    (output, truncated)
}

/// One roster row: verified current-generation edits still dirty in the
/// cached Git view, singly-owned dirty files, frozen-base committed paths,
/// live claims and optional bounded history.
fn build_who_worker(
    row: &WhoWorkerRow,
    git: &GitView,
    claims: Vec<ClaimView>,
    counts: &HashMap<String, i64>,
    want_history: bool,
) -> Result<WhoWorker> {
    let (available, dirty, complete, committed, base_oid, commits) = match git {
        GitView::Data(observation) => (
            observation.available,
            observation.dirty.as_ref().map(|dirty| dirty_paths(dirty)),
            Some(
                observation.complete == Some(true)
                    && (observation.base_oid.is_none() || observation.base_complete == Some(true)),
            ),
            observation.committed_paths.clone().unwrap_or_default(),
            observation.base_oid.clone(),
            observation.commits.clone().unwrap_or_default(),
        ),
        GitView::Unavailable { .. } | GitView::Error { .. } => {
            (false, None, None, Vec::new(), None, Vec::new())
        }
    };
    let singly_owned = row
        .workspace
        .as_ref()
        .is_some_and(|workspace| counts.get(workspace) == Some(&1));
    let (attributed_edits, edits_truncated) = attributed_edits(git);
    let worker = WhoWorker {
        agent: row.id.clone(),
        generation: row.generation,
        is_self: false,
        state: row.state,
        chat: row.chat,
        project: row.project.clone(),
        workspace: row.workspace.clone(),
        singly_owned,
        git_available: available,
        attribution_complete: available && dirty.is_some() && complete == Some(true),
        edits_truncated,
        attributed_edits,
        dirty: if singly_owned {
            truncate_paths(dirty.unwrap_or_default())
        } else {
            Vec::new()
        },
        committed_paths: if singly_owned {
            truncate_paths(committed)
        } else {
            Vec::new()
        },
        base_oid,
        claims,
        recent_history: if want_history { commits } else { Vec::new() },
    };
    Ok(worker)
}

/// Verified edits of the observation's generation whose paths are still
/// dirty, with a truncation flag when the observation or the `who` bound
/// cut the list.
fn attributed_edits(git: &GitView) -> (Vec<String>, bool) {
    let GitView::Data(observation) = git else {
        return (Vec::new(), false);
    };
    let dirty: HashSet<&str> = observation
        .dirty
        .as_ref()
        .map(|dirty| dirty_path_set(dirty))
        .unwrap_or_default();
    let mut attributed: Vec<String> = observation
        .edits
        .iter()
        .filter(|edit| observation.available && dirty.contains(edit.path.as_str()))
        .map(|edit| edit.path.clone())
        .collect();
    attributed.sort();
    attributed.dedup();
    let truncated = observation.edits_truncated || observation.edits.len() > MAX_WHO_PATHS;
    attributed.truncate(MAX_WHO_PATHS);
    (attributed, truncated)
}

/// Raw dirty files of one workspace for the shared section, first worker
/// wins: every in-scope owner sees the same cached snapshot.
fn record_workspace_dirty(
    workspace_dirty: &mut HashMap<String, Vec<String>>,
    workspace: Option<&str>,
    git: &GitView,
) {
    let GitView::Data(observation) = git else {
        return;
    };
    let (Some(workspace), Some(dirty)) = (workspace, observation.dirty.as_ref()) else {
        return;
    };
    workspace_dirty
        .entry(workspace.to_owned())
        .or_insert_with(|| truncate_paths(dirty_paths(dirty)));
}

/// Unattributed dirty files of shared checkouts with two or more in-scope
/// owners, under the shared response byte budget. Returns the entries and
/// whether the budget cut the list.
fn build_shared_workspaces(
    workers: &[WhoWorker],
    counts: &HashMap<String, i64>,
    workspace_dirty: &mut HashMap<String, Vec<String>>,
    encoded_bytes: &mut usize,
) -> Result<(Vec<WhoSharedWorkspace>, bool)> {
    let mut shared = Vec::new();
    let mut groups: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for worker in workers {
        let Some(workspace) = worker.workspace.as_deref() else {
            continue;
        };
        if counts.get(workspace).is_some_and(|owners| *owners > 1) {
            groups
                .entry(workspace)
                .or_default()
                .push(worker.agent.as_str());
        }
    }
    for (workspace, agents) in groups {
        if agents.len() < 2 {
            continue;
        }
        let entry = WhoSharedWorkspace {
            workspace: workspace.to_owned(),
            agents: agents.into_iter().map(str::to_owned).collect(),
            dirty: workspace_dirty.remove(workspace).unwrap_or_default(),
        };
        let row_bytes = serde_json::to_vec(&entry)
            .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode shared workspace"))?
            .len();
        if encoded_bytes.saturating_add(row_bytes + 1) > EVENT_RESPONSE_ENTRIES_MAX_BYTES {
            return Ok((shared, true));
        }
        *encoded_bytes += row_bytes + 1;
        shared.push(entry);
    }
    Ok((shared, false))
}
