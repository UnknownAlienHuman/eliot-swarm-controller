use eliot_core::api::{
    AgentSummary, BootCustody, UPDATE_HEALTH_MAX_SUBJECTS, UpdateBootHealth, UpdateHealthRequest,
    UpdateHealthResponse, UpdateProbeRequest, UpdateStartEvidence, UpdateStartState,
    UpdateStartSubject, UpdateStartSummary,
};
use serde::Serialize;
use std::{collections::BTreeMap, path::Path, time::Duration};
use tokio::{
    task::JoinSet,
    time::{Instant, sleep_until, timeout, timeout_at},
};

use super::{Failure, StoppedAgent};

const RPC: &str = "daemon.update.health";
const PROBE_RPC: &str = "daemon.update.probe";
const OBSERVE_FOR: Duration = Duration::from_secs(30);
const PROBE_FOR: Duration = Duration::from_secs(12);

pub(super) async fn readiness(path: &Path) -> Result<(String, bool), Failure> {
    let probe = timeout(
        Duration::from_secs(3),
        crate::cli::support::call_typed(path, RPC, &UpdateHealthRequest::ReadinessV1),
    )
    .await
    .map_err(|_| Failure::new(5, "daemon update readiness timed out"))?;
    match probe {
        Ok(UpdateHealthResponse::ReadinessV1 {
            admission,
            store_write_faulted,
        }) => Ok((admission, store_write_faulted)),
        Ok(_) => Err(Failure::for_read(eliot_client::unreadable_daemon_result(
            RPC,
        ))),
        Err(error) => Err(Failure::for_read(error)),
    }
}

pub(super) struct PreviousHealth {
    samples: Vec<UpdateStartSubject>,
    accepted: Vec<UpdateStartSubject>,
    fallback: Option<BTreeMap<String, i64>>,
}

#[derive(Serialize)]
pub(super) struct HealthReport {
    state: &'static str,
    source: &'static str,
    coverage_complete: bool,
    custody: BootCustody,
    requested: usize,
    omitted: usize,
    exclusions: serde_json::Value,
    evidence: Vec<UpdateStartEvidence>,
    previously_accepted: Vec<UpdateStartSubject>,
    summary: UpdateStartSummary,
}

impl HealthReport {
    pub(super) fn matching_refusal(&self) -> Option<&UpdateStartEvidence> {
        self.evidence.iter().find(|evidence| {
            evidence.deterministic_swarm_refusal()
                && self.previously_accepted.contains(&evidence.subject)
        })
    }

    pub(super) fn rollback_evidence_complete(&self) -> bool {
        self.coverage_complete
            && self.summary.total() == self.requested
            && self.summary.unknown == 0
            && self.summary.refused
                == self
                    .evidence
                    .iter()
                    .filter(|row| row.state == UpdateStartState::Refused)
                    .count()
    }

    pub(super) fn is_ready(&self) -> bool {
        self.state == "ready"
    }
}

fn summary_from_evidence(evidence: &[UpdateStartEvidence]) -> UpdateStartSummary {
    let mut summary = UpdateStartSummary::default();
    for row in evidence {
        match row.state {
            UpdateStartState::Ready => summary.ready += 1,
            UpdateStartState::NotDispatched => summary.not_dispatched += 1,
            UpdateStartState::Refused => summary.refused += 1,
            UpdateStartState::Unknown => summary.unknown += 1,
        }
    }
    summary
}

async fn read(
    path: &Path,
    request: &UpdateHealthRequest,
    deadline: Instant,
) -> Option<UpdateHealthResponse> {
    timeout_at(
        deadline,
        crate::cli::support::call_typed(path, RPC, request),
    )
    .await
    .ok()?
    .ok()
}

async fn probes(
    path: &Path,
    subjects: impl IntoIterator<Item = UpdateStartSubject>,
    deadline: Instant,
) -> Vec<UpdateStartEvidence> {
    let mut rest = subjects
        .into_iter()
        .take(UPDATE_HEALTH_MAX_SUBJECTS + eliot_core::api::SUPPORTED_HARNESSES.len());
    let mut tasks = JoinSet::new();
    let launch = |tasks: &mut JoinSet<_>, subject: UpdateStartSubject| {
        let path = path.to_owned();
        tasks.spawn(async move {
            match timeout_at(
                deadline,
                crate::cli::support::call_typed::<_, UpdateStartEvidence>(
                    &path,
                    PROBE_RPC,
                    &UpdateProbeRequest {
                        subject: subject.clone(),
                    },
                ),
            )
            .await
            {
                Ok(Ok(evidence)) if evidence.subject == subject => evidence,
                _ => UpdateStartEvidence {
                    subject,
                    state: UpdateStartState::Unknown,
                    pending: false,
                    code: None,
                    origin: None,
                    command_id: None,
                    message: None,
                },
            }
        });
    };
    for subject in rest.by_ref().take(8) {
        launch(&mut tasks, subject);
    }
    let mut evidence = Vec::new();
    while let Some(result) = tasks.join_next().await {
        if let Ok(result) = result {
            evidence.push(result);
        }
        if let Some(subject) = rest.next() {
            launch(&mut tasks, subject);
        }
    }
    evidence.sort_by(|a, b| a.subject.agent.cmp(&b.subject.agent));
    evidence
}

pub(super) async fn capture_previous(
    path: &Path,
    roster: &BTreeMap<String, AgentSummary>,
) -> PreviousHealth {
    let deadline = Instant::now() + PROBE_FOR;
    let live_generation = |agent: &AgentSummary| match agent.state {
        super::AgentState::Starting
        | super::AgentState::Idle
        | super::AgentState::Busy
        | super::AgentState::Waiting => Some(agent.generation),
        _ => None,
    };
    let Some(UpdateHealthResponse::Inventory {
        mut live,
        mut samples,
        truncated,
    }) = read(path, &UpdateHealthRequest::Inventory, deadline).await
    else {
        let at_drain = roster
            .values()
            .filter_map(|agent| Some((agent.id.clone(), live_generation(agent)?)))
            .collect();
        return PreviousHealth {
            samples: Vec::new(),
            accepted: Vec::new(),
            fallback: Some(at_drain),
        };
    };
    // A legacy daemon ranked all retained sessions. Only the live inventory
    // (or the full pre-drain roster beyond its cap) can vouch for a sample.
    samples.retain_mut(|sample| {
        if live.contains(sample) {
            return true;
        }
        if truncated
            && roster.get(&sample.agent).and_then(live_generation) == Some(sample.generation)
        {
            live.push(sample.clone());
            return true;
        }
        diag!(
            "Skipping update sample {} generation {} outside the live drain roster",
            sample.agent,
            sample.generation
        );
        // A terminal session could outrank a live one on the old daemon.
        let Some(replacement) = live.iter().find(|agent| agent.harness == sample.harness) else {
            return false;
        };
        *sample = replacement.clone();
        true
    });
    PreviousHealth {
        samples,
        accepted: probes(path, live, deadline)
            .await
            .into_iter()
            .filter(|row| row.state == UpdateStartState::Ready)
            .map(|row| row.subject)
            .collect(),
        fallback: None,
    }
}

// Only a fresh boot reply can distinguish an in-flight Agent from a settled
// unknown or missing evidence. Never infer this from a failed observation.
fn only_agent_recovery_pending(boot: &UpdateBootHealth) -> bool {
    let pending = boot
        .attempts
        .iter()
        .filter(|row| row.pending && row.state == UpdateStartState::Unknown)
        .count();
    !boot.finished
        && (boot.custody.pending > 0 || pending > 0)
        && boot.custody.retained == 0
        && boot.summary.total() == boot.requested
        && boot.summary.refused == 0
        && boot.summary.unknown == pending
}

pub(super) async fn assess_update(
    path: &Path,
    backup_id: &str,
    previous: PreviousHealth,
    stopped: &[StoppedAgent],
) -> HealthReport {
    let deadline = Instant::now() + OBSERVE_FOR;
    let (mut last_requested, mut last_attempts, mut last_summary) =
        (0, Vec::new(), UpdateStartSummary::default());
    let mut custody = BootCustody::default();
    let mut recovering = false;
    let (source, complete, requested, evidence, summary) = loop {
        let Some(UpdateHealthResponse::Boot(boot)) =
            read(path, &UpdateHealthRequest::Boot, deadline).await
        else {
            break (
                "boot_continuations",
                false,
                last_requested,
                last_attempts,
                last_summary,
            );
        };
        recovering = only_agent_recovery_pending(&boot);
        let UpdateBootHealth {
            finished,
            complete,
            requested,
            attempts,
            summary,
            custody: observed,
        } = boot;
        custody = observed;
        if recovering {
            // The daemon passed check_health. Keep the pending rows and
            // incomplete rollback coverage without waiting on native starts.
            break ("boot_continuations", false, requested, attempts, summary);
        }
        if finished {
            if !complete || requested > 0 {
                let summary = if summary.total() == 0 && requested > 0 {
                    summary_from_evidence(&attempts)
                } else {
                    summary
                };
                break ("boot_continuations", complete, requested, attempts, summary);
            }
            let probe_deadline = Instant::now() + PROBE_FOR;
            // Use the same subjects the previous daemon selected. When it
            // lacked the API, collect candidate evidence without a baseline.
            let samples = if let Some(at_drain) = previous.fallback {
                let Some(UpdateHealthResponse::Inventory { mut samples, .. }) =
                    read(path, &UpdateHealthRequest::Inventory, probe_deadline).await
                else {
                    break (
                        "readiness_probes",
                        false,
                        0,
                        Vec::new(),
                        UpdateStartSummary::default(),
                    );
                };
                samples.retain(|sample| at_drain.get(&sample.agent) == Some(&sample.generation));
                samples
            } else {
                previous.samples
            };
            let count = samples.len();
            // The exact generations this update stopped are covered by the
            // separate continuation readback. A probe would race their Resume.
            let (retired, samples): (Vec<_>, Vec<_>) = samples.into_iter().partition(|sample| {
                stopped.iter().any(|agent| {
                    agent.stop_confirmed
                        && agent.agent.id == sample.agent
                        && agent.agent.generation == sample.generation
                })
            });
            let mut evidence = probes(path, samples, probe_deadline).await;
            evidence.extend(retired.into_iter().map(|subject| {
                UpdateStartEvidence {
                    subject,
                    state: UpdateStartState::NotDispatched,
                    pending: false,
                    code: None,
                    origin: None,
                    command_id: None,
                    message: Some(
                        "Generation stopped by this update. Continuation is read back separately."
                            .to_owned(),
                    ),
                }
            }));
            evidence.sort_by(|a, b| a.subject.agent.cmp(&b.subject.agent));
            let summary = summary_from_evidence(&evidence);
            break (
                "readiness_probes",
                evidence.len() == count,
                count,
                evidence,
                summary,
            );
        }
        last_requested = requested;
        last_attempts = attempts;
        last_summary = summary;
        sleep_until((Instant::now() + Duration::from_millis(200)).min(deadline)).await;
    };
    // Keep drain diagnostics out of the attempt totals used for rollback.
    let exclusions = eliot_daemon::operator::update_readiness_exclusions(path, backup_id)
        .unwrap_or_else(|error| serde_json::json!({"unavailable": error.code.as_str()}));
    let mut result = HealthReport {
        state: "unknown",
        source,
        coverage_complete: complete,
        custody,
        requested,
        omitted: requested.saturating_sub(evidence.len()),
        exclusions,
        evidence,
        previously_accepted: previous.accepted,
        summary,
    };
    if result.matching_refusal().is_some() {
        result.state = if result.rollback_evidence_complete() {
            "deterministic_refusal"
        } else {
            "incomplete_refusal_evidence"
        };
    } else if recovering
        || (complete
            && result.summary.total() == result.requested
            && result.summary.unknown == 0
            && result.summary.refused == 0)
    {
        result.state = "ready";
    }
    result
}
