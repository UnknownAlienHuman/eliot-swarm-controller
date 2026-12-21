//! Swarm's own post-update harness check (#932 item 3).
//!
//! When the installed version of a harness changes, the daemon runs one short
//! scenario for that harness and version on a daemon-owned isolated Agent: a
//! root chat with no project, carrying the check's harness and installed
//! version in its frozen snapshot. The scenario runs launch, a turn with a
//! tool call, steer, stop and resume on the cheapest configured model for the
//! harness, inside a hard wall-clock budget, and never touches production
//! Agents, worktrees or the Owner's harness sessions.
//!
//! A new installed version is always accepted and marked "not checked"; it is
//! never refused. At most two attempts are reserved per harness and version. On
//! a confirmed failure, automatic routing stops choosing that harness until a later check
//! passes; explicit Owner launches bypass routing and still work. The result
//! goes to the Owner inbox through the `harness_check` projection.

use super::*;
use crate::common::OrJsonError;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;
use tokio::sync::watch;

/// Scenario-drive result. `CheckEnd` is declared below; the alias keeps
/// drive signatures exact while the shared `Result` alias stays single-param.
type CheckResult<T> = std::result::Result<T, CheckEnd>;

/// One admitted check scenario: the claim is held in Store until the drive
/// records its outcome.
pub(crate) struct HarnessCheckWork {
    agent_id: String,
    harness: String,
    version: String,
    profile: String,
    profile_digest: [u8; 32],
    launch_command_id: String,
    send_command_id: String,
    deadline: Instant,
}

/// Bounded stop/cleanup wait inside a check drive.
const CHECK_CLEANUP_WAIT: Duration = Duration::from_secs(5);
/// How long the drive waits for the scenario turn to start before steering.
const CHECK_STEER_ARM_WAIT: Duration = Duration::from_secs(30);
const CLEANUP_CANDIDATE_PAGE: usize = 64;

/// A pass can span maintenance ticks. A failed cleanup is retried on the
/// next pass without blocking checks of later IDs in this pass.
#[derive(Default)]
pub(crate) struct HarnessCheckCleanupScan {
    after: Option<String>,
    found: bool,
}

impl HarnessCheckCleanupScan {
    fn page(&mut self, store: &eliot_store::Store, max: usize) -> Result<Option<Vec<String>>> {
        let (page, cursor, more) =
            store.list_harness_check_agents(self.after.as_deref(), CLEANUP_CANDIDATE_PAGE)?;
        let mut orphans: Vec<_> = page
            .into_iter()
            // A retained native subtree needs Owner consent, not another
            // periodic automatic delete attempt or an orphan admission block.
            .filter(|agent| !super::cleanup::needs_owner_native_subtree(agent))
            .map(|agent| agent.id)
            .collect();
        self.found |= !orphans.is_empty();
        if orphans.len() > max {
            orphans.truncate(max);
            self.after = orphans.last().cloned();
        } else if more {
            self.after = cursor;
        } else {
            self.after = None;
            let found = std::mem::take(&mut self.found);
            return Ok(found.then_some(orphans));
        }
        Ok(Some(orphans))
    }
}

impl Router {
    /// The PluginHost owns live generations; the retained Stop and Resume
    /// receipts own interrupted handoffs.
    async fn maintain_harness_upgrades(&self) -> Result<()> {
        let owned = self.inner.plugin_host.live_source_generations();
        for keys in owned.chunks(CLEANUP_CANDIDATE_PAGE) {
            if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                return Ok(());
            }
            let keys = keys.to_vec();
            let live = self
                .read_snapshot(move |store| {
                    Ok(keys
                        .into_iter()
                        .filter_map(|(id, generation)| match store.get_agent(&id) {
                            Ok(Some(agent)) if agent.generation == generation => {
                                Some((id, Ok(agent)))
                            }
                            Ok(_) => None,
                            Err(error) => Some((id, Err(error))),
                        })
                        .collect::<Vec<_>>())
                })
                .await?;
            for (id, agent) in live {
                if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                    return Ok(());
                }
                let result = match agent {
                    Ok(agent) => self.advance_harness_upgrade(&agent, None).await,
                    Err(error) => Err(error),
                };
                self.report_harness_upgrade_error(&id, result);
            }
        }

        let mut after = None;
        loop {
            let (next, exhausted, candidates) = self
                .read_snapshot(move |store| {
                    let (page, truncated) = store.list_harness_upgrade_resume_agents(
                        after.as_deref(),
                        CLEANUP_CANDIDATE_PAGE,
                    )?;
                    let next = page.last().map(|agent| agent.id.clone());
                    let exhausted = page.len() < CLEANUP_CANDIDATE_PAGE && !truncated;
                    let candidates = page
                        .into_iter()
                        .filter_map(|agent| match store.pending_harness_upgrade_resume(&agent) {
                            Ok(None) => None,
                            Ok(Some(resume)) => Some((agent, Ok(resume))),
                            Err(error) => Some((agent, Err(error))),
                        })
                        .collect::<Vec<_>>();
                    Ok((next, exhausted, candidates))
                })
                .await?;
            after = next;
            for (agent, resume) in candidates {
                if self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
                    return Ok(());
                }
                let result = match resume {
                    Ok(resume) => self.advance_harness_upgrade(&agent, Some(&resume)).await,
                    Err(error) => Err(error),
                };
                self.report_harness_upgrade_error(&agent.id, result);
            }
            if exhausted || after.is_none() {
                return Ok(());
            }
        }
    }

    fn report_harness_upgrade_error(&self, agent: &str, result: Result<()>) {
        if let Err(error) = result {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "harness.upgrade_deferred",
                &[("agent", agent)],
                Some(&error),
            );
        }
    }

    async fn advance_harness_upgrade(&self, agent: &Agent, resume: Option<&str>) -> Result<()> {
        let admission = if let Some(resume_id) = resume {
            let mut store = self.inner.store.admission().await;
            self.check_command_admission_mode("resume")?;
            let Some(current) = store.get_agent(&agent.id)? else {
                return Ok(());
            };
            if current.generation != agent.generation
                || store.pending_harness_upgrade_resume(&current)?.as_deref() != Some(resume_id)
            {
                return Ok(());
            }
            let mut request = SubmitCommand::new(resume_id.to_owned(), "resume");
            request.target = Some(current.id);
            request.expected_generation = Some(current.generation);
            let admission =
                store.submit(eliot_store::HARNESS_UPGRADE_PRINCIPAL, request, now_ms())?;
            self.publish_locked(&admission.events);
            Some(admission)
        } else if agent.state == AgentState::Idle
            && agent.active_turn.is_none()
            && !agent.archived
            && self
                .inner
                .plugin_host
                .controls_generation(&agent.id, agent.generation)
        {
            let Some(binding) = self.qualified_resume_executable(agent, false).await? else {
                return Ok(());
            };
            let mut store = self.inner.store.admission().await;
            self.check_command_admission_mode("stop")?;
            let admission = store.submit_harness_upgrade_stop(agent, &binding, now_ms())?;
            if let Some(admission) = &admission {
                self.publish_locked(&admission.events);
            }
            admission
        } else {
            None
        };
        if let Some(admission) = admission
            && admission.is_new
            && command_needs_worker(&admission.command)
        {
            self.schedule_admission(&admission);
            self.signal_progress();
        }
        Ok(())
    }

    /// Refresh the Store from the observed installation and admit one due
    /// check after interrupted Agents have been cleaned up.
    pub(crate) async fn maintain_harness_checks(
        &self,
        available: usize,
        inventory: &crate::adhoc::CheckInventory,
        cleanup_scan: &mut HarnessCheckCleanupScan,
        recover_claims: &mut bool,
    ) -> Result<(Vec<HarnessCheckWork>, Vec<String>)> {
        if available == 0 || self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            return Ok((Vec::new(), Vec::new()));
        }
        self.maintain_harness_upgrades().await?;
        let now = now_ms();
        // The worker owns all drives. Spare capacity is not proof that its
        // surviving claims are interrupted; recover only when none are live.
        if *recover_claims && available == eliot_core::HARNESS_CHECK_BATCH_LIMIT {
            let released = self
                .inner
                .store
                .release_interrupted_harness_checks(now)
                .await?;
            *recover_claims = false;
            if !released.is_empty() {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "harness.check_claim_released",
                    &[("harness", released.join(",").as_str())],
                    None,
                );
            }
        }
        for harness in eliot_core::api::harness::SUPPORTED_HARNESSES {
            if let Some(candidate) = inventory.candidate(harness) {
                // A version change can restore a prior pass without running a check.
                let mut store = self.inner.store.admission().await;
                let blocked = store.harness_check_blocks_automatic(harness)?;
                store.note_harness_installed(harness, candidate.version.as_deref(), now)?;
                if blocked && !store.harness_check_blocks_automatic(harness)? {
                    self.signal_launch_wake();
                }
            }
        }
        let due = {
            let store = self.inner.store.readers().snapshot()?;
            if let Some(orphans) =
                cleanup_scan.page(&store, available.min(eliot_core::HARNESS_CHECK_BATCH_LIMIT))?
            {
                return Ok((Vec::new(), orphans));
            }
            store.due_harness_checks(now, usize::MAX)?
        };
        let mut started = Vec::with_capacity(due.len());
        for (harness, version) in due {
            if started.len() >= available.min(eliot_core::HARNESS_CHECK_BATCH_LIMIT) {
                break;
            }
            let Some(candidate) = inventory.candidate(&harness) else {
                continue;
            };
            let deferred = if HarnessCapabilities::of(&harness).defer_harness_check {
                Some(eliot_core::NOT_CHECKED_ROUTE_UNAVAILABLE)
            } else {
                None
            };
            let profile = deferred
                .is_none()
                .then(|| self.cheapest_harness_profile(&harness))
                .flatten();
            let Some(profile) = profile else {
                let reason = deferred.unwrap_or(eliot_core::NOT_CHECKED_NO_CHEAP_PROFILE);
                self.inner
                    .store
                    .defer_harness_check_profile(&harness, reason, now)
                    .await?;
                continue;
            };
            let claimed = {
                let mut store = self.inner.store.admission().await;
                if super::auth_login::supports_login(&harness)
                    && store.harness_auth_held(&harness)?
                {
                    continue;
                }
                store.claim_harness_check(&harness, &version, &profile, now)?
            };
            if !claimed {
                continue;
            }
            // Rearm at the durable claim, before either spawn or settlement.
            // Even an unrecorded preflight outcome then reaches recovery.
            *recover_claims = true;
            match self
                .start_harness_check(&harness, &version, &profile, candidate)
                .await
            {
                Ok(work) => started.push(work),
                Err((error, step)) => {
                    self.defer_harness_check(&harness, &version, &profile, step, &error)
                        .await;
                }
            }
        }
        Ok((started, Vec::new()))
    }

    fn cheapest_harness_profile(&self, harness: &str) -> Option<String> {
        crate::config::profile_names_for_harness(&self.inner.data_root, harness)
            .into_iter()
            .filter_map(|name| {
                let snapshot = self.resolve_profile_cached(&name).ok()?;
                if snapshot.get("harness").and_then(Value::as_str)? != harness {
                    return None;
                }
                Some((check_model_rank(&snapshot)?, name))
            })
            .min()
            .map(|(_, name)| name)
    }

    /// Admit the scenario launch for an already-claimed version. Failures
    /// carry the step to record: profile selection or launch.
    async fn start_harness_check(
        &self,
        harness: &str,
        version: &str,
        profile: &str,
        candidate: &eliot_core::api::HarnessCandidate,
    ) -> std::result::Result<HarnessCheckWork, (Box<Error>, &'static str)> {
        let snapshot = self.resolve_profile_cached(profile).map_err(|error| {
            (
                Box::new(Error::new(
                    error.code,
                    format!(
                        "harness check profile {profile} stopped resolving: {}",
                        error.message
                    ),
                )),
                "select_profile",
            )
        })?;
        if snapshot.get("harness").and_then(Value::as_str) != Some(harness) {
            return Err((
                Box::new(Error::new(
                    ErrorCode::Invalid,
                    "harness check profile changed its harness after selection",
                )),
                "select_profile",
            ));
        }
        let mut request = SubmitCommand::new(ulid::Ulid::generate().to_string(), "launch");
        request.args = json!({
            "profile": profile,
            "chat": true,
            "text": eliot_core::HARNESS_CHECK_TOOL_PROMPT,
        });
        // A daemon-owned root chat with no project, registered workspace,
        // sources, or user task. The model can only affect its private chat
        // directory. Hermetic like a provider probe, except the scenario
        // needs one native tool call, so MCP stays minimal while native
        // tools stay available.
        authorize_command(&Principal::Owner, &mut request)
            .map_err(|error| (Box::new(error), "launch"))?;
        let prepared = self
            .prepare_submission_with_routing(
                request,
                &Principal::Owner,
                false,
                super::SubmissionScope::Verify,
                routing::LaunchRouting {
                    harness_check_candidate: Some(candidate),
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| (Box::new(error), "launch"))?;
        let snapshot = prepared
            .request
            .args
            .get("profile_snapshot")
            .ok_or_else(|| {
                (
                    Box::new(Error::new(
                        ErrorCode::SourceIntegrity,
                        "harness check launch lost its frozen profile snapshot",
                    )),
                    "launch",
                )
            })?;
        if snapshot.get("harness").and_then(Value::as_str) != Some(harness) {
            return Err((
                Box::new(Error::new(
                    ErrorCode::Unsupported,
                    "harness check harness changed during preparation",
                )),
                "launch",
            ));
        }
        let profile_digest = eliot_core::canonical_json_sha256(snapshot).map_err(|_| {
            (
                Box::new(Error::new(
                    ErrorCode::Internal,
                    "the check profile could not be hashed",
                )),
                "launch",
            )
        })?;
        let refusal = self
            .inner
            .store
            .read(|reader| reader.routing_refusal(profile, harness, snapshot, None))
            .map_err(|error| (Box::new(error), "launch"))?;
        if let Some(error) = refusal
            && error.code == ErrorCode::ProviderHeld
        {
            return Err((Box::new(error), "launch"));
        }
        let admission = self
            .admit_prepared_owner_submission(prepared)
            .await
            .map_err(|error| (Box::new(error), "launch"))?;
        let send = admission.linked_command.as_ref().ok_or_else(|| {
            (
                Box::new(Error::new(
                    ErrorCode::SourceIntegrity,
                    "harness check launch did not admit its linked SEND",
                )),
                "launch",
            )
        })?;
        let agent_id = send.target.clone().ok_or_else(|| {
            (
                Box::new(Error::new(
                    ErrorCode::SourceIntegrity,
                    "harness check SEND has no Agent target",
                )),
                "launch",
            )
        })?;
        Ok(HarnessCheckWork {
            agent_id,
            harness: harness.to_owned(),
            version: version.to_owned(),
            profile: profile.to_owned(),
            profile_digest,
            launch_command_id: admission.command.id,
            send_command_id: send.id.clone(),
            deadline: Instant::now() + Duration::from_secs(eliot_core::HARNESS_CHECK_TIMEOUT_SECS),
        })
    }

    /// Launch preparation has no native failure evidence. Retry it inside
    /// the same version's budget. A preflight hold spent no model attempt.
    async fn defer_harness_check(
        &self,
        harness: &str,
        version: &str,
        profile: &str,
        step: &str,
        error: &Error,
    ) {
        self.note_harness_auth_required(harness, Some(error.code.as_str()))
            .await;
        let result = self
            .inner
            .store
            .record_harness_check_failure(
                harness,
                version,
                profile,
                eliot_store::HarnessCheckFailure {
                    step,
                    message: &check_error_text(error),
                    key: None,
                    quota: eliot_core::is_quota_refusal(error.code.as_str()),
                    preflight: true,
                    auth_pending: error.code == ErrorCode::AuthRequired
                        && super::auth_login::supports_login(harness),
                },
            )
            .await;
        crate::logging::record(
            &self.secret_policy_snapshot(),
            "harness.check_preflight_deferred",
            &[("method", step)],
            Some(result.as_ref().err().unwrap_or(error)),
        );
    }

    /// Drive one admitted scenario to its recorded outcome, then delete its
    /// Agent. Restart maintenance releases interrupted claims before admitting another run.
    pub(crate) async fn drive_harness_check(
        &self,
        work: HarnessCheckWork,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let result = self.run_check_scenario(&work, &mut shutdown).await;
        let result = if *shutdown.borrow() || self.inner.mode.load(Ordering::SeqCst) != MODE_OPEN {
            Err(CheckEnd::Shutdown)
        } else {
            result
        };
        let now = now_ms();
        match &result {
            Ok(()) => {
                let mut store = self.inner.store.admission().await;
                if let Err(error) = store.record_harness_check_passed(
                    &work.harness,
                    &work.version,
                    &work.profile,
                    now,
                ) {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "daemon.harness_check_pass_unrecorded",
                        &[("harness", work.harness.as_str())],
                        Some(&error),
                    );
                } else {
                    self.signal_launch_wake();
                }
            }
            Err(CheckEnd::Shutdown) => {}
            Err(CheckEnd::Step { step, error }) => {
                self.record_drive_failure(&work, step, error).await;
            }
        }
        if let Err(error) = self
            .cleanup_harness_check_agent(&work.agent_id, &mut shutdown)
            .await
        {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.harness_check_cleanup_pending",
                &[("agent", &work.agent_id)],
                Some(&error),
            );
        }
        match result {
            Ok(()) => {
                crate::logging::record(
                    &self.secret_policy_snapshot(),
                    "harness.check_passed",
                    &[("harness", work.harness.as_str())],
                    None,
                );
                Ok(())
            }
            Err(CheckEnd::Shutdown) => Ok(()),
            Err(CheckEnd::Step { step, error }) => Err(Error::new(
                error.code,
                format!(
                    "harness {} self-check failed at {step}: {}",
                    work.harness, error.message
                ),
            )),
        }
    }

    /// Block only when a second exact attempt repeats an attributable
    /// refusal. Transport, timeouts and unclassified errors stay inconclusive.
    async fn record_drive_failure(&self, work: &HarnessCheckWork, step: &str, error: &Error) {
        self.note_harness_auth_required(&work.harness, Some(error.code.as_str()))
            .await;
        let quota = eliot_core::is_quota_refusal(error.code.as_str())
            || self.check_held_for_drive(work).await;
        let attributable = error.code == ErrorCode::ModelNotFound
            || (error.origin == Some(eliot_core::FailureOrigin::Harness)
                && matches!(error.code.as_str(), "unsupported" | "native_protocol"));
        let key = (!quota && attributable)
            .then(|| json!([step, error.code, work.profile_digest]).to_string());
        let record = self
            .inner
            .store
            .record_harness_check_failure(
                &work.harness,
                &work.version,
                &work.profile,
                eliot_store::HarnessCheckFailure {
                    step,
                    message: &check_error_text(error),
                    key: key.as_deref(),
                    quota,
                    preflight: false,
                    auth_pending: error.code == ErrorCode::AuthRequired
                        && super::auth_login::supports_login(&work.harness),
                },
            )
            .await;
        if let Err(record_error) = record {
            crate::logging::record(
                &self.secret_policy_snapshot(),
                "daemon.harness_check_failure_unrecorded",
                &[("harness", work.harness.as_str())],
                Some(&record_error),
            );
        }
    }

    /// True when the check profile's provider scope is currently held: a
    /// mid-run turn failure under a fresh hold is quota, not harness failure.
    /// The probe time stays empty so the read binds no SEND.
    async fn check_held_for_drive(&self, work: &HarnessCheckWork) -> bool {
        let snapshot = match self.resolve_profile_cached(&work.profile) {
            Ok(snapshot) => snapshot,
            Err(_) => return false,
        };
        self.inner
            .store
            .read(|reader| reader.routing_refusal(&work.profile, &work.harness, &snapshot, None))
            .ok()
            .flatten()
            .is_some_and(|refusal| refusal.code == ErrorCode::ProviderHeld)
    }

    /// The five scenario steps after launch: tool-call turn, steer, stop,
    /// resume. Each step waits inside the run's hard budget.
    async fn run_check_scenario(
        &self,
        work: &HarnessCheckWork,
        shutdown: &mut watch::Receiver<bool>,
    ) -> CheckResult<()> {
        self.wait_for_check_command(
            &work.launch_command_id,
            "launch",
            true,
            shutdown,
            work.deadline,
        )
        .await?
        .ok_or(CheckEnd::Shutdown)?;
        // Steer needs a live turn: submit the steer as soon as the scenario
        // turn starts, while the Agent is still busy or waiting.
        let steer_id = self
            .submit_check_steer(work, shutdown)
            .await?
            .ok_or(CheckEnd::Shutdown)?;
        // The scenario turn must succeed and actually use a tool.
        let (_, turn) = self
            .wait_for_check_command(
                &work.send_command_id,
                "turn_with_tool_call",
                false,
                shutdown,
                work.deadline,
            )
            .await?
            .ok_or(CheckEnd::Shutdown)?;
        let turn = turn.ok_or_else(|| {
            CheckEnd::fail(
                "turn_with_tool_call",
                ErrorCode::Unknown,
                "harness check SEND left no provable turn outcome",
            )
        })?;
        let calls = {
            let store = self.inner.store.readers().snapshot().map_err(|error| {
                CheckEnd::fail("turn_with_tool_call", error.code, *error.message)
            })?;
            check_turn_verdict(&store, &turn, "turn_with_tool_call")?;
            store
                .turn_tool_calls(&work.agent_id, turn.generation, &turn.turn_id)
                .map_err(|error| {
                    CheckEnd::fail("turn_with_tool_call", error.code, *error.message)
                })?
        };
        if calls < 1 {
            return Err(CheckEnd::fail(
                "turn_with_tool_call",
                ErrorCode::HarnessVendor,
                "the harness completed the scenario turn without a tool call",
            ));
        }
        // The steer must have applied to the live turn.
        self.wait_for_check_command(&steer_id, "steer", true, shutdown, work.deadline)
            .await?
            .ok_or(CheckEnd::Shutdown)?;
        // Stop the scenario Agent, then resume it for a final turn.
        let agent = self.check_agent(&work.agent_id).await?;
        let stop = self
            .submit_check_control(
                "stop",
                &work.agent_id,
                agent.generation,
                None,
                shutdown,
                work.deadline,
            )
            .await?
            .ok_or(CheckEnd::Shutdown)?;
        self.wait_for_check_command(&stop.command.id, "stop", true, shutdown, work.deadline)
            .await?
            .ok_or(CheckEnd::Shutdown)?;
        let resume = self
            .submit_check_control(
                "resume",
                &work.agent_id,
                agent.generation,
                Some(eliot_core::HARNESS_CHECK_RESUME_TEXT),
                shutdown,
                work.deadline,
            )
            .await?
            .ok_or(CheckEnd::Shutdown)?;
        self.wait_for_check_command(&resume.command.id, "resume", true, shutdown, work.deadline)
            .await?
            .ok_or(CheckEnd::Shutdown)?;
        let send = resume.linked_command.ok_or_else(|| {
            CheckEnd::fail(
                "resume",
                ErrorCode::SourceIntegrity,
                "harness check resume did not admit its linked SEND",
            )
        })?;
        let (_, resumed) = self
            .wait_for_check_command(&send.id, "resume", false, shutdown, work.deadline)
            .await?
            .ok_or(CheckEnd::Shutdown)?;
        let resumed = resumed.ok_or_else(|| {
            CheckEnd::fail(
                "resume",
                ErrorCode::Unknown,
                "harness check resume left no provable turn outcome",
            )
        })?;
        let store = self
            .inner
            .store
            .readers()
            .snapshot()
            .map_err(|error| CheckEnd::fail("resume", error.code, *error.message))?;
        check_turn_verdict(&store, &resumed, "resume")?;
        Ok(())
    }

    /// The live check Agent, or a step failure when it disappeared.
    async fn check_agent(&self, agent_id: &str) -> CheckResult<Agent> {
        self.inner
            .store
            .read(|store| store.get_agent(agent_id))
            .map_err(|error| CheckEnd::fail("launch", error.code, *error.message))
            .and_then(|agent| {
                agent.ok_or_else(|| {
                    CheckEnd::fail(
                        "launch",
                        ErrorCode::Unknown,
                        "harness check Agent disappeared",
                    )
                })
            })
    }

    /// Submit one targeted control (steer, stop, resume) for the check Agent.
    /// Returns `None` on daemon shutdown before admission.
    async fn submit_check_control(
        &self,
        verb: &str,
        agent_id: &str,
        generation: i64,
        text: Option<&str>,
        shutdown: &mut watch::Receiver<bool>,
        deadline: Instant,
    ) -> CheckResult<Option<Admission>> {
        let step = verb_step(verb);
        if *shutdown.borrow() {
            return Ok(None);
        }
        if Instant::now() >= deadline {
            return Err(CheckEnd::fail(
                step,
                ErrorCode::Timeout,
                "harness check exceeded its time budget",
            ));
        }
        let mut command = SubmitCommand::new(ulid::Ulid::generate().to_string(), verb);
        command.target = Some(agent_id.to_owned());
        command.expected_generation = Some(generation);
        if let Some(text) = text {
            command.args = json!({"text": text});
        }
        let prepared = self
            .prepare_submission(command, &Principal::Owner)
            .await
            .map_err(|error| CheckEnd::fail(step, error.code, *error.message))?;
        if *shutdown.borrow() {
            return Ok(None);
        }
        let admission = self
            .admit_prepared_owner_submission(prepared)
            .await
            .map_err(|error| CheckEnd::fail(step, error.code, *error.message))?;
        Ok(Some(admission))
    }

    /// Submit the scenario steer as soon as the SEND binds a live turn.
    /// Native turn events do not always wake the daemon promptly, so the arm
    /// polls on a short interval instead of waiting for progress. A `bad_state`
    /// rejection re-reads the Agent rather than matching message text: a turn
    /// that ended in the gap reads as terminal SEND and fails the step, while
    /// a still-live turn retries inside the arm window. Returns `None` on
    /// shutdown.
    async fn submit_check_steer(
        &self,
        work: &HarnessCheckWork,
        shutdown: &mut watch::Receiver<bool>,
    ) -> CheckResult<Option<String>> {
        let arm_by = Instant::now() + CHECK_STEER_ARM_WAIT;
        loop {
            if *shutdown.borrow() {
                return Ok(None);
            }
            if Instant::now() >= arm_by.min(work.deadline) {
                return Err(CheckEnd::fail(
                    "steer",
                    ErrorCode::HarnessVendor,
                    "the harness started no live turn to steer",
                ));
            }
            let live = {
                let store = self.inner.store.readers().snapshot().map_err(|error| {
                    CheckEnd::fail("turn_with_tool_call", error.code, *error.message)
                })?;
                let agent = store
                    .get_agent(&work.agent_id)
                    .map_err(|error| {
                        CheckEnd::fail("turn_with_tool_call", error.code, *error.message)
                    })?
                    .ok_or_else(|| {
                        CheckEnd::fail(
                            "turn_with_tool_call",
                            ErrorCode::Unknown,
                            "harness check Agent disappeared",
                        )
                    })?;
                let send = store
                    .get_command(&work.send_command_id)
                    .map_err(|error| {
                        CheckEnd::fail("turn_with_tool_call", error.code, *error.message)
                    })?
                    .ok_or_else(|| {
                        CheckEnd::fail(
                            "turn_with_tool_call",
                            ErrorCode::Unknown,
                            "harness check SEND disappeared",
                        )
                    })?;
                if agent.active_turn.is_some() {
                    true
                } else if send.state.is_terminal() {
                    if send.state != CommandState::Applied {
                        return Err(check_command_failure(&send, "turn_with_tool_call"));
                    }
                    if let (Some(generation), Some(turn_id)) =
                        (send.generation, send.turn_id.as_deref())
                        && let Some(turn) = store
                            .get_turn(&work.agent_id, generation, turn_id)
                            .map_err(|error| {
                                CheckEnd::fail("turn_with_tool_call", error.code, *error.message)
                            })?
                    {
                        check_turn_verdict(&store, &turn, "turn_with_tool_call")?;
                    }
                    return Err(CheckEnd::fail(
                        "steer",
                        ErrorCode::HarnessVendor,
                        "the scenario turn ended before the steer was accepted",
                    ));
                } else {
                    false
                }
            };
            if live {
                match self
                    .submit_check_control(
                        "steer",
                        &work.agent_id,
                        self.check_agent(&work.agent_id).await?.generation,
                        Some(eliot_core::HARNESS_CHECK_STEER_TEXT),
                        shutdown,
                        work.deadline,
                    )
                    .await
                {
                    Ok(Some(admission)) => return Ok(Some(admission.command.id)),
                    // Shutdown, or the turn ended between the sighting and
                    // admission: re-read on the next pass instead of matching
                    // message text.
                    Ok(None) => continue,
                    Err(CheckEnd::Step { error, .. }) if error.code == ErrorCode::BadState => {
                        continue;
                    }
                    Err(other) => return Err(other),
                }
            }
            #[expect(
                clippy::disallowed_methods,
                reason = "This bounded arm poll is owned by the surrounding check run."
            )]
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Wait for one check command inside the run budget. With
    /// `command_settles`, a terminal command ends the wait even while its
    /// turn still runs (steer, stop, resume); otherwise the bound turn's
    /// outcome rules (SEND). Failures carry `step`. Returns `None` on
    /// shutdown.
    async fn wait_for_check_command(
        &self,
        command_id: &str,
        step: &'static str,
        command_settles: bool,
        shutdown: &mut watch::Receiver<bool>,
        deadline: Instant,
    ) -> CheckResult<Option<(Command, Option<Turn>)>> {
        let mut progress = self.inner.progress.subscribe();
        // The native reader commits turn completion directly to the bus.
        // Subscribe before reading Store so completion cannot race the wait.
        let mut events = self.inner.bus.subscribe();
        loop {
            if *shutdown.borrow() {
                return Ok(None);
            }
            let _ = *progress.borrow_and_update();
            let marks = self.wait_unknown_marks().await;
            let readback = {
                let store = self
                    .inner
                    .store
                    .readers()
                    .snapshot()
                    .map_err(|error| CheckEnd::fail(step, error.code, *error.message))?;
                let Some(command) = store
                    .get_command(command_id)
                    .map_err(|error| CheckEnd::fail(step, error.code, *error.message))?
                else {
                    return Err(CheckEnd::fail(
                        step,
                        ErrorCode::Unknown,
                        "harness check command disappeared",
                    ));
                };
                if command.state == CommandState::Unknown || marks.causes.contains_key(&command.id)
                {
                    return Err(check_command_failure(&command, step));
                }
                if command.state.is_terminal() && command.state != CommandState::Applied {
                    return Err(check_command_failure(&command, step));
                }
                if command_settles && command.state.is_terminal() {
                    (command, None)
                } else {
                    let turn = if let (Some(agent), Some(generation), Some(turn_id)) = (
                        command.target.as_deref(),
                        command.generation,
                        command.turn_id.as_deref(),
                    ) {
                        let fetched = store
                            .get_turn(agent, generation, turn_id)
                            .map_err(|error| CheckEnd::fail(step, error.code, *error.message))?;
                        // A turn the SEND completed with a definite outcome is
                        // provable even when a later foreign command (like the
                        // scenario steer) sits unsettled on the same turn: the
                        // foreign command cannot un-complete it. Anything less
                        // than Applied-plus-definite keeps the unknown mask.
                        if !command_settles
                            && command.state == CommandState::Applied
                            && fetched.as_ref().is_some_and(|turn| {
                                !matches!(
                                    Self::turn_entry_status(turn),
                                    "still_running" | "unknown"
                                )
                            })
                        {
                            fetched
                        } else {
                            let turn_ids = [turn_id.to_owned()];
                            if store
                                .turns_with_unknown_commands(
                                    agent,
                                    generation,
                                    &turn_ids,
                                    &marks.memory,
                                )
                                .map_err(|error| CheckEnd::fail(step, error.code, *error.message))?
                                .contains(turn_id)
                            {
                                return Err(CheckEnd::fail(
                                    step,
                                    ErrorCode::Unknown,
                                    "harness check turn outcome is unknown",
                                ));
                            }
                            fetched
                        }
                    } else {
                        None
                    };
                    (command, turn)
                }
            };
            let (command, turn) = readback;
            if let Some(turn) = turn.as_ref() {
                match Self::turn_entry_status(turn) {
                    "still_running" => {}
                    _ => return Ok(Some((command, Some(turn.clone())))),
                }
            } else if command.state.is_terminal() {
                return Ok(Some((command, None)));
            }
            if Instant::now() >= deadline {
                return Err(CheckEnd::fail(
                    step,
                    ErrorCode::Timeout,
                    "harness check exceeded its time budget",
                ));
            }
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => {}
                completion = async {
                    loop {
                        match events.recv().await {
                            Ok(event) if event.agent != command.target || event.kind != "turn.completed" => {}
                            result => break result,
                        }
                    }
                }, if !command_settles => {
                    if matches!(completion, Err(broadcast::error::RecvError::Closed)) {
                        return Err(CheckEnd::fail(step, ErrorCode::Unavailable, "harness check event bus closed"));
                    }
                }
                changed = progress.changed() => {
                    if changed.is_err() {
                        return Err(CheckEnd::fail(step, ErrorCode::Unavailable, "harness check progress closed"));
                    }
                }
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(None);
                    }
                }
            }
        }
    }

    /// Always attempt cleanup after a driven check: stop a live Agent, then
    /// delete it through the ordinary Owner path.
    pub(crate) async fn retry_harness_check_cleanup(
        &self,
        agent_id: &str,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let result = self
            .cleanup_harness_check_agent(agent_id, &mut shutdown)
            .await;
        let code = if result.is_ok() {
            "daemon.harness_check_cleanup_retried"
        } else {
            "daemon.harness_check_cleanup_pending"
        };
        crate::logging::record(
            &self.secret_policy_snapshot(),
            code,
            &[("agent", agent_id)],
            result.as_ref().err(),
        );
        result
    }

    async fn cleanup_harness_check_agent(
        &self,
        agent_id: &str,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let current = {
            let store = self.inner.store.readers().snapshot()?;
            store.get_agent(agent_id)?
        };
        let Some(agent) = current else {
            return Ok(());
        };
        if !agent.state.is_terminal() {
            let mut stop = SubmitCommand::new(ulid::Ulid::generate().to_string(), "stop");
            stop.target = Some(agent.id.clone());
            stop.expected_generation = Some(agent.generation);
            if let Ok(prepared) = self.prepare_submission(stop, &Principal::Owner).await
                && let Ok(admission) = self.admit_prepared_owner_submission(prepared).await
            {
                let stop_by = Instant::now() + CHECK_CLEANUP_WAIT;
                let _ = tokio::time::timeout_at(
                    stop_by,
                    self.wait_for_check_command(
                        &admission.command.id,
                        "stop",
                        true,
                        shutdown,
                        stop_by,
                    ),
                )
                .await;
            }
        }
        let request = eliot_core::api::AgentDeleteRequest {
            native_subtree: false,
            native_subtree_generation: None,
            id: ulid::Ulid::generate().to_string(),
            agent: agent_id.to_owned(),
        };
        let params = serde_json::to_value(request).or_json_error(
            ErrorCode::Internal,
            "harness check cleanup request is invalid",
        )?;
        let id = required_text(&params, "id")?;
        let agent = required_text(&params, "agent")?;
        let deadline = tokio::time::Instant::now() + CHECK_CLEANUP_WAIT;
        loop {
            {
                let mut store = self.inner.store.admission().await;
                if let Some(current) = store.get_agent(agent)?
                    && current.is_harness_check()
                    && current.state.is_terminal()
                    && store
                        .list_source_states(agent, current.generation)?
                        .iter()
                        .any(|source| source["source"] == "git" && source["state"] == "open")
                {
                    let closed = store.set_git_source_status(
                        agent,
                        current.generation,
                        "stale",
                        true,
                        now_ms(),
                    )?;
                    self.publish_locked(&closed);
                }
            }
            let inspected = self.inspect_agent_delete(id, agent, None).await;
            match inspected {
                Ok(_) => break,
                Err(error)
                    if error.code == ErrorCode::Busy && tokio::time::Instant::now() < deadline =>
                {
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "This bounded wait is owned by the surrounding operation."
                    )]
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(error) => return Err(error),
            }
        }
        self.agent_delete(super::RpcParams::new(&params), &Principal::Owner)
            .await?;
        Ok(())
    }
}

pub(super) fn check_model_rank(snapshot: &Value) -> Option<(u8, usize)> {
    let harness = snapshot.get("harness").and_then(Value::as_str)?;
    check_model_rank_for_route(
        snapshot,
        harness,
        HarnessCapabilities::of(harness).native_route,
    )
}

fn check_model_rank_for_route(
    snapshot: &Value,
    harness: &str,
    route: eliot_core::api::harness::NativeRoute,
) -> Option<(u8, usize)> {
    let model = check_model(snapshot)?;
    if matches!(
        route,
        eliot_core::api::harness::NativeRoute::ResponsesProxy { .. }
    ) {
        if let Some(binding) = snapshot.get("route_binding") {
            let binding =
                serde_json::from_value::<eliot_core::RouteBinding>(binding.clone()).ok()?;
            binding.validate_for(harness).ok()?;
            if route.reserves_proxy_provider(&binding.name) {
                return None;
            }
        } else if model.contains('/') {
            // A proxy-qualified model name does not establish a proxy route.
            return None;
        }
    }
    eliot_core::cheapest_model_rank(model)
}

fn check_model(snapshot: &Value) -> Option<&str> {
    snapshot
        .get("model")
        .and_then(Value::as_str)
        .filter(|model| !model.trim().is_empty())
        .or_else(|| snapshot.get("daemon_model").and_then(Value::as_str))
}

pub(super) fn configure_check_snapshot(snapshot: &mut Value, harness: &str, version: &str) {
    if let Some(fields) = snapshot.as_object_mut() {
        fields.remove("collaboration_mode");
        fields.remove("setup");
    }
    snapshot[eliot_core::HARNESS_CHECK_LAUNCH_ARG] =
        json!({"harness": harness, "version": version});
    snapshot["permissions"] = json!("read-only");
    snapshot["approval_policy"] = json!("never");
    let profile = HarnessCapabilities::of(harness).profile;
    if let Some(policy) = profile
        .native_subagents_policy
        .filter(|policy| !policy.can_deny)
        && let Some(&(key, read_only)) = profile.read_only_markers.first()
    {
        snapshot["native_subagents"] = json!(policy.default_value());
        snapshot[key] = json!(read_only);
        snapshot["dangerously_skip_permissions"] = json!(false);
    } else {
        snapshot["native_subagents"] = json!("deny");
    }
    snapshot["mcp"] = json!("minimal");
    snapshot["mcp_allow"] = json!([]);
}

fn check_command_failure(command: &Command, step: &'static str) -> CheckEnd {
    let outcome = command.outcome.as_ref();
    let text = |field| {
        outcome
            .and_then(|outcome| outcome.get(field))
            .and_then(Value::as_str)
    };
    let message = text("message").unwrap_or("harness check command ended without a proven result");
    let mut error = text("code").or_else(|| text("reason")).map_or_else(
        || Error::new(ErrorCode::Unknown, message),
        |code| super::error_from_wire_code(code, message),
    );
    error.origin = outcome
        .and_then(|outcome| outcome.get("origin"))
        .and_then(|origin| serde_json::from_value(origin.clone()).ok());
    CheckEnd::Step {
        step,
        error: Box::new(error),
    }
}

/// How a driven scenario ends: clean shutdown (record nothing), or a step
/// failure carrying the step name and the boxed error to record. The error
/// rides boxed so driven-step waits stay under the large-`Err` lint.
enum CheckEnd {
    Shutdown,
    Step {
        step: &'static str,
        error: Box<Error>,
    },
}

impl CheckEnd {
    fn fail(step: &'static str, code: ErrorCode, message: impl Into<String>) -> Self {
        Self::Step {
            step,
            error: Box::new(Error::new(code, message)),
        }
    }
}

/// The scenario step a targeted control verb exercises.
fn verb_step(verb: &str) -> &'static str {
    match verb {
        "steer" => "steer",
        "stop" => "stop",
        "resume" => "resume",
        _ => "launch",
    }
}

/// Accept only a successful turn. Anything else is the step's failure with
/// the vendor's terminal message when the turn kept one.
fn check_turn_verdict(
    store: &eliot_store::Store,
    turn: &Turn,
    step: &'static str,
) -> CheckResult<()> {
    match Router::turn_entry_status(turn) {
        "succeeded" => Ok(()),
        "still_running" => Err(CheckEnd::fail(
            step,
            ErrorCode::Internal,
            "harness check read a running turn as settled",
        )),
        _ => {
            let code = store
                .harness_check_turn_error_code(turn)
                .map_err(|error| CheckEnd::fail(step, error.code, *error.message))?;
            let message = turn
                .native_error_message
                .as_deref()
                .filter(|message| !message.trim().is_empty())
                .unwrap_or("the harness ended the scenario turn without success");
            let error = code.as_deref().map_or_else(
                || Error::new(ErrorCode::UnconfirmedTurn, message),
                |code| super::error_from_wire_code(code, message),
            );
            Err(CheckEnd::Step {
                step,
                error: Box::new(error),
            })
        }
    }
}

/// Bounded failure text for the stored check record: the error message cut
/// to the stored limit on a character boundary. Only Swarm-authored messages
/// and already-persisted native terminal text reach this path.
fn check_error_text(error: &Error) -> String {
    let mut end = error
        .message
        .len()
        .min(eliot_core::MAX_HARNESS_CHECK_ERROR_BYTES);
    while !error.message.is_char_boundary(end) {
        end -= 1;
    }
    error.message[..end].to_owned()
}

#[cfg(test)]
mod check_route_tests {
    use super::*;
    use eliot_core::api::harness::NativeRoute;

    #[test]
    fn automatic_check_cannot_trust_a_qualified_alias_without_a_bound_route() {
        let routes = NativeRoute::ResponsesProxy {
            reserved_providers: &["built-in"],
            endpoint_keys: &[],
        };
        let rank = |snapshot: &Value| check_model_rank_for_route(snapshot, "fixture", routes);
        let mut snapshot = json!({"model":"vendor/example:free"});
        assert_eq!(rank(&snapshot), None);
        snapshot["route_binding"] = Value::Null;
        assert_eq!(rank(&snapshot), None);
        snapshot["route_binding"] = json!({
            "name": "built-in",
            "endpoint": "http://127.0.0.1:1234",
            "readiness_path": "/health",
            "provider_base_url": "http://127.0.0.1:1234/v1",
        });
        assert_eq!(rank(&snapshot), None);
        snapshot["route_binding"]["name"] = json!("approved-proxy");
        assert_eq!(
            rank(&snapshot),
            eliot_core::cheapest_model_rank("vendor/example:free")
        );
        snapshot["route_binding"]["endpoint"] = json!("bad-url");
        assert_eq!(rank(&snapshot), None);
        snapshot.as_object_mut().unwrap().remove("route_binding");
        assert_eq!(
            rank(&snapshot),
            None,
            "a fresh check must not reuse old eligibility"
        );
    }

    #[test]
    fn automatic_check_keeps_bare_cheap_models_and_other_adapter_rules() {
        let routes = NativeRoute::ResponsesProxy {
            reserved_providers: &[],
            endpoint_keys: &[],
        };
        assert!(
            check_model_rank_for_route(&json!({"model":"small-mini"}), "fixture", routes).is_some()
        );
        assert!(
            check_model_rank_for_route(
                &json!({"model":"vendor/example:free"}),
                "fixture",
                NativeRoute::Unspecified,
            )
            .is_some()
        );
        assert!(check_model_rank_for_route(&json!({"model":"large"}), "fixture", routes).is_none());
    }
}
