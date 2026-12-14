//! Coalesced monitor observations for the Agent wake worker. Neither a
//! filesystem hint nor a changed process sample proves a wake condition.
use super::*;

#[derive(Default)]
pub(super) struct WakeHints {
    pending: Mutex<Pending>,
    changed: tokio::sync::Notify,
    #[cfg(test)]
    native_time: Mutex<Option<tokio::sync::oneshot::Sender<Instant>>>,
}

#[derive(Default)]
struct Pending {
    armed: HashSet<String>,
    files: HashSet<String>,
    processes: HashSet<i64>,
}

impl WakeHints {
    pub(super) fn workspace_changed(&self, workspace: &str) {
        #[cfg(test)]
        if let Some(sender) = self.native_time.lock_recover().take() {
            let _ = sender.send(Instant::now());
        }
        if self
            .pending
            .lock_recover()
            .files
            .insert(workspace.to_owned())
        {
            self.changed.notify_one();
        }
    }
}

impl Monitoring {
    // Exercise the real asynchronous registration, then hold the checkout
    // slot alive without advancing sample_git or consuming its dirty bit.
    #[cfg(test)]
    pub(crate) async fn hold_git_sample(
        &self,
        path: &str,
    ) -> (impl Sized, tokio::sync::oneshot::Receiver<Instant>) {
        let slot = GitWorkspace::default();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !self.update_watcher(&slot, path, None, true).1 {
            assert!(
                Instant::now() < deadline,
                "native checkout watch never became healthy"
            );
            sleep_until(Instant::now() + Duration::from_millis(10)).await;
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        *self.inner.wakes.native_time.lock_recover() = Some(tx);
        (slot, rx)
    }

    /// The caller signals progress after arming. A condition may already hold.
    pub(crate) fn note_armed_wake(&self, id: String) {
        self.inner.wakes.pending.lock_recover().armed.insert(id);
    }

    pub(crate) async fn wake_hint(&self) {
        self.inner.wakes.changed.notified().await;
    }

    pub(crate) fn take_wake_hints(
        &self,
        recheck: &mut HashSet<String>,
    ) -> (HashSet<String>, HashSet<i64>) {
        let pending = std::mem::take(&mut *self.inner.wakes.pending.lock_recover());
        recheck.extend(pending.armed);
        (pending.files, pending.processes)
    }

    // Child samples can be committed without a process.exited Event. Signal
    // transitions only, including a child disappearing from a complete sweep.
    pub(super) fn process_wake_changes(&self, target: &Target, snapshot: &ProcessSnapshot) {
        let changed = {
            let cache = target.cache.lock_recover();
            let previous = cache.snapshot.as_ref();
            previous.is_some_and(|old| {
                old.samples.iter().zip(&snapshot.samples).any(|(a, b)| {
                    a.record.identity != b.record.identity || a.record.state != b.record.state
                }) || old.samples.len() != snapshot.samples.len()
            })
        };
        if (changed
            || target
                .pinned_wake
                .lock_recover()
                .as_ref()
                .is_some_and(|(_, pin)| pin.poll_exit().0 == ProcessState::Exited))
            && let Ok(agent) = eliot_core::parse_agent_id(&target.agent)
        {
            self.inner
                .wakes
                .pending
                .lock_recover()
                .processes
                .insert(agent);
            self.inner.wakes.changed.notify_one();
        }
    }

    /// Open a query handle to the exact identity. The caller installs it only
    /// after the wake commits; dropping it closes the handle.
    pub(crate) async fn pin_background_process(
        &self,
        identity: &ProcessIdentity,
    ) -> Option<crate::platform::PinnedProcess> {
        let identity = identity.clone();
        tokio::task::spawn_blocking(move || crate::platform::pin_process(&identity))
            .await
            .ok()
            .flatten()
    }

    pub(crate) fn install_background_wake_pin(
        &self,
        agent: &str,
        generation: i64,
        identity: &ProcessIdentity,
        pinned: crate::platform::PinnedProcess,
    ) {
        if let Some(target) = self.target(agent, generation) {
            *target.pinned_wake.lock_recover() = Some((identity.clone(), pinned));
        }
    }

    /// Observe live/exit status for one armed background-process wake, reading
    /// any pinned kernel handle first so exact exit codes are retained even if
    /// the parent harness already closed its child handle.
    pub(crate) async fn check_background_wake_process(
        &self,
        agent: &Agent,
        identity: &ProcessIdentity,
        force_sample: bool,
    ) -> Result<Option<ProcessRecord>> {
        let target = self.target(&agent.id, agent.generation);
        let pin_poll = target.as_ref().and_then(|target| {
            let guard = target.pinned_wake.lock_recover();
            guard
                .as_ref()
                .filter(|(pinned_id, _)| pinned_id == identity)
                .map(|(_, pinned)| pinned.poll_exit())
        });
        if let Some((ProcessState::Exited, exit_code)) = pin_poll {
            let record = ProcessRecord {
                identity: identity.clone(),
                owner: owner(&agent.id, agent.generation),
                role: "child".to_owned(),
                state: ProcessState::Exited,
                exit_code,
                updated_at: now_ms(),
            };
            {
                let mut store = self.inner.store.lock().await;
                let events = store.observe_processes(
                    &agent.id,
                    agent.generation,
                    std::slice::from_ref(&record),
                    record.updated_at,
                )?;
                self.inner.bus.publish(&events);
            }
            if let Some(target) = target {
                let mut guard = target.pinned_wake.lock_recover();
                if guard
                    .as_ref()
                    .is_some_and(|(pinned_id, _)| pinned_id == identity)
                {
                    *guard = None;
                }
            }
            return Ok(Some(record));
        }
        if let Some((ProcessState::Running, _)) = pin_poll {
            return Ok(Some(self.wake_process_record(
                agent,
                identity,
                ProcessState::Running,
                None,
            )));
        }
        // No usable handle (daemon restart, missing target or failed pin):
        // probe the exact identity directly instead of trusting sampling.
        let probe_identity = identity.clone();
        let alive = tokio::task::spawn_blocking(move || {
            crate::platform::exact_process_alive(&probe_identity)
        })
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::ProcessObservation,
                "background process probe failed",
            )
        })?;
        match alive {
            Ok(true) => {
                if let Some(target) = target
                    && target.pinned_wake.lock_recover().is_none()
                    && let Some(pinned) = self.pin_background_process(identity).await
                {
                    *target.pinned_wake.lock_recover() = Some((identity.clone(), pinned));
                }
                Ok(Some(self.wake_process_record(
                    agent,
                    identity,
                    ProcessState::Running,
                    None,
                )))
            }
            Ok(false) => {
                let recorded = self.inner.store.lock().await.agent_wake_process(
                    &agent.id,
                    agent.generation,
                    identity,
                )?;
                let exit_code = recorded
                    .filter(|record| record.state == ProcessState::Exited)
                    .and_then(|record| record.exit_code);
                Ok(Some(self.wake_process_record(
                    agent,
                    identity,
                    ProcessState::Exited,
                    exit_code,
                )))
            }
            Err(_) => {
                if force_sample && let Some(target) = target {
                    let _ = self.sample_target(&target).await;
                }
                let store = self.inner.store.lock().await;
                store.agent_wake_process(&agent.id, agent.generation, identity)
            }
        }
    }

    fn wake_process_record(
        &self,
        agent: &Agent,
        identity: &ProcessIdentity,
        state: ProcessState,
        exit_code: Option<i32>,
    ) -> ProcessRecord {
        ProcessRecord {
            identity: identity.clone(),
            owner: owner(&agent.id, agent.generation),
            role: "child".to_owned(),
            state,
            exit_code,
            updated_at: now_ms(),
        }
    }
}
