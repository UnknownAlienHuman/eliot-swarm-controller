use super::*;
use crate::rpc_latency::StoreChecks as _;

/// Settle a reader whose owning actor task ended without settling it. A live
/// actor owns the drain even after it fences routing, so a missing route is
/// no evidence; only a finished owner task lets this path abort or settle.
/// The orphan gets the actor's full drain before any abort, and the recorded
/// reason is the reader's own outcome.
#[cfg(windows)]
pub(super) async fn settle_orphaned_source_reader(
    state: &Arc<HostState>,
    agent: &Agent,
    until: Instant,
) -> bool {
    let key = AgentKey {
        id: agent.id.clone(),
        generation: agent.generation,
    };
    let Some((reader, outcome)) = state
        .source_readers
        .lock_recover()
        .get(&key)
        .filter(|reader| {
            reader
                .owner
                .as_ref()
                .is_some_and(tokio::task::AbortHandle::is_finished)
        })
        .map(|reader| (reader.reader.clone(), Arc::clone(&reader.outcome)))
    else {
        return false;
    };
    // Process custody is already proven empty, so the reader reaches EOF
    // once it has committed its buffered frames. Abort only if this call can
    // give it the actor's full drain plus the cancellation grace; otherwise
    // leave it running and let a later proof call settle it.
    let now = Instant::now();
    let mut abort_at = (now + STOP_GRACE + RPC_GRACE <= until).then_some(now + STOP_GRACE);
    while !reader.is_finished() {
        let now = Instant::now();
        if now >= until {
            return false;
        }
        if abort_at.is_some_and(|at| now >= at) {
            abort_at = None;
            reader.abort();
        }
        tokio::time::sleep_until((now + Duration::from_millis(10)).min(until)).await;
    }
    let reason = match outcome.load(Ordering::Acquire) {
        READER_COMPLETED => "owned_source_reader_completed_after_process_exit",
        READER_FAILED => "owned_exit_source_failed",
        // Cancelled by this or any earlier abort before it returned.
        _ => "owned_exit_drain_timeout",
    };
    // One proof call claims the settlement; a concurrent one finds no entry
    // and waits for the committed proof. A failed settlement is retried later.
    let Some(claimed) = state.source_readers.lock_recover().remove(&key) else {
        return false;
    };
    let settled = matches!(
        timeout_at(
            until,
            settle_drained_source_exit(&Arc::downgrade(state), &key, true, true, reason),
        )
        .await,
        Ok(Ok(()))
    );
    if !settled {
        state
            .source_readers
            .lock_recover()
            .entry(key)
            .or_insert(claimed);
    }
    settled
}

pub(super) fn spawn_tracked_source_reader(
    state: &Arc<HostState>,
    connection: PluginConnection,
    source: source_intake::IntakeSource,
) -> tokio::task::JoinHandle<()> {
    let key = match &source {
        source_intake::IntakeSource::Agent(source) => Some(source.key.clone()),
        source_intake::IntakeSource::Task(_) => None,
    };
    let outcome = Arc::new(AtomicU8::new(READER_RUNNING));
    let reader = tokio::spawn({
        let guard = ReaderOutcome(Arc::clone(&outcome));
        async move {
            serve_plugin_requests(connection, source).await;
            guard.0.store(READER_COMPLETED, Ordering::Release);
        }
    });
    if let Some(key) = key {
        state.source_readers.lock_recover().insert(
            key,
            SourceReader {
                reader: reader.abort_handle(),
                owner: None,
                outcome,
            },
        );
    }
    reader
}

const READER_RUNNING: u8 = 0;
const READER_COMPLETED: u8 = 1;
const READER_CANCELLED: u8 = 2;
const READER_FAILED: u8 = 3;

/// Records how a reader future ended if it did not return. Tokio drops a
/// panicking task's future while unwinding and a cancelled one outside it.
struct ReaderOutcome(Arc<AtomicU8>);

impl Drop for ReaderOutcome {
    fn drop(&mut self) {
        let end = if std::thread::panicking() {
            READER_FAILED
        } else {
            READER_CANCELLED
        };
        let _ = self
            .0
            .compare_exchange(READER_RUNNING, end, Ordering::AcqRel, Ordering::Acquire);
    }
}

/// Record the actor task that now holds this generation's reader JoinHandle.
/// A reader the actor already settled stays unregistered.
pub(super) fn adopt_source_reader(
    state: &HostState,
    key: &AgentKey,
    owner: tokio::task::AbortHandle,
) {
    if let Some(reader) = state.source_readers.lock_recover().get_mut(key) {
        reader.owner = Some(owner);
    }
}

/// One generation's source reader and the actor task that drains it.
#[cfg_attr(
    not(windows),
    allow(
        dead_code,
        reason = "Only Windows exact custody recovers orphaned source readers."
    )
)]
pub(super) struct SourceReader {
    pub(super) reader: tokio::task::AbortHandle,
    pub(super) owner: Option<tokio::task::AbortHandle>,
    outcome: Arc<AtomicU8>,
}

impl PluginHost {
    pub(super) async fn mark_reader_unavailable(&self, key: &AgentKey) {
        let _ = settle_drained_source_exit(
            &Arc::downgrade(&self.state),
            key,
            false,
            false,
            "daemon_force_actor_unavailable",
        )
        .await;
        fence_runtime_generation(&self.state, key);
        signal_progress(&self.state);
    }
}

// Reader availability is independent of custody. Finishing or abandoning this
// reader must be recorded even when native control loss remains unconfirmed.
pub(super) async fn settle_owned_source_exit(
    state: &Weak<HostState>,
    key: &AgentKey,
    event_task: Option<&mut tokio::task::JoinHandle<()>>,
    exited: bool,
    reason: &'static str,
) -> Result<()> {
    let (reason, reader_closed) = if let Some(task) = event_task {
        drain_owned_source_reader(task, reason).await
    } else {
        // The startup caller has not armed a reader; confirmed custody exit
        // proves its pipes cannot later acquire publication authority.
        (reason, exited)
    };
    settle_drained_source_exit(state, key, reader_closed, exited, reason).await
}

pub(super) async fn drain_owned_source_reader(
    task: &mut tokio::task::JoinHandle<()>,
    reason: &'static str,
) -> (&'static str, bool) {
    match timeout_at(Instant::now() + STOP_GRACE, &mut *task).await {
        Ok(Ok(())) => (reason, true),
        Ok(Err(_)) => ("owned_exit_source_failed", true),
        Err(_) => {
            task.abort();
            let joined = timeout_at(Instant::now() + RPC_GRACE, task).await.is_ok();
            ("owned_exit_drain_timeout", joined)
        }
    }
}

pub(super) async fn settle_drained_source_exit(
    state: &Weak<HostState>,
    key: &AgentKey,
    reader_closed: bool,
    exited: bool,
    reason: &'static str,
) -> Result<()> {
    let settlement = async {
        if reader_closed {
            let host = state
                .upgrade()
                .ok_or_else(|| Error::new(ErrorCode::Unavailable, "plugin host is unavailable"))?;
            let replay = if exited {
                AgentSourceReplay::ProducerExited
            } else {
                AgentSourceReplay::ProducerUnsettled
            };
            if !replay_agent_source(&host, &key.id, key.generation, replay).await? {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "native reader has frames waiting for producer exit proof",
                ));
            }
            record_root_exit_gap(state, key, reason, exited).await?;
            {
                let mut store = timeout_at(deadline(), host.store.admission())
                    .await
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::Unknown,
                            "native reader drain persistence timed out",
                        )
                    })?;
                // The reader fact can arrive before the OS observer proves custody
                // exit. Store releases capacity only once both are committed.
                let events =
                    store.record_owned_reader_drained(&key.id, key.generation, now_ms())?;
                // A transferred reservation has no capacity.released event.
                if events.is_empty() {
                    let _ = host
                        .bus
                        .reader_drained
                        .send((key.id.clone(), key.generation));
                }
                host.bus.publish(&events);
            }
            host.source_readers.lock_recover().remove(key);
            let children = async {
                if native_children::has_native_child_grant(&host.store, &key.id).await? {
                    native_children::mark_children_unavailable(
                        &host.store,
                        &host.bus,
                        &key.id,
                        key.generation,
                        reason,
                        reader_closed,
                    )
                    .await?;
                }
                Ok::<(), Error>(())
            }
            .await;
            if let Err(error) = children {
                // The parent drain is committed. Child readback cannot undo
                // it or prevent an observed parent exit from settling.
                crate::logging::record(
                    &SecretPolicy::default(),
                    "daemon.native_child_exit_settlement_failed",
                    &[("agent", &key.id)],
                    Some(&error),
                );
            }
            return Ok(());
        }
        let state = state
            .upgrade()
            .ok_or_else(|| Error::new(ErrorCode::Unavailable, "plugin host is unavailable"))?;
        let events = {
            let mut store = timeout_at(deadline(), state.store.admission())
                .await
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Unknown,
                        "native reader availability persistence timed out",
                    )
                })?;
            store.record_native_reader_unavailable(
                &key.id,
                key.generation,
                reason,
                reader_closed,
                now_ms(),
            )?
        };
        state.bus.publish(&events);
        if native_children::has_native_child_grant(&state.store, &key.id).await? {
            native_children::mark_children_unavailable(
                &state.store,
                &state.bus,
                &key.id,
                key.generation,
                reason,
                reader_closed,
            )
            .await?;
        }
        Ok(())
    }
    .await;
    settlement.map_err(|error: Error| {
        if let Some(host) = state.upgrade() {
            let policy = SecretPolicy::new(host.secrets.lock_recover().iter());
            crate::logging::record(
                &policy,
                "daemon.owned_source_exit_settlement_failed",
                &[("agent", &key.id), ("reason", reason)],
                Some(&error),
            );
        }
        let message = format!(
            "owned exit native source settlement is unconfirmed: {}",
            error.message
        );
        error.with_code(ErrorCode::Unknown).with_message(message)
    })?;
    if !reader_closed {
        return Err(Error::new(
            ErrorCode::Unknown,
            "owned source task cleanup is unconfirmed",
        ));
    }
    if !exited {
        return Err(Error::new(
            ErrorCode::Unknown,
            "owned custody exit is unconfirmed",
        ));
    }
    Ok(())
}

// Drain terminal facts first. Retiring generations close only their own rows;
// current nonterminal generations also gap the actual native family owners.
async fn record_root_exit_gap(
    state: &Weak<HostState>,
    key: &AgentKey,
    reason: &str,
    exited: bool,
) -> Result<()> {
    let state = state
        .upgrade()
        .ok_or_else(|| Error::new(ErrorCode::Unavailable, "plugin host is unavailable"))?;
    let mut store = timeout_at(deadline(), state.store.admission())
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "native source exit persistence timed out",
            )
        })?;
    let agent = store
        .get_agent(&key.id)?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "exited plugin Agent was not found"))?;
    if agent.generation < key.generation {
        return Err(Error::new(
            ErrorCode::StaleGeneration,
            "exited plugin generation is no longer current",
        ));
    }
    let now = now_ms();
    if agent.generation == key.generation && !agent.is_terminal() {
        let preserve_pending = exited
            && matches!(
                reason,
                "root_exit_without_session_terminal"
                    | "root_exit_source_failed"
                    | "root_exit_drain_timeout"
                    | "stream_eof_without_session_terminal"
                    | "plugin_owner_closed_without_session_terminal"
            );
        let events = store.record_native_exit_gaps(
            &key.id,
            key.generation,
            reason,
            preserve_pending,
            now,
        )?;
        state.bus.publish(&events);
    }
    // A zero-family predecessor still has a transport lifetime to close. A
    // committed native terminal fact suppresses gaps, never this source cleanup.
    let events = store.close_native_sources(&key.id, key.generation, now)?;
    state.bus.publish(&events);
    Ok(())
}
