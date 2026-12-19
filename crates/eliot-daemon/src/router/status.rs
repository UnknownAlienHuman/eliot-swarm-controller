//! Daemon status, retention and drain readbacks over the existing Router state.

use super::{Router, RpcParams, RpcReply, STATUS_BLOCKER_MAX};
use crate::common::OrJsonError;
use eliot_core::ErrorCode;
use eliot_core::{
    Agent, AgentState, Command, Error, Result, SecretPolicy,
    api::{
        AutonomyRequest, AutonomyResponse, DaemonHealthSummary, DaemonSidebarRequest,
        DaemonSidebarResponse, DaemonStatusRequest, DaemonStatusResponse, DrainReport,
        OwnedProcessKind, OwnedProcessSummary, OwnerInboxKind, RetainedUnknownSummary,
        RetentionView, RunningTurnSummary, StatusBlocker, UnsettledCommandSummary,
        WorkspaceCustodyView,
    },
};
use eliot_plugin::sync::LockExt;
use eliot_store::Store;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

struct ControlFacts {
    agents: Vec<Agent>,
    agents_total: usize,
    active_observers: Vec<bool>,
    unsettled_commands: Vec<Command>,
    unsettled_total: usize,
    live_owners: Vec<eliot_store::LiveProcessOwner>,
    live_owners_total: usize,
    unknown_commands: Vec<String>,
    blocking_unknown: Vec<String>,
}

impl Router {
    pub(super) async fn rpc_sidebar(
        &self,
        params: RpcParams<'_, DaemonSidebarRequest>,
    ) -> Result<RpcReply<DaemonSidebarResponse>> {
        params.decode()?;
        let (owner_inbox, queued) = self.read_sidebar_counts().await?;
        RpcReply::encode_internal(
            self.sidebar_fields(owner_inbox, queued),
            "daemon sidebar could not be encoded",
        )
    }

    fn sidebar_fields(
        &self,
        owner_inbox: BTreeMap<OwnerInboxKind, usize>,
        queued: usize,
    ) -> DaemonSidebarResponse {
        let missing_commands = crate::config::missing_profile_commands(&self.inner.data_root);
        DaemonSidebarResponse {
            owner_inbox,
            queued_commands_count: Some(queued),
            profile_command_issues: self.profile_command_issues(missing_commands, &[]),
        }
    }

    pub(super) async fn rpc_autonomy(
        &self,
        params: RpcParams<'_, AutonomyRequest>,
    ) -> Result<RpcReply<AutonomyResponse>> {
        let request = params.decode()?;
        let until = super::now_ms();
        let since = request.since(until)?;
        let permit = self
            .inner
            .autonomy_reader
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                Error::new(
                    ErrorCode::Unavailable,
                    "an autonomy report is already running",
                )
            })?;
        let readers = self.inner.projection_readers.clone();
        let confirmed = self.confirmed_stuck();
        let report = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            readers.read_with_task_routing(|store| {
                store.autonomy_from_snapshot(since, until, &confirmed)
            })
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "autonomy reader failed"))??;
        RpcReply::encode_internal(report, "autonomy report could not be encoded")
    }

    pub(super) async fn rpc_status(
        &self,
        params: RpcParams<'_, DaemonStatusRequest>,
    ) -> Result<RpcReply<DaemonStatusResponse>> {
        let request = params.decode()?;
        request.validate()?;
        let mut unknown_commands = self.inner.bus.unknown_ids();
        let readers = self.inner.projection_readers.clone();
        let router = self.clone();
        let confirmed = self.confirmed_stuck();
        let snapshot = tokio::task::spawn_blocking(move || {
            readers.read_with_task_routing(|store| {
                let projection =
                    store.owner_projection_from_snapshot(super::now_ms(), &confirmed, None)?;
                router.clear_terminal_unknowns_on(store, &mut unknown_commands);
                let facts = Self::read_control_facts_from(store, true, unknown_commands)?;
                let retained = router.retained_unresolved_unknowns(store)?;
                Ok((
                    projection,
                    facts,
                    retained,
                    store.retention_watermark()?,
                    store.retention_space_status()?,
                    store.agent_count()?,
                    store.count_queued_commands()?,
                    store.list_unsettled_commands(STATUS_BLOCKER_MAX)?,
                    store.count_unsettled_commands()?,
                    store.provider_probe_attention(STATUS_BLOCKER_MAX)?,
                    store.list_harness_checks()?,
                ))
            })
        });
        let (
            projection,
            facts,
            retained,
            pruned_through,
            space,
            agent_count,
            queued_commands_count,
            unsettled_commands,
            unsettled_total,
            provider_probe_attention,
            harness_checks,
        ) = snapshot
            .await
            .map_err(|_| Error::new(ErrorCode::Internal, "daemon status reader failed"))??;
        // Do not queue a read-only status call behind a stalled commit.
        let write_faulted = self.inner.store.last_write_faulted();
        let blockers = self.status_blockers_from(&facts, write_faulted);
        let drain = Self::drain_report_from(&facts, retained);
        let eliot_store::OwnerProjection {
            owner_inbox,
            liveness,
            command_without_dispatcher,
            tasks_without_progress,
            ..
        } = projection;
        let DaemonSidebarResponse {
            owner_inbox,
            profile_command_issues,
            queued_commands_count,
        } = self.sidebar_fields(owner_inbox, queued_commands_count);
        let retention = Some(self.retention_view(pruned_through, space));
        let (automatic_cleanup, owner_decision_count) = self.automatic_cleanup_view();
        let mut disk_usage = self
            .disk_usage_view(&automatic_cleanup, owner_decision_count)
            .await;
        if !request.disk_usage_freshness && !request.disk_usage_scan_window {
            disk_usage.snapshot_age_ms = None;
            disk_usage.refreshing = false;
        }
        if !request.disk_usage_scan_window {
            disk_usage.snapshot_end_age_ms = None;
        }
        let mode = self.mode_name();
        let harness_checks = harness_checks
            .into_iter()
            .filter_map(|row| {
                let outcome = row.checked_outcome();
                let checked_at = row.version_checked().then_some(row.checked_at);
                Some(eliot_core::api::HarnessCheckStatus {
                    harness: row.harness,
                    version: row.installed_version?,
                    outcome,
                    checked_at,
                })
            })
            .collect();
        let unknown_commands = drain.unknown_commands.clone();
        let unknown_commands_count = drain.unknown_commands_count;
        let unknown_commands_truncated = drain.unknown_commands_truncated;
        let unsettled_total = usize::try_from(unsettled_total.max(0)).unwrap_or(usize::MAX);
        let unsettled_commands_truncated = unsettled_commands.len() < unsettled_total;
        let unsettled_command_details = unsettled_commands
            .iter()
            .map(|command| UnsettledCommandSummary {
                id: command.id.clone(),
                agent: command.target.clone(),
                generation: command.generation,
                verb: command.verb.clone(),
                state: command.state,
            })
            .collect::<Vec<_>>();
        let workspace_custody: WorkspaceCustodyView =
            serde_json::from_value(crate::workspaces::custody_capability())
                .or_json_error(ErrorCode::Internal, "workspace custody view is invalid")?;
        let policy = self.secret_policy_snapshot();
        let (plugin_crashes, plugin_crashes_truncated) = {
            let mut status = self.inner.plugin_crashes.lock_recover();
            let markers = crate::crash::take_plugin_crashes(&self.inner.data_root, &policy);
            if !markers.is_empty() {
                status.markers.extend(markers);
                status.markers.sort_by_key(|marker| marker.timestamp);
                let excess = status
                    .markers
                    .len()
                    .saturating_sub(DaemonStatusResponse::MAX_PLUGIN_CRASHES);
                status.markers.drain(..excess);
                status.truncated |= excess > 0;
            }
            (status.markers.clone(), status.truncated)
        };
        let rpc_latency = request.rpc_latency.then(|| {
            let report = self.inner.rpc_latencies.report(&self.inner.store);
            self.inner.store.log_writer_holds(&policy, &report);
            report
        });
        let mut automation_tasks = self.inner.worker_tasks.lock_recover().clone();
        automation_tasks.push(self.inner.store.var_worker_status());
        RpcReply::encode(DaemonStatusResponse {
            boot_recovery: Some(self.boot_health()),
            rpc_latency,
            owner_inbox,
            harness_checks,
            liveness,
            health: Some(DaemonHealthSummary {
                tasks_without_progress,
                active_repeat_windows: 0,
            }),
            command_without_dispatcher: Some(command_without_dispatcher),
            build_identity: Some(crate::build_identity::current().clone()),
            provider_probe_attention,
            state: if mode == "open" { "running" } else { mode }.to_owned(),
            admission: mode.to_owned(),
            agents: usize::try_from(agent_count)
                .map_err(|_| Error::new(ErrorCode::Internal, "Agent count is invalid"))?,
            store_write_faulted: write_faulted,
            owned_plugins: self.inner.plugin_host.live_count(),
            observer_readers: 0,
            discovery_readers: self.inner.plugin_host.reader_count(),
            profile_command_issues,
            workspace_custody,
            workspace_recovery_error: self.inner.workspace_recovery_error.lock_recover().clone(),
            cloud_mcp: crate::cloud_mcp::service_snapshot(),
            automation_tasks,
            automatic_cleanup: Some(automatic_cleanup),
            disk_usage: Some(disk_usage),
            unknown_commands_count,
            unknown_commands,
            unknown_commands_truncated,
            queued_commands_count,
            unsettled_commands_count: unsettled_commands.len(),
            unsettled_commands: unsettled_command_details,
            unsettled_commands_truncated,
            blockers,
            drain: Some(drain),
            retention,
            plugin_crashes,
            plugin_crashes_truncated,
            previous_crash: self.inner.previous_crash.lock_recover().clone(),
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "daemon status could not be encoded"))
    }

    /// Retention and store-size visibility for `daemon.status`: the effective
    /// windows, SQLite auto-vacuum/freelist state, the retained-event
    /// watermark, the main+WAL file sizes, and the unbounded-growth advisory.
    /// Status stays available as the diagnostic surface when `config.toml`
    /// cannot be read, but the windows are then unknown: the view carries the
    /// typed `config_error` and never reports an unset (unbounded) policy or
    /// its advisory. The configured tick logs the rejection separately.
    fn retention_view(
        &self,
        pruned_through: i64,
        space: eliot_store::RetentionSpaceStatus,
    ) -> RetentionView {
        let config = crate::config::load_daemon_config(&self.inner.data_root);
        let (db_bytes, wal_bytes) = crate::maintenance::store_file_sizes(&self.inner.data_root);
        retention_view_of(
            config.map(|config| config.retention),
            pruned_through,
            space,
            db_bytes,
            wal_bytes,
            &self.secret_policy_snapshot(),
        )
    }

    /// Retained unknowns that no longer block drain: stored `unknown`
    /// commands with no live process, turn or reader behind them. An open
    /// source row counts as a reader only while its generation is the
    /// agent's current live generation; rows on fenced or terminal
    /// generations are residue. The Store classifies them with one SQL
    /// predicate over durable facts, exhaustive over all stored unknowns
    /// (no page cap, no id lists), so unknowns the daemon never saw
    /// dispatched (for example across a restart, where the in-memory cache
    /// starts empty) are still classified however old they are. The daemon
    /// only adds its live plugin-reader check, which is not a durable fact.
    /// The stored outcome stays unknown; only the drain wait is retired, and
    /// the drain receipt names each one with its resolvability and owner
    /// action. Returns the bounded receipt page plus the exact total.
    fn retained_unresolved_unknowns(
        &self,
        store: &Store,
    ) -> Result<(Vec<RetainedUnknownSummary>, i64)> {
        let page = store.list_retained_unknown_commands(STATUS_BLOCKER_MAX)?;
        let observation_modes = store.drain_agent_observation_modes(&page)?;
        let total = store.count_retained_unknown_commands()?;
        let mut retained = Vec::new();
        for command in &page {
            if let Some(observe_only) = command
                .target
                .as_ref()
                .and_then(|id| observation_modes.get(id))
                && let Some(summary) = self.retained_summary(command, *observe_only)
            {
                retained.push(summary);
            }
        }
        retained.sort_by(|left, right| left.id.cmp(&right.id));
        Ok((retained, total))
    }

    /// Receipt entry for one retained unknown from the Store snapshot.
    /// Returns `None` while a live plugin
    /// reader still observes the generation: the in-memory reader is not a
    /// durable fact, so it stays a daemon-side block, never a silent excuse.
    fn retained_summary(
        &self,
        command: &Command,
        observe_only: bool,
    ) -> Option<RetainedUnknownSummary> {
        command.target.as_ref()?;
        command.generation?;
        let mut reason = command
            .outcome
            .as_ref()
            .and_then(|outcome| outcome.get("reason"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .filter(|reason| !reason.trim().is_empty())
            .or_else(|| {
                self.inner
                    .bus
                    .unknown_cause(&command.id)
                    .filter(|cause| !cause.trim().is_empty())
            })
            .unwrap_or_else(|| "unknown".to_owned());
        // Floor to a character boundary first: the old truncate-then-fix-up
        // ran after the panic. 'bound_chars' never splits UTF-8 mid-codepoint.
        reason = eliot_core::bound_chars(&reason, 128);
        let resolvable = !observe_only;
        let hint = if resolvable {
            "owner-resolvable with cmd resolve (command) or turn resolve (turn); retained for the record; use --force only for live work".to_owned()
        } else {
            "not owner-resolvable (observe-only commands cannot be resolved); retained for the record, no action needed; use --force only for live work".to_owned()
        };
        Some(RetainedUnknownSummary {
            id: command.id.clone(),
            verb: command.verb.clone(),
            agent: command.target.clone(),
            generation: command.generation,
            reason,
            resolvable,
            hint,
        })
    }

    /// Bounded read-side drain report reusing the existing shutdown blockers'
    /// sources. Running turns come from nonterminal Agents with a recorded
    /// active turn; unsettled/unknown reuse the status projections; owned
    /// processes come from the Store custody snapshot (process records not
    /// yet exited), never from routing eligibility or workspace operation
    /// locks. Every category carries a count, a bounded list and a truncation
    /// flag that is true whenever any qualifying record was omitted for any
    /// reason: the list bound or the Store page byte bound trimming the page.
    /// Unknown stays unknown: an empty report never proves no native effect
    /// occurred. Stored unknowns with no live process, turn or reader are
    /// listed under `retained_unresolved` with their resolvability and owner
    /// action instead of blocking: the drain wait is retired, never the
    /// outcome. The unsettled section excludes the same predicate in SQL
    /// before the bound so the receipt never double-lists them; its count
    /// covers the excluding page.
    fn drain_report_from(
        facts: &ControlFacts,
        (mut retained_unresolved, retained_total): (Vec<RetainedUnknownSummary>, i64),
    ) -> DrainReport {
        // Running turns derive solely from the Agent page: any omitted Agent
        // may hide a turn, so the Agent omission decides this flag.
        let running_turns_truncated = facts.agents.len() < facts.agents_total;
        let mut running_turns = facts
            .agents
            .iter()
            .filter_map(|agent| {
                agent
                    .active_turn
                    .as_ref()
                    .map(|turn_id| RunningTurnSummary {
                        agent: agent.id.clone(),
                        generation: agent.generation,
                        turn_id: turn_id.clone(),
                    })
            })
            .collect::<Vec<_>>();
        running_turns.sort_by(|left, right| {
            (&left.agent, left.generation, &left.turn_id).cmp(&(
                &right.agent,
                right.generation,
                &right.turn_id,
            ))
        });
        running_turns.truncate(STATUS_BLOCKER_MAX);
        let running_turns_count = running_turns.len();
        // The unsettled section mirrors the blockers: retained entries were
        // already excluded in SQL and live under `retained_unresolved`
        // instead of double-listing here. The count covers the listed page
        // and the flag stays true whenever the excluding store total exceeds
        // it for any reason.
        let unsettled_details = facts
            .unsettled_commands
            .iter()
            .map(|command| UnsettledCommandSummary {
                id: command.id.clone(),
                agent: command.target.clone(),
                generation: command.generation,
                verb: command.verb.clone(),
                state: command.state,
            })
            .collect::<Vec<_>>();
        let unsettled_commands_count = unsettled_details.len();
        let unsettled_commands_truncated = unsettled_details.len() < facts.unsettled_total;
        let mut unknown_commands = facts.unknown_commands.clone();
        let unknown_commands_count = unknown_commands.len();
        let unknown_commands_truncated = unknown_commands.len() > STATUS_BLOCKER_MAX;
        unknown_commands.truncate(STATUS_BLOCKER_MAX);
        let mut owned_processes = facts
            .live_owners
            .iter()
            .map(|owner| OwnedProcessSummary {
                agent: owner.agent.clone(),
                generation: owner.generation,
                kind: if owner.workspace {
                    OwnedProcessKind::Workspace
                } else {
                    OwnedProcessKind::Plugin
                },
            })
            .collect::<Vec<_>>();
        owned_processes.sort_by(|left, right| {
            (&left.agent, left.generation, left.kind as u8).cmp(&(
                &right.agent,
                right.generation,
                right.kind as u8,
            ))
        });
        let owned_processes_truncated = owned_processes.len() < facts.live_owners_total;
        owned_processes.truncate(STATUS_BLOCKER_MAX);
        let owned_processes_count = owned_processes.len();
        // The total is the exact SQL count over all stored unknowns; the
        // flag stays true whenever the bounded (or reader-filtered) page
        // omits any of it.
        let retained_unresolved_count =
            usize::try_from(retained_total.max(0)).unwrap_or(usize::MAX);
        let retained_unresolved_truncated = retained_unresolved.len() < retained_unresolved_count;
        retained_unresolved.truncate(STATUS_BLOCKER_MAX);
        DrainReport {
            running_turns_count,
            running_turns,
            running_turns_truncated,
            unsettled_commands_count,
            unsettled_commands: unsettled_details,
            unsettled_commands_truncated,
            unknown_commands_count,
            unknown_commands,
            unknown_commands_truncated,
            owned_processes_count,
            owned_processes,
            owned_processes_truncated,
            retained_unresolved_count,
            retained_unresolved,
            retained_unresolved_truncated,
        }
    }

    async fn read_control_facts(&self, report_drain: bool) -> Result<(ControlFacts, bool)> {
        self.clear_terminal_unknown_cache().await;
        let unknown_commands = self.inner.bus.unknown_ids();
        let facts = self
            .inner
            .store
            .read(|store| Self::read_control_facts_from(store, report_drain, unknown_commands))?;
        Ok((facts, self.inner.store.last_write_faulted()))
    }

    fn read_control_facts_from(
        store: &Store,
        report_drain: bool,
        unknown_commands: Vec<String>,
    ) -> Result<ControlFacts> {
        let agents = store.list_nonterminal_agents(STATUS_BLOCKER_MAX)?;
        let active_observers = agents
            .iter()
            .map(|agent| {
                if agent.observe_only && agent.state == AgentState::Unknown {
                    store.observer_active(&agent.id, agent.generation)
                } else {
                    Ok(false)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        // Retained unknowns are excluded before the unsettled page and its count.
        let unsettled_commands =
            store.list_unsettled_commands_excluding_retained(STATUS_BLOCKER_MAX)?;
        let unsettled_total = store.count_unsettled_commands_excluding_retained()?;
        let unsettled_ids: HashSet<_> = unsettled_commands.iter().map(|c| c.id.as_str()).collect();
        let retained_ids = store
            .retained_unknown_ids(&unknown_commands)
            .unwrap_or_default();
        let blocking_unknown = unknown_commands
            .iter()
            .filter(|id| !unsettled_ids.contains(id.as_str()) && !retained_ids.contains(*id))
            .cloned()
            .collect();
        // The Store process records remain authoritative beside workspace slots.
        let (live_owners, live_owners_total) =
            store.live_process_owners(if report_drain { STATUS_BLOCKER_MAX } else { 1 })?;
        let agents_total = if report_drain {
            usize::try_from(store.count_nonterminal_agents()?.max(0)).unwrap_or(usize::MAX)
        } else {
            agents.len()
        };
        Ok(ControlFacts {
            agents,
            agents_total,
            active_observers,
            unsettled_commands,
            unsettled_total: usize::try_from(unsettled_total.max(0)).unwrap_or(usize::MAX),
            live_owners,
            live_owners_total,
            unknown_commands,
            blocking_unknown,
        })
    }

    pub(super) async fn status_blockers(&self) -> Result<Vec<StatusBlocker>> {
        let (facts, write_faulted) = self.read_control_facts(false).await?;
        Ok(self.status_blockers_from(&facts, write_faulted))
    }

    pub(super) async fn blockers_and_drain(&self) -> Result<(Vec<StatusBlocker>, DrainReport)> {
        let (facts, write_faulted) = self.read_control_facts(true).await?;
        let retained = {
            let store = self.inner.store.readers().snapshot()?;
            self.retained_unresolved_unknowns(&store)?
        };
        Ok((
            self.status_blockers_from(&facts, write_faulted),
            Self::drain_report_from(&facts, retained),
        ))
    }

    fn status_blockers_from(
        &self,
        facts: &ControlFacts,
        write_faulted: bool,
    ) -> Vec<StatusBlocker> {
        let mut blockers = Vec::new();
        if let Some(id) = self.inner.cleanup_worker.lock_recover().clone() {
            blockers.push(StatusBlocker::CleanupActive { id });
        }
        if self.inner.workspaces.has_owned_processes() || facts.live_owners_total > 0 {
            blockers.push(StatusBlocker::WorkspaceProcesses);
        }
        let discovery_readers = self.inner.plugin_host.reader_count();
        if discovery_readers > 0 {
            blockers.push(StatusBlocker::DiscoveryReaders {
                count: discovery_readers,
            });
        }
        for (agent, &source_active) in facts.agents.iter().zip(&facts.active_observers) {
            if agent.observe_only && agent.state == AgentState::Unknown && !source_active {
                continue;
            }
            blockers.push(StatusBlocker::AgentLive {
                agent: agent.id.clone(),
                generation: agent.generation,
                state: agent.state,
                active_turn: agent.active_turn.clone(),
            });
        }
        let mut unsettled_ids = HashSet::new();
        for command in &facts.unsettled_commands {
            unsettled_ids.insert(command.id.clone());
            blockers.push(StatusBlocker::CommandUnsettled {
                command_id: command.id.clone(),
                state: command.state,
            });
        }
        // The bounded list is diagnostic: the excluding total is the drain
        // decision, so any live command the bound omits keeps blocking with
        // its exact unlisted remainder. The remainder counts only entries
        // the list omits: every listed id above is already in the total.
        if facts.unsettled_total > unsettled_ids.len() {
            blockers.push(StatusBlocker::CommandUnsettledMore {
                count: facts.unsettled_total - unsettled_ids.len(),
            });
        }
        if write_faulted {
            blockers.push(StatusBlocker::StoreWriteFaulted);
        }
        for id in facts.blocking_unknown.iter().take(STATUS_BLOCKER_MAX) {
            blockers.push(StatusBlocker::CommandUnknown {
                command_id: id.clone(),
            });
        }
        if facts.blocking_unknown.len() > STATUS_BLOCKER_MAX {
            blockers.push(StatusBlocker::CommandUnknownMore {
                count: facts.blocking_unknown.len() - STATUS_BLOCKER_MAX,
            });
        }
        blockers
    }
}

/// The retention view for one configuration read: known windows, or the
/// typed read failure with unknown windows (never unbounded, no advisory).
fn retention_view_of(
    config: Result<crate::maintenance::RetentionConfig>,
    pruned_through: i64,
    space: eliot_store::RetentionSpaceStatus,
    db_bytes: u64,
    wal_bytes: u64,
    policy: &SecretPolicy,
) -> RetentionView {
    let (retention, config_error) = match config {
        Ok(retention) => (retention, None),
        Err(error) => {
            let error = error.sanitized(policy);
            let mut line = format!("{}: {}", error.code, error.message);
            if line.len() > 512 {
                let mut end = 509;
                while !line.is_char_boundary(end) {
                    end -= 1;
                }
                line.truncate(end);
                line.push_str("...");
            }
            (crate::maintenance::RetentionConfig::default(), Some(line))
        }
    };
    let known = config_error.is_none();
    let events_seconds = known.then(|| retention.events_retention_seconds());
    let events_days = retention.events_days.or_else(|| {
        (known && retention.events_seconds.is_none())
            .then_some(crate::maintenance::DEFAULT_EVENT_RETENTION_DAYS)
    });
    let maintenance_interval_seconds =
        known.then(|| retention.maintenance_interval_seconds() as i64);
    let compact_on_start = known.then_some(retention.compact_on_start);
    RetentionView {
        events_days,
        commands_days: retention.commands_days,
        mail_days: retention.mail_days,
        events_seconds,
        processes_seconds: retention.processes_seconds,
        maintenance_interval_seconds,
        compact_on_start,
        auto_vacuum_mode: space.auto_vacuum_mode,
        page_count: space.page_count,
        freelist_pages: space.freelist_pages,
        pruned_through,
        db_bytes,
        wal_bytes,
        unbounded: false,
        size_advisory: None,
        config_error,
    }
}

#[cfg(test)]
#[test]
fn owner_inbox_keeps_other_tasks_during_routing_publication() {
    use eliot_core::api::{
        AccountDefinition, RouteDefinition, RoutesDefinition, SUPPORTED_HARNESSES, SettingsSection,
        TaskGateDecisionRequest, WorkflowDefinition,
    };
    use eliot_store::{OwnerInboxPage, ProjectRegistrationInput, ProjectionReaders, SettingsRouteUpdate, Store};
    use rusqlite::{Connection, params};
    use serde_json::json;

    crate::register_test_harness_metadata();
    let id = || ulid::Ulid::generate().to_string();
    let root = std::env::temp_dir().join(format!("swarm-routing-read-{}", id()));
    std::fs::create_dir(&root).unwrap();
    let path = root.join("eliot.db");
    let at = super::now_ms();
    let mut store = Store::open(&path).unwrap();
    let mut workflow = WorkflowDefinition::default();
    workflow.gate.claim = "owner".into();
    let harness = SUPPORTED_HARNESSES[0];
    let routes = RoutesDefinition {
        account: [("fixture".into(), AccountDefinition { max_live: 1, reserve: 0 })].into(),
        route: vec![RouteDefinition {
            id: "fixture".into(),
            harness: harness.into(),
            model: "fixture".into(),
            family: "fixture".into(),
            account: "fixture".into(),
            priority: 0,
            fallback: vec![],
            price: json!("unknown"),
            verified_version: "1".into(),
            legacy_profile: None,
        }],
        ..RoutesDefinition::default()
    };
    store
        .bootstrap_definitions(
            Some(&workflow),
            Some(SettingsRouteUpdate { expected_rev: 0, definition: routes }),
            false,
            None,
        )
        .unwrap();
    let project = "fixture-project";
    let checkout = root.to_string_lossy().into_owned();
    store.upsert_project_registration("owner", &ProjectRegistrationInput {
        id: project.into(),
        checkout: checkout.clone(),
        repo_common_dir: checkout,
        git: None,
        profiles: vec!["fixture".into()],
        actions: vec![],
    }, at).unwrap();

    let affected = id();
    let neighbor = id();
    let gate_id = id();
    let gate = json!({
        "id": gate_id, "task_id": affected, "rev": 1, "gen": 0,
        "workflow_rev": 1, "policy_rev": 0, "state": "open",
        "subject": {"kind":"claim","route_binding":{
            "route_id":"fixture","routes_rev":1,"harness":harness,"verified_version":"1",
            "model":"fixture","account_id":"fixture","process_profile_id":"fixture",
            "process_profile_rev":"fixture"
        }},
        "basis":"fixture",
        "qualification":{"version":"1","target":{
            "route_id":"fixture","harness":harness,"model":"fixture","account_id":"fixture",
            "process_profile_id":"fixture","process_profile_rev":"fixture",
            "credential_selector":null,"executable":null
        }},
        "decision_id":null
    });
    {
        // Retain only the ordinary claim wait and an unrelated Owner-held Task.
        // The route status and Inbox result are computed by the production Store.
        let db = Connection::open(&path).unwrap();
        for (task, reason, gate) in [
            (&affected, "gate:claim", Some(gate.to_string())),
            (&neighbor, "blocked:input", None),
        ] {
            db.execute(
                "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
                     project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
                     counters,created_at,updated_at,held_reason,gate_wait)
                 VALUES (?1,1,0,'held','fixture','[]','report','direct',0,'[]',
                     ?2,?1,1,0,0,'{}',?3,?3,?4,?5)",
                params![task, project, at, reason, gate],
            ).unwrap();
            db.execute(
                "INSERT INTO export_pending(task_id,rev,definition) VALUES (?1,1,'{}')",
                [task],
            ).unwrap();
        }
    }
    let readers = ProjectionReaders::new(path);
    readers.bind_task_routing(&store, Ok(Default::default())).unwrap();
    let read = || {
        readers.read_with_task_routing(|snapshot| {
            snapshot.owner_projection_from_snapshot(at, &Default::default(), Some(OwnerInboxPage {
                after: None,
                aged_only: false,
                limit: 20,
            }))
        }).unwrap().items
    };
    let before = read();
    let revision = store.prepare_settings_history(
        None, &"a".repeat(64), &[SettingsSection::Routing], "owner", at, None,
    ).unwrap();
    let during = read();
    let select = |items: Vec<eliot_core::api::OwnerInboxItem>, task: &str| {
        items.into_iter().find(|item| item.subject == format!("task:{task}")).unwrap()
    };
    assert_eq!(select(before.clone(), &neighbor), select(during.clone(), &neighbor));
    assert_ne!(select(before, &affected).detail.as_deref(), Some("Executor route could not be verified."));
    let item = select(during, &affected);
    assert_eq!(item.detail.as_deref(), Some("Executor route could not be verified."));
    assert!(item.choices.iter().any(|choice| choice.method == "task.get"));
    assert!(!item.choices.iter().any(|choice| choice.method == "task.gate.decide"));
    let error = store.decide_task_gate("owner", &TaskGateDecisionRequest {
        id: id(),
        task_id: affected,
        expected_rev: 1,
        gate_id,
        reject: None,
    }, &Default::default(), at).err().expect("writer must reject while routing is pending");
    assert_eq!(error.code, eliot_core::ErrorCode::Conflict, "{error:?}");
    assert_eq!(error.failure_where.as_deref(), Some("settings.task_routing.input"));
    assert!(revision > 0);
    drop(readers);
    drop(store);
    let _ = std::fs::remove_dir_all(&root);
}

#[cfg(test)]
#[test]
fn owner_inbox_does_not_schedule_parked_start() {
    use eliot_store::{OwnerInboxPage, ProjectRegistrationInput, Store};
    use rusqlite::{Connection, params};
    use serde_json::json;

    crate::register_test_harness_metadata();
    let id = || ulid::Ulid::generate().to_string();
    let root = std::env::temp_dir().join(format!("swarm-parked-start-{}", id()));
    std::fs::create_dir(&root).unwrap();
    let path = root.join("eliot.db");
    let at = super::now_ms();
    let due = at + 2_000;
    let mut store = Store::open(&path).unwrap();
    let project = "fixture-project";
    let checkout = root.to_string_lossy().into_owned();
    store.upsert_project_registration("owner", &ProjectRegistrationInput {
        id: project.into(),
        checkout: checkout.clone(),
        repo_common_dir: checkout,
        git: None,
        profiles: vec![],
        actions: vec![],
    }, at).unwrap();

    let parked = id();
    let parked_attempt = id();
    let stopping = id();
    let stopping_attempt = id();
    let custody = format!("task-custody:{parked_attempt}");
    let detail = "Runtime journal frame format or sequence is invalid";
    let parked_counters = json!({"waits": {(custody.clone()): {
        "value": {
            "reason": "task_custody_unproven", "next_at_ms": null,
            "next_step": detail, "owner_action": null
        },
        "since": at
    }}});
    {
        let db = Connection::open(&path).unwrap();
        for (task, attempt, kind, attempt_status, diagnosis, parked_wait, counters) in [
            (&parked, &parked_attempt, "start", "starting", detail, true, parked_counters),
            (&stopping, &stopping_attempt, "stop", "stopping", "Runtime is still draining", false, json!({})),
        ] {
            let op = id();
            db.execute(
                "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
                     project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
                     counters,created_at,updated_at,current_attempt_id)
                 VALUES (?1,1,1,'claimed','fixture','[]','report','direct',0,'[]',
                     ?2,?1,1,0,0,?3,?4,?4,?5)",
                params![task, project, counters.to_string(), at, attempt],
            ).unwrap();
            db.execute(
                "INSERT INTO export_pending(task_id,rev,definition) VALUES (?1,1,'{}')",
                [task],
            ).unwrap();
            db.execute(
                "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
                     budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
                 VALUES (?1,1,?2,1,'executor',1,?3,'reserved','unknown',?4,'{}',?5,?5)",
                params![task, attempt, attempt_status, due, at],
            ).unwrap();
            let reason = json!({"reason": null, "wait": {
                "detail": diagnosis, "failures": 1, "retry_at_ms": due, "owner_wait": parked_wait
            }});
            let scope = json!({"task": task, "rev": 1, "gen": 1, "op_id": op, "attempt_id": attempt});
            db.execute(
                "INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,reason,
                     state,scope_json,created_at,updated_at)
                 VALUES (?1,?2,1,1,?3,?4,?5,'unknown',?6,?7,?7)",
                params![op, task, attempt, kind, reason.to_string(), scope.to_string(), at],
            ).unwrap();
        }
    }
    let result = store.owner_projection_from_snapshot(at, &Default::default(), Some(OwnerInboxPage {
        after: None,
        aged_only: false,
        limit: 20,
    })).unwrap();
    let custody = result.items.iter().find(|item| item.subject == custody).unwrap();
    let custody_wait = custody.wait.as_ref().unwrap();
    assert_eq!(custody_wait.next_at_ms, None);
    assert_eq!(custody_wait.next_step, detail);
    assert!(!result.items.iter().any(|item| item.subject == format!("task:{parked}")));
    let live_stop = result.items.iter().find(|item| item.subject == format!("task:{stopping}")).unwrap();
    assert_eq!(live_stop.detail.as_deref(), Some("Runtime is still draining"));
    assert_eq!(live_stop.wait.as_ref().unwrap().next_at_ms, Some(due));
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(test)]
#[test]
fn owner_inbox_projects_only_live_task_stall_envelopes() {
    use eliot_core::{api::OwnerInboxKind, limits::NATIVE_PROGRESS_STALLED_REASON};
    use eliot_store::{OwnerInboxPage, ProjectRegistrationInput, Store};
    use rusqlite::{Connection, params};
    use serde_json::json;

    crate::register_test_harness_metadata();
    let id = || ulid::Ulid::generate().to_string();
    let root = std::env::temp_dir().join(format!("swarm-task-stalls-{}", id()));
    std::fs::create_dir(&root).unwrap();
    let path = root.join("eliot.db");
    let at = super::now_ms();
    let mut store = Store::open(&path).unwrap();
    let project = "fixture-project";
    let checkout = root.to_string_lossy().into_owned();
    store.upsert_project_registration("owner", &ProjectRegistrationInput {
        id: project.into(),
        checkout: checkout.clone(),
        repo_common_dir: checkout,
        git: None,
        profiles: vec![],
        actions: vec![],
    }, at).unwrap();

    let task = id();
    let attempt = id();
    let runtime = id();
    let turn_subject = format!("turn-stall:task:{runtime}:turn:1");
    let check = id();
    let stale = id();
    let check_subject = format!("task-check-stall:{check}");
    let db = Connection::open(&path).unwrap();
    db.execute(
        "INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
             project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
             counters,created_at,updated_at,current_attempt_id)
         VALUES (?1,2,1,'running','fixture','[]','report','direct',0,'[]',
             ?2,?1,1,0,0,'{}',?3,?3,?4)",
        params![task, project, at, attempt],
    ).unwrap();
    db.execute(
        "INSERT INTO export_pending(task_id,rev,parent_rev,definition)
         VALUES (?1,1,NULL,'{}'),(?1,2,1,'{}')",
        [&task],
    ).unwrap();
    db.execute(
        "INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
             budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
         VALUES (?1,1,?2,2,'executor',1,'running','spent','observed',?3,'{}',?3,?3)",
        params![task, attempt, at],
    ).unwrap();
    db.execute(
        "INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,
             state,scope_json,created_at,updated_at,source_state)
         VALUES (?1,?2,2,1,?3,'start','applied','{}',?4,?4,'open')",
        params![runtime, task, attempt, at],
    ).unwrap();
    for (check_run, rev) in [(&check, 2), (&stale, 1)] {
        db.execute(
            "INSERT INTO check_runs(id,task_id,rev,gen,attempt_id,subject_key,check_id,
                 attempt_n,status,command,started_at)
             VALUES (?1,?2,?3,1,?4,'fixture','probe',1,'running','{}',?5)",
            params![check_run, task, rev, attempt, at],
        ).unwrap();
        store.record_task_check_stall(check_run, "probe", 60_000, 0, 0, 0, 0, at).unwrap();
    }
    // Seed a retained turn Envelope; the check Envelopes above use the real writer.
    let evidence = json!({"reason":NATIVE_PROGRESS_STALLED_REASON,
        "next_step":"No native activity for 60 seconds.", "next_at_ms":null,"owner_action":null});
    db.execute(
        "INSERT INTO messages(delivery_id,sender,recipient,recipient_generation,
             thread,mode,text,content_digest,admitted_at,wake)
         VALUES (?1,'swarm',0,0,?2,'queue',?3,zeroblob(32),?4,0)",
        params![format!("{}/owner", id()), turn_subject, evidence.to_string(), at],
    ).unwrap();

    let read = |store: &Store| store.owner_projection_from_snapshot(at, &Default::default(),
        Some(OwnerInboxPage { after: None, aged_only: false, limit: 20 })).unwrap();
    let projection = read(&store);
    assert_eq!(projection.tasks_without_progress, 1);
    assert_eq!(store.owner_projection_from_snapshot(at, &Default::default(), None)
        .unwrap().tasks_without_progress, 1);
    let items = projection.items;
    let mut stalls: Vec<_> = items.iter()
        .filter(|item| item.reason == NATIVE_PROGRESS_STALLED_REASON).collect();
    stalls.sort_by(|left, right| left.subject.cmp(&right.subject));
    assert_eq!(stalls.iter().map(|item| item.subject.as_str()).collect::<Vec<_>>(),
        vec![check_subject.as_str(), turn_subject.as_str()]);
    for item in stalls {
        assert_eq!(item.kind, OwnerInboxKind::TaskWait);
        assert!(!item.blocks_work);
        assert_eq!(item.choices.len(), 1);
        assert_eq!(item.choices[0].method, "task.get");
        assert_eq!(item.choices[0].args["task_id"], json!(task));
    }
    store.clear_task_check_stall(&check, at + 1).unwrap();
    db.execute("UPDATE task_runtime_intents SET source_state='closed' WHERE op_id=?1",
        [&runtime]).unwrap();
    let projection = read(&store);
    assert_eq!(projection.tasks_without_progress, 0);
    assert!(!projection.items.iter().any(|item| item.reason == NATIVE_PROGRESS_STALLED_REASON));
    drop(db);
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(test)]
#[test]
fn task_cleanup_query_cost_diagnostic() {
    use rusqlite::{Connection, params};
    crate::register_test_harness_metadata();
    let root = std::env::temp_dir().join(format!("swarm-cleanup-plan-{}", ulid::Ulid::generate()));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("eliot.db");
    let mut store = eliot_store::Store::open(&path).unwrap();
    let project = "fixture-project";
    let checkout = root.to_string_lossy().into_owned();
    store.upsert_project_registration("owner", &eliot_store::ProjectRegistrationInput {
        id: project.into(), checkout: checkout.clone(), repo_common_dir: checkout,
        git: None, profiles: vec![], actions: vec![],
    }, 10).unwrap();
    drop(store);
    let mut db = Connection::open(&path).unwrap();
    db.execute_batch("PRAGMA foreign_keys=ON;").unwrap();
    let seed = |db: &mut Connection, count: usize| {
        let tx = db.transaction().unwrap();
        for i in 0..count {
            let task = ulid::Ulid::generate().to_string();
            let attempt = ulid::Ulid::generate().to_string();
            let op = ulid::Ulid::generate().to_string();
            let workspace = format!("task:{attempt}");
            let phase = if i % 10 == 0 {"ready"} else {"removed"};
            tx.execute("INSERT INTO tasks(id,rev,gen,status,request,scope,kind,mode,review,depends,
                project_id,budget_root_id,creation_workflow_rev,attempts_left,wall_left_ms,
                counters,created_at,updated_at,current_attempt_id)
                VALUES (?1,1,1,?2,'fixture','[]','change','direct',0,'[]',
                ?3,?1,1,0,0,'{}',10,10,?4)",
                params![task, if i == 0 && count == 1 {"done"} else {"cancelled"}, project, attempt]).unwrap();
            tx.execute("INSERT INTO export_pending(task_id,rev,parent_rev,definition)
                VALUES (?1,1,NULL,'{}')", [&task]).unwrap();
            tx.execute("INSERT INTO task_attempts(task_id,gen,attempt_id,authorized_rev,role,n,status,
                budget_charge,native_work,deadline_ms,route_binding_json,created_at,updated_at)
                VALUES (?1,1,?2,1,'executor',1,'stopped','spent','observed',10,'{}',10,10)",
                params![task, attempt]).unwrap();
            tx.execute("INSERT INTO workspaces(id,target_generation,project,repo_path,repo_common_dir,
                requested_branch,base_oid,worktree_path,frozen_setup,phase,updated_at)
                VALUES (?1,1,?2,'fixture-repo','fixture-repo',?3,'fixture-base',?1,'[]',?4,10)",
                params![workspace, project, attempt, phase]).unwrap();
            tx.execute("INSERT INTO task_attempt_custody(task_id,gen,attempt_id,custody_namespace,
                workspace_id,updated_at) VALUES (?1,1,?2,?2,?3,10)",
                params![task, attempt, workspace]).unwrap();
            tx.execute("INSERT INTO task_runtime_intents(op_id,task_id,rev,gen,attempt_id,kind,
                state,scope_json,created_at,updated_at)
                VALUES (?1,?2,1,1,?3,'start','applied',json_object('op_id',?1),10,10)",
                params![op, task, attempt]).unwrap();
        }
        tx.commit().unwrap();
    };
    seed(&mut db, 1);
    let key: String = db.query_row("SELECT id FROM tasks WHERE status='done'", [], |r|r.get(0)).unwrap();
    // Literal expansion of TASK_WORKSPACE_CLEANUPS at the base SHA. Stage only.
    let cleanup = r###"
    SELECT i.scope_json,c.task_id,j.id,j.state,t.rev,
           CASE WHEN j.id IS NULL THEN c.updated_at
                WHEN j.state='planned' AND (
                    j.outcome IS NULL
                    OR (j.outcome='gate' AND (c.gen<t.gen OR
                        json_extract(j.admissions,'$.effect')='remove_worktree'))
                    OR (j.outcome='update_acceptance' AND ((t.status IN ('done','cancelled') OR
            (c.gen<t.gen AND (a.role<>'executor' OR EXISTS (
                SELECT 1 FROM task_attempts newer
                JOIN task_attempt_custody nc USING(task_id,gen,attempt_id)
                JOIN workspaces nw ON nw.id=nc.workspace_id
                WHERE newer.task_id=c.task_id AND newer.gen>c.gen AND newer.gen<=t.gen
                  AND newer.role='executor' AND nw.phase='ready'
                  AND nw.agent IS NULL AND nw.target_generation=newer.gen))))
          AND NOT EXISTS (SELECT 1 FROM integration_steps pending
            WHERE pending.task_id=c.task_id AND pending.gen=c.gen AND pending.kind<>'cleanup'
              AND pending.state IN ('planned','sending','unknown'))
          AND NOT EXISTS (SELECT 1 FROM check_runs r
            WHERE r.task_id=c.task_id AND r.gen=c.gen AND r.attempt_id=c.attempt_id
              AND r.status IN ('queued','running'))
          AND NOT EXISTS (SELECT 1 FROM task_analysis_subjects s
            WHERE s.task_id=c.task_id AND s.closed_at IS NULL
              AND c.attempt_id IN (s.executor_attempt_id,s.analyst_attempt_id))))
                ) THEN j.updated_at
                WHEN j.state='planned' AND j.outcome='agent_not_quiescent'
                     AND c.updated_at>j.updated_at THEN c.updated_at
                ELSE j.updated_at+30000 END AS deadline
    FROM task_custody_with_workspace c
    JOIN tasks t ON t.id=c.task_id
    JOIN task_attempts a ON a.task_id=c.task_id AND a.gen=c.gen AND a.attempt_id=c.attempt_id
    JOIN task_runtime_intents i ON i.op_id=(
        SELECT s.op_id FROM task_runtime_intents s WHERE s.task_id=c.task_id AND s.gen=c.gen
          AND s.attempt_id=c.attempt_id AND s.kind='start' ORDER BY s.created_at,s.rev,s.op_id LIMIT 1)
    LEFT JOIN integration_steps j ON j.id=(
        SELECT s.id FROM integration_steps s WHERE s.task_id=t.id AND s.gen=c.gen AND s.kind='cleanup'
          AND json_extract(s.input,'$.scope.attempt_id')=c.attempt_id
          AND NOT (s.state='cancelled' AND s.outcome IS 'restart_clean_authority_invalid')
          AND json_extract(s.admissions,'$.effect') IS NOT 'remove_remote_branch'
        ORDER BY (s.state IN ('planned','sending','unknown')) DESC,s.updated_at DESC,s.id DESC LIMIT 1)
    WHERE c.workspace_json IS NOT NULL AND c.workspace_state<>'removed'
      AND (((t.status IN ('done','cancelled') OR
            (c.gen<t.gen AND (a.role<>'executor' OR EXISTS (
                SELECT 1 FROM task_attempts newer
                JOIN task_attempt_custody nc USING(task_id,gen,attempt_id)
                JOIN workspaces nw ON nw.id=nc.workspace_id
                WHERE newer.task_id=c.task_id AND newer.gen>c.gen AND newer.gen<=t.gen
                  AND newer.role='executor' AND nw.phase='ready'
                  AND nw.agent IS NULL AND nw.target_generation=newer.gen))))
          AND NOT EXISTS (SELECT 1 FROM integration_steps pending
            WHERE pending.task_id=c.task_id AND pending.gen=c.gen AND pending.kind<>'cleanup'
              AND pending.state IN ('planned','sending','unknown'))
          AND NOT EXISTS (SELECT 1 FROM check_runs r
            WHERE r.task_id=c.task_id AND r.gen=c.gen AND r.attempt_id=c.attempt_id
              AND r.status IN ('queued','running'))
          AND NOT EXISTS (SELECT 1 FROM task_analysis_subjects s
            WHERE s.task_id=c.task_id AND s.closed_at IS NULL
              AND c.attempt_id IN (s.executor_attempt_id,s.analyst_attempt_id))) OR EXISTS (
        SELECT 1 FROM integration_steps retained
        WHERE retained.id=j.id AND retained.kind='cleanup'
          AND retained.state IN ('planned','sending','unknown','failed')
          AND json_extract(retained.admissions,'$.restart_clean_release') IS NOT NULL
      ) OR EXISTS (
        SELECT 1 FROM task_attempts successor
        JOIN task_runtime_intents next_start ON next_start.task_id=successor.task_id
          AND next_start.gen=successor.gen AND next_start.attempt_id=successor.attempt_id
          AND next_start.kind='start' AND next_start.state='planned' AND next_start.rev=t.rev
        JOIN task_custody_with_workspace successor_c ON successor_c.task_id=successor.task_id
          AND successor_c.gen=successor.gen AND successor_c.attempt_id=successor.attempt_id
        JOIN task_admissions launch ON launch.id=t.id AND launch.task_id=t.id
          AND launch.method='task.create_from_bound_launch'
        WHERE successor.task_id=t.id AND successor.gen=t.gen
          AND successor.attempt_id=t.current_attempt_id AND successor.role='executor'
          AND successor.status='starting' AND successor.authorized_rev=t.rev
          AND successor_c.workspace_json IS NULL
          AND t.status IN ('claimed','running')
          AND c.gen<successor.gen AND c.workspace_ready=1 AND c.workspace_state='ready'
          AND json_extract(launch.receipt,'$.binding.branch') IS NOT NULL
          AND json_extract(launch.receipt,'$.binding.base_oid') IS NOT NULL
          AND json_extract(c.workspace_json,'$.requested_branch')=
              json_extract(launch.receipt,'$.binding.branch')
          AND json_extract(c.workspace_json,'$.base_oid')=
              json_extract(launch.receipt,'$.binding.base_oid')
          AND (a.status IN ('stopped','parked') OR
               (a.status='lost' AND a.native_work='confirmed_absent'
                AND json_extract(c.stop_proof_json,'$.kind')='confirmed_absent'))
          AND c.stop_proof_json IS NOT NULL
          AND ((json_extract(c.stop_proof_json,'$.kind')='process_exited'
                AND json_extract(c.stop_proof_json,'$.identity.host_boot_id')=json_extract(c.process_identity_json,'$.host_boot_id')
                AND json_extract(c.stop_proof_json,'$.identity.pid')=json_extract(c.process_identity_json,'$.pid')
                AND json_extract(c.stop_proof_json,'$.identity.start_time')=json_extract(c.process_identity_json,'$.start_time'))
            OR (json_extract(c.stop_proof_json,'$.kind')='confirmed_absent'
                AND c.process_identity_json IS NULL))
          AND EXISTS (SELECT 1 FROM task_analysis_subjects s
            WHERE s.task_id=t.id AND s.gen>=c.gen AND s.gen<successor.gen
              AND s.executor_attempt_id=c.attempt_id
              AND s.closed_at IS NOT NULL
              AND json_extract(s.verdict,'$.request.verdict')='restart_clean'
              AND (json_extract(s.verdict,'$.restart_clean_applied')=1 OR EXISTS (
                SELECT 1 FROM events e WHERE e.kind='task.analysis_resolved' AND e.ts=s.closed_at
                  AND json_extract(e.data,'$.scope.task')=s.task_id
                  AND json_extract(e.data,'$.scope.gen')=s.gen
                  AND json_extract(e.data,'$.scope.attempt_id')=s.analyst_attempt_id
                  AND json_extract(e.data,'$.verdict_id')=json_extract(s.verdict,'$.request.id')
                  AND json_extract(e.data,'$.status')='ready')))
          AND NOT EXISTS (SELECT 1 FROM task_runtime_intents pending
            WHERE pending.task_id=c.task_id AND pending.gen=c.gen AND pending.attempt_id=c.attempt_id
              AND pending.kind IN ('start','stop','readback','revision_changed')
              AND pending.state IN ('planned','sending','unknown'))
      ))
      AND (j.id IS NULL OR j.state NOT IN ('done','cancelled'))"###;
    let measure = |db: &Connection, label, sql: &str, bindings: &[&dyn rusqlite::ToSql]| {
        let mut plan = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let plan = plan.query_map(bindings, |row|row.get::<_,String>(3)).unwrap()
            .collect::<rusqlite::Result<Vec<_>>>().unwrap();
        let mut stmt = db.prepare(sql).unwrap();
        let rows = stmt.query_map(bindings, |r|Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?))).unwrap()
            .collect::<rusqlite::Result<Vec<_>>>().unwrap();
        println!("{label}: vm_steps={} rows={} plan={plan:?}",
            stmt.get_status(rusqlite::StatementStatus::VmStep), rows.len());
        rows
    };
    for history in [0, 2000] {
        if history != 0 { seed(&mut db, history); }
        let outer = format!("SELECT task_id,deadline FROM ({cleanup}) WHERE task_id=?1 AND deadline<=?2 ORDER BY deadline,scope_json");
        let filtered = cleanup.replacen("WHERE c.workspace_json IS NOT NULL",
            "WHERE t.id=?1 AND c.workspace_json IS NOT NULL", 1);
        assert_ne!(filtered, cleanup);
        let explicit = format!("SELECT task_id,deadline FROM ({filtered}) WHERE task_id=?1 AND deadline<=?2 ORDER BY deadline,scope_json");
        println!("history={history}");
        let old = measure(&db, "scoped as shipped", &outer, &[&key,&20_i64]);
        let new = measure(&db, "scoped explicit predicate", &explicit, &[&key,&20_i64]);
        assert_eq!(old, vec![(key.clone(),10)]);
        assert_eq!(new, old);
        let global = format!("SELECT task_id, MIN(deadline) FROM ({cleanup}) GROUP BY task_id");
        let expected = 1 + history / 10;
        let global_before = measure(&db, "global cleanup branch only", &global, &[]);
        assert_eq!(global_before.len(), expected);
        if history != 0 {
            // Scratch database only. Preserve exact first-Start ordering including ties.
            db.execute_batch("CREATE INDEX diagnostic_task_first_start
                ON task_runtime_intents(task_id,gen,attempt_id,created_at,rev,op_id)
                WHERE kind='start';").unwrap();
            let indexed = measure(&db, "scoped with first-start index", &outer, &[&key,&20_i64]);
            assert_eq!(indexed, old);
            let indexed_global = measure(&db, "global with first-start index", &global, &[]);
            assert_eq!(indexed_global, global_before);
        }
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
