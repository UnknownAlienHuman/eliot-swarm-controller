//! Daemon status, retention and drain readbacks over the existing Router state.

use super::{Router, RpcParams, RpcReply, STATUS_BLOCKER_MAX};
use crate::common::OrJsonError;
use eliot_core::ErrorCode;
use eliot_core::{
    Agent, AgentState, Command, Error, Result, SecretPolicy,
    api::{
        AutonomyRequest, AutonomyResponse, DaemonHealthSummary, DaemonSidebarRequest,
        DaemonSidebarResponse, DaemonStatusRequest, DaemonStatusResponse, DrainReport,
        OwnedProcessKind, OwnedProcessSummary, OwnerInboxKind, RetentionView, RunningTurnSummary,
        StatusBlocker, UnsettledCommandSummary, WorkspaceCustodyView,
    },
};
use eliot_plugin::sync::LockExt;
use eliot_store::Store;
use std::collections::{BTreeMap, HashSet};

struct ControlFacts {
    agents: Vec<Agent>,
    agents_total: usize,
    active_observers: Vec<bool>,
    unsettled_commands: Vec<Command>,
    unsettled_total: usize,
    live_owners: Vec<eliot_store::LiveProcessOwner>,
    live_owners_total: usize,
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
        let readers = self.inner.projection_readers.clone();
        let confirmed = self.confirmed_stuck();
        let snapshot = tokio::task::spawn_blocking(move || {
            readers.read_with_task_routing(|store| {
                let projection =
                    store.owner_projection_from_snapshot(super::now_ms(), &confirmed, None)?;
                let facts = Self::read_control_facts_from(store, true)?;
                Ok((
                    projection,
                    facts,
                    store.retention_watermark()?,
                    store.retention_space_status()?,
                    store.agent_count()?,
                    store.count_queued_commands()?,
                    store.list_unsettled_commands(STATUS_BLOCKER_MAX)?,
                    store.count_unsettled_commands()?,
                    store.list_harness_checks()?,
                ))
            })
        });
        let (
            projection,
            facts,
            pruned_through,
            space,
            agent_count,
            queued_commands_count,
            unsettled_commands,
            unsettled_total,
            harness_checks,
        ) = snapshot
            .await
            .map_err(|_| Error::new(ErrorCode::Internal, "daemon status reader failed"))??;
        // Do not queue a read-only status call behind a stalled commit.
        let write_faulted = self.inner.store.last_write_faulted();
        let blockers = self.status_blockers_from(&facts, write_faulted);
        let drain = Self::drain_report_from(&facts);
        // Broken Task routes are collected into the projection itself, so
        // naming them here needs no second read and no page of items.
        let eliot_store::OwnerProjection {
            owner_inbox,
            liveness,
            command_without_dispatcher,
            tasks_without_progress,
            unreadable_task_waits,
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
        let automation_tasks = self.inner.worker_tasks.lock_recover().clone();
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
            unreadable_task_waits,
            command_without_dispatcher: Some(command_without_dispatcher),
            build_identity: Some(crate::build_identity::current().clone()),
            state: if mode == "open" { "running" } else { mode }.to_owned(),
            admission: mode.to_owned(),
            agents: usize::try_from(agent_count)
                .map_err(|_| Error::new(ErrorCode::Internal, "Agent count is invalid"))?,
            store_write_faulted: write_faulted,
            project_git_fallbacks: self.inner.monitoring.project_git_fallbacks(),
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

    fn drain_report_from(facts: &ControlFacts) -> DrainReport {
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
        DrainReport {
            running_turns_count,
            running_turns,
            running_turns_truncated,
            unsettled_commands_count,
            unsettled_commands: unsettled_details,
            unsettled_commands_truncated,
            owned_processes_count,
            owned_processes,
            owned_processes_truncated,
        }
    }

    async fn read_control_facts(&self, report_drain: bool) -> Result<(ControlFacts, bool)> {
        let facts = self
            .inner
            .store
            .read(|store| Self::read_control_facts_from(store, report_drain))?;
        Ok((facts, self.inner.store.last_write_faulted()))
    }

    fn read_control_facts_from(store: &Store, report_drain: bool) -> Result<ControlFacts> {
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
        let unsettled_commands = store.list_unsettled_commands(STATUS_BLOCKER_MAX)?;
        let unsettled_total = store.count_unsettled_commands()?;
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
        })
    }

    pub(super) async fn status_blockers(&self) -> Result<Vec<StatusBlocker>> {
        let (facts, write_faulted) = self.read_control_facts(false).await?;
        Ok(self.status_blockers_from(&facts, write_faulted))
    }

    pub(super) async fn blockers_and_drain(&self) -> Result<(Vec<StatusBlocker>, DrainReport)> {
        let (facts, write_faulted) = self.read_control_facts(true).await?;
        Ok((
            self.status_blockers_from(&facts, write_faulted),
            Self::drain_report_from(&facts),
        ))
    }

    fn status_blockers_from(
        &self,
        facts: &ControlFacts,
        write_faulted: bool,
    ) -> Vec<StatusBlocker> {
        let mut blockers = Vec::new();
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
