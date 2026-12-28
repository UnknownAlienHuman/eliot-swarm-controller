//! Owner-scoped failure diagnosis: `diagnose` assembles a bounded causal
//! chain from existing events and readbacks, with no new store of record.
//! The chain is the command lifecycle (code, message, `where`), the related
//! turn outcomes and their `preceded_by` links, process exits with codes,
//! the last stderr lines, and a previous-run crash marker when the terminal
//! failure has no classified origin. The one-line summary always starts
//! with the failure origin when a failure was observed.

use super::{Principal, Router, require_owner};
use super::{RpcParams, RpcReply};
use crate::common::now_ms;
use eliot_core::ErrorCode;
use eliot_core::{
    Command, Error, Event, Result, Turn,
    api::{
        CrashMarker, DiagnoseRequest, DiagnoseResponse, DiagnoseStep, MAX_DIAGNOSE_STEPS,
        MAX_DIAGNOSE_SUMMARY_CHARS,
    },
};
use eliot_plugin::sync::LockExt;
use serde_json::Value;

const MAX_TURNS_PER_DIAGNOSIS: usize = 8;
const MAX_LOSS_EVENTS_PER_DIAGNOSIS: usize = 2;

impl Router {
    pub(super) async fn diagnose(
        &self,
        params: RpcParams<'_, eliot_core::api::DiagnoseRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::DiagnoseResponse>> {
        require_owner(principal)?;
        let request: DiagnoseRequest = params.decode()?;
        request.validate()?;
        let target = request.target.trim().to_owned();
        let response = self.diagnose_target(&target).await?;
        request
            .validate_response(&response)
            .map_err(|_| Error::new(ErrorCode::Internal, "diagnose response failed validation"))?;
        RpcReply::encode_internal(response, "diagnose response could not be encoded")
    }

    async fn diagnose_target(&self, target: &str) -> Result<DiagnoseResponse> {
        let previous_crash = self
            .inner
            .previous_crash
            .lock_recover()
            .clone()
            .filter(|marker| marker.validate().is_ok());
        if let Some((agent, turn_id)) = target.split_once(':')
            && !agent.is_empty()
            && !turn_id.is_empty()
            && !turn_id.contains(':')
        {
            return self
                .diagnose_turn(agent, turn_id, target, previous_crash)
                .await;
        }
        let is_command = match self
            .inner
            .store
            .read(|snapshot| snapshot.get_command(target))
        {
            Ok(command) => command.is_some(),
            Err(error) if error.code == ErrorCode::Invalid => false,
            Err(error) => return Err(error),
        };
        if is_command {
            return self.diagnose_command(target, target, previous_crash).await;
        }
        let is_agent = match self.inner.store.read(|snapshot| snapshot.get_agent(target)) {
            Ok(agent) => agent.is_some(),
            Err(error) if error.code == ErrorCode::Invalid => false,
            Err(error) => return Err(error),
        };
        if is_agent {
            return self.diagnose_agent(target, target, previous_crash).await;
        }
        if let Some(step) = crate::logging::admission_refusal(&self.inner.data_root, target) {
            let steps = vec![step];
            return Ok(DiagnoseResponse {
                target: target.to_owned(),
                summary: summary_for(target, &steps, "admission"),
                steps,
                attention_steps: Vec::new(),
                preceded_by: None,
                previous_crash: None,
            });
        }
        Err(Error::new(
            ErrorCode::NotFound,
            format!("diagnose target {target} is not a command, Agent or agent:turn"),
        ))
    }

    async fn diagnose_command(
        &self,
        command_id: &str,
        target: &str,
        previous_crash: Option<CrashMarker>,
    ) -> Result<DiagnoseResponse> {
        let store = self.inner.store.readers().snapshot()?;
        let command = store.get_command(command_id)?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                format!("command {command_id} was not found"),
            )
        })?;
        // A start command's own outcome can be `ready` while the failure it
        // produced sits on its linked input expansion (`<id>/send`), the
        // command that actually settled the turn. Diagnosing the start alone
        // would report success, so follow that exact link when it exists.
        let linked_send = if eliot_core::is_start_verb(&command.verb) {
            store.get_linked_send(command_id)?.filter(|linked| {
                linked.target == command.target && linked.generation == command.generation
            })
        } else {
            None
        };
        let mut steps = vec![command_step(&command)];
        if command.verb == "send"
            && matches!(
                command.state,
                eliot_core::CommandState::Accepted | eliot_core::CommandState::Queued
            )
        {
            let blockers = store.queued_send_gate_blockers(command_id)?;
            if !blockers.is_empty() {
                steps.push(DiagnoseStep {
                    kind: "dispatch_fence".to_owned(),
                    code: Some("send_outcome_gate_closed".to_owned()),
                    message: Some(format!(
                        "Queued SEND {} is blocked by {}",
                        command.id,
                        blockers
                            .iter()
                            .map(|blocker| format!(
                                "{} {} is {}",
                                blocker.verb.as_deref().unwrap_or(&blocker.kind),
                                blocker.id,
                                blocker.state
                            ))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )),
                    failure_where: None,
                    origin: Some("swarm".to_owned()),
                    origin_evidence: None,
                    exit_code: None,
                    ntstatus: None,
                    at: None,
                });
            }
        }
        if let Some(linked) = &linked_send {
            steps.push(command_step(linked));
        }
        let mut preceded_by = None;
        let mut attention_steps = Vec::new();
        if let (Some(agent), Some(generation)) = (command.target.as_deref(), command.generation)
            && let Ok(turns) = store.list_turns(agent, generation, 32)
        {
            let task = linked_send
                .as_ref()
                .map(|send| send.id.as_str())
                .unwrap_or(command_id);
            if let Some(step) = provider_switch_step(&store, agent, generation, Some(task))? {
                steps.push(step);
            }
            for turn in turns {
                if steps.len() > MAX_TURNS_PER_DIAGNOSIS {
                    break;
                }
                let turn_command = store.turn_command_id(agent, generation, &turn.turn_id)?;
                // A turn belongs to this diagnosis only through a recorded
                // settlement link. Comparing two absent ids would otherwise
                // adopt an unrelated unmapped turn for a start that never had
                // a linked send.
                let settled_here = turn_command.as_deref() == Some(command_id)
                    || linked_send
                        .as_ref()
                        .is_some_and(|linked| turn_command.as_deref() == Some(linked.id.as_str()));
                if !settled_here {
                    continue;
                }
                attention_steps = store.recent_attention_steps(agent, Some(&turn.turn_id))?;
                if preceded_by.is_none() {
                    preceded_by = turn.preceded_by.clone();
                }
                steps.push(turn_step(
                    &turn,
                    store
                        .turn_terminal_event(agent, generation, &turn.turn_id)?
                        .as_ref(),
                ));
            }
            steps.extend(loss_steps(&store, agent, generation)?);
        }
        drop(store);
        let origin = chain_origin(&steps);
        Ok(DiagnoseResponse {
            target: target.to_owned(),
            summary: summary_for(target, &steps, "command"),
            steps: bounded_steps(steps),
            attention_steps,
            preceded_by,
            previous_crash: crash_if_unexplained(&origin, previous_crash),
        })
    }

    async fn diagnose_turn(
        &self,
        agent: &str,
        turn_id: &str,
        target: &str,
        previous_crash: Option<CrashMarker>,
    ) -> Result<DiagnoseResponse> {
        let store = self.inner.store.readers().snapshot()?;
        let generation = store
            .get_agent(agent)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("Agent {agent} was not found")))?
            .generation;
        let turn = store.get_turn(agent, generation, turn_id)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, format!("turn {turn_id} was not found"))
        })?;
        let mut steps = Vec::new();
        if let Some(command_id) = store.turn_command_id(agent, generation, turn_id)?
            && let Some(command) = store.get_command(&command_id)?
        {
            steps.push(command_step(&command));
        }
        let preceded_by = turn.preceded_by.clone();
        steps.push(turn_step(
            &turn,
            store
                .turn_terminal_event(agent, generation, turn_id)?
                .as_ref(),
        ));
        steps.extend(loss_steps(&store, agent, generation)?);
        let attention_steps = store.recent_attention_steps(agent, Some(turn_id))?;
        drop(store);
        let origin = chain_origin(&steps);
        Ok(DiagnoseResponse {
            target: target.to_owned(),
            summary: summary_for(target, &steps, "turn"),
            steps: bounded_steps(steps),
            attention_steps,
            preceded_by,
            previous_crash: crash_if_unexplained(&origin, previous_crash),
        })
    }

    async fn diagnose_agent(
        &self,
        agent: &str,
        target: &str,
        previous_crash: Option<CrashMarker>,
    ) -> Result<DiagnoseResponse> {
        let store = self.inner.store.readers().snapshot()?;
        let row = store.get_agent(agent)?.ok_or_else(|| {
            Error::new(ErrorCode::NotFound, format!("Agent {agent} was not found"))
        })?;
        let generation = row.generation;
        let model_mismatch = row
            .effective
            .as_ref()
            .and_then(|effective| effective["model_mismatch"].as_str());
        let native_activity = row.activity.as_ref();
        let native_blocker = store.native_child_archive_blocker(&row)?;
        let mut steps = vec![DiagnoseStep {
            kind: "agent".to_owned(),
            code: Some(if model_mismatch.is_some() {
                "model_mismatch".to_owned()
            } else {
                native_activity
                    .map_or_else(
                        || eliot_core::api::agent_state_name(row.state),
                        |activity| eliot_core::api::activity_state_name(activity.state),
                    )
                    .to_owned()
            }),
            message: model_mismatch
                .map(|message| bound_chars(message, 1024))
                .or(native_blocker)
                .or_else(|| {
                    (row.workspace_phase == Some(eliot_core::WorkspacePhase::Ready)
                        && row.branch.is_some()
                        && crate::work_truth::needs_commit_roots(
                            &row.harness,
                            &row.profile_snapshot,
                        ))
                    .then(|| crate::work_truth::REF_WRITE_REFUSAL.to_owned())
                }),
            failure_where: None,
            origin: model_mismatch.map(|_| "harness".to_owned()),
            origin_evidence: None,
            exit_code: None,
            ntstatus: None,
            at: (row.updated_at >= 0).then_some(row.updated_at),
        }];
        if let Some(policy @ ("allow" | "deny")) = row
            .profile_snapshot
            .get("native_subagents")
            .and_then(Value::as_str)
        {
            steps.push(DiagnoseStep {
                kind: "native_subagents".to_owned(),
                code: Some(policy.to_owned()),
                message: Some(format!("Frozen profile sets native_subagents = {policy}")),
                failure_where: None,
                origin: None,
                origin_evidence: None,
                exit_code: None,
                ntstatus: None,
                at: None,
            });
        }
        if let Some(gap) = store.latest_stream_gap(agent, generation)?
            && let Some(message) = gap.data.get("reason").and_then(Value::as_str)
            && eliot_core::api::HarnessCapabilities::declarations()
                .iter()
                .flat_map(|(_, caps)| caps.oversized_frame_prefixes)
                .any(|prefix| message.starts_with(prefix))
        {
            steps.push(DiagnoseStep {
                kind: "source".to_owned(),
                code: Some("frame_oversized".to_owned()),
                message: Some(bound_chars(message, 1024)),
                failure_where: None,
                origin: None,
                origin_evidence: None,
                exit_code: None,
                ntstatus: None,
                at: (gap.ts >= 0).then_some(gap.ts),
            });
        }
        let mut preceded_by = None;
        let mut commands = std::collections::HashSet::new();
        let mut unresolved = Vec::new();
        let mut restart_fences = Vec::new();
        if let Some(goal) = store.goal_get(agent, "eliot")?
            && (goal.status != eliot_core::api::GoalStatus::Cleared || goal.round_marker.is_some())
        {
            let state = goal.status.as_str();
            let reason = goal
                .blocked_reason
                .as_deref()
                .or(goal.paused_reason.as_deref())
                .or(goal.counters.last_retry_reason.as_deref());
            let mut message = format!("Goal {state}");
            if let Some(reason) = reason {
                message.push_str(&format!(" ({reason})"));
            }
            if (goal.counters.last_retry_reason.is_some()
                || matches!(
                    goal.blocked_reason.as_deref(),
                    Some("check_unrunnable" | "check_timeout" | "check_output_limit")
                ))
                && let Some(observation) = goal.counters.last_observation.as_deref()
            {
                message.push_str(". ");
                message.push_str(observation);
            }
            if let Some(marker) = &goal.round_marker {
                message.push_str(&format!(
                    ". Round {} is {}",
                    marker.round_key,
                    marker.state.as_str()
                ));
            }
            if goal.generation != generation {
                message.push_str(&format!(". Bound to generation {}", goal.generation));
            }
            steps.push(DiagnoseStep {
                kind: "goal".to_owned(),
                code: Some(state.to_owned()),
                message: Some(bound_chars(&message, 1024)),
                failure_where: None,
                origin: None,
                origin_evidence: None,
                exit_code: None,
                ntstatus: None,
                at: (goal.updated_at >= 0).then_some(goal.updated_at),
            });
        }
        if row.is_terminal()
            && let Some(blocked) = store.restart_resume_blocked(agent, generation)?
            && let Some(message) = blocked.get("message").and_then(Value::as_str)
        {
            unresolved.push(message.to_owned());
            restart_fences.push((message.to_owned(), "resume_blocked"));
        }
        if row.is_terminal()
            && let Some(reason) = store.restart_goal_custody_blocker(agent, generation)?
        {
            unresolved.push(reason.clone());
            restart_fences.push((reason, "goal_custody_blocked"));
        }
        if let Some(choice) = row.profile_choice.as_ref()
            && (!choice.skipped.is_empty() || choice.provider_failover.is_some())
        {
            let selection = format!("{} selected {}.", choice.role, row.profile);
            let message = if choice.skipped.is_empty() {
                selection
            } else {
                format!("{selection} {}", route_skips(choice))
            };
            steps.push(routing_step("selected", message, Some(row.created_at)));
        }
        if row
            .profile_choice
            .as_ref()
            .is_some_and(|choice| choice.provider_failover.is_some())
            && let Some(step) = provider_switch_step(&store, agent, generation, None)?
        {
            steps.push(step);
        }
        if let Some(step) = handoff_step(&store, agent, generation)? {
            steps.push(step);
        }
        let (command, turn) = store.agent_unknowns(agent)?;
        if let Some(command) = command {
            let mut step = command_step(&command);
            let settled_custody = match command.generation {
                Some(bound)
                    if command.verb == "stop"
                        && !row.observe_only
                        && (bound < row.generation
                            || (bound == row.generation && row.is_terminal())) =>
                {
                    store.has_owned_exit_and_reader_drain(agent, bound)?
                }
                _ => false,
            };
            unresolved.push(unknown_command_message(
                &command,
                row.observe_only,
                settled_custody,
            ));
            commands.insert(command.id.clone());
            step.message = unresolved.last().cloned();
            steps.push(step);
        }
        if let Some(turn) = turn {
            let mut step = turn_step(
                &turn,
                store
                    .turn_terminal_event(agent, turn.generation, &turn.turn_id)?
                    .as_ref(),
            );
            let reason = step.message.as_deref().map_or_else(String::new, |message| {
                format!("; {}", bound_chars(message, 256))
            });
            let action = if native_activity.is_some() {
                ""
            } else {
                "; resolve with swarm turn resolve using an exact Owner assertion"
            };
            unresolved.push(format!(
                "unknown turn {} (generation {}){reason}{action}",
                turn.turn_id, turn.generation
            ));
            step.message = unresolved.last().cloned();
            steps.push(step);
        }
        if let Some(command) = store.generation_start_command(agent, generation)? {
            commands.insert(command.id.clone());
            if command.state != eliot_core::CommandState::Applied {
                steps.push(command_step(&command));
            }
        }
        {
            let turns = store.list_turns(agent, generation, 32)?;
            for turn in turns {
                if steps.len() > MAX_TURNS_PER_DIAGNOSIS {
                    break;
                }
                if !matches!(
                    turn.outcome,
                    Some(
                        eliot_core::TurnOutcome::Failure
                            | eliot_core::TurnOutcome::Interrupted
                            | eliot_core::TurnOutcome::Unknown
                    )
                ) {
                    continue;
                }
                if preceded_by.is_none() {
                    preceded_by = turn.preceded_by.clone();
                }
                // Prefer the command which settled this failure. The original
                // input association remains a distinct exact causal link.
                let mut causal = Vec::new();
                if let Some(id) = turn.preceded_by.as_ref() {
                    causal.push(id.clone());
                }
                if let Some(id) = store.turn_command_id(agent, generation, &turn.turn_id)? {
                    causal.push(id);
                }
                for id in causal {
                    if commands.insert(id.clone())
                        && let Some(command) = store.get_command(&id)?
                        && command.target.as_deref() == Some(agent)
                        && command.generation == Some(generation)
                    {
                        steps.push(command_step(&command));
                    }
                }
                steps.push(turn_step(
                    &turn,
                    store
                        .turn_terminal_event(agent, generation, &turn.turn_id)?
                        .as_ref(),
                ));
            }
        }
        steps.extend(loss_steps(&store, agent, generation)?);
        // Restart fences carry the Owner resume action. They join the chain
        // after command, turn and loss evidence: process evidence keeps
        // precedence, and a fence only fills an unclassified gap.
        for (message, code) in restart_fences {
            steps.push(DiagnoseStep {
                kind: "restart".to_owned(),
                code: Some(code.to_owned()),
                message: Some(bound_chars(&message, 1024)),
                failure_where: Some("daemon.restart.resume".to_owned()),
                origin: Some("swarm".to_owned()),
                origin_evidence: None,
                exit_code: None,
                ntstatus: None,
                at: (row.updated_at >= 0).then_some(row.updated_at),
            });
        }
        if row.is_terminal()
            && let Some(workspace) = store.get_workspace(agent)?
            && workspace.target_generation == generation
            && let Some(step) =
                worktree_removal_problem(workspace.outcome.as_ref(), workspace.updated_at)
        {
            steps.push(step);
        }
        // A provider hold is only the current reason when the Store marks it
        // as the wait reason for the active turn; a retained hold on a
        // terminal Agent is history and stays out of the reason chain.
        if let (Some(hold), native_notice) = store.agent_status_projection(&row)?
            && hold.waiting_for_active_turn
        {
            let mut message = eliot_core::api::agent_status_line(
                row.active_turn.as_deref(),
                Some(&hold),
                native_notice.as_ref(),
                now_ms(),
            )
            .unwrap_or_else(|| format!("Provider hold: {}", hold.kind.as_str()));
            message.push_str("; inspect with swarm provider holds");
            steps.push(DiagnoseStep {
                kind: "provider_hold".to_owned(),
                code: Some(hold.kind.as_str().to_owned()),
                message: Some(bound_chars(&message, 1024)),
                failure_where: None,
                origin: Some("provider".to_owned()),
                origin_evidence: None,
                exit_code: None,
                ntstatus: None,
                at: (hold.updated_at >= 0).then_some(hold.updated_at),
            });
        }
        let attention_steps = store.recent_attention_steps(agent, None)?;
        drop(store);
        let origin = chain_origin(&steps);
        Ok(DiagnoseResponse {
            target: target.to_owned(),
            summary: append_retained(&summary_for(target, &steps, "agent"), &unresolved),
            previous_crash: if healthy_agent(&steps) {
                None
            } else {
                crash_if_unexplained(&origin, previous_crash)
            },
            steps: bounded_steps(steps),
            attention_steps,
            preceded_by,
        })
    }
}

fn route_skips(choice: &eliot_core::RoutingDecision) -> String {
    choice
        .skipped
        .iter()
        .map(|skip| format!("{} ({})", skip.profile, skip.reason.user_message()))
        .collect::<Vec<_>>()
        .join(", ")
}

fn routing_step(code: &str, message: String, at: Option<i64>) -> DiagnoseStep {
    DiagnoseStep {
        kind: "routing".into(),
        code: Some(code.to_owned()),
        message: Some(bound_chars(
            &message,
            eliot_core::api::MAX_DIAGNOSE_MESSAGE_CHARS,
        )),
        failure_where: None,
        origin: None,
        origin_evidence: None,
        exit_code: None,
        ntstatus: None,
        at,
    }
}

fn provider_switch_step(
    store: &eliot_store::Store,
    agent: &str,
    generation: i64,
    task: Option<&str>,
) -> Result<Option<DiagnoseStep>> {
    let Some(event) = store.provider_switch_event(agent, generation, task)? else {
        return Ok(None);
    };
    let cause = event.data["kind"].as_str().unwrap_or("provider refusal");
    let (code, message) = if let Some(destination) = event.data["continued_to"].as_str() {
        let profile = event.data["profile"].as_str().unwrap_or("unknown profile");
        let command = event.data["retry_command"]
            .as_str()
            .unwrap_or("unavailable");
        (
            "switched",
            format!(
                "Provider refusal ({cause}). Continued on {destination} ({profile}), input {command}."
            ),
        )
    } else if let Some(id) = event.data["switch_command"].as_str() {
        match store.switch_result(id) {
            Ok(result) if result.state == eliot_core::CommandState::Unknown => (
                "unknown",
                format!("Provider refusal ({cause}). Switch {id} has an unknown outcome."),
            ),
            Ok(result) if result.error.is_some() => {
                let error = result.error.as_deref().unwrap_or_default();
                let skipped = result
                    .routing
                    .as_deref()
                    .map(route_skips)
                    .unwrap_or_default();
                let status = format!("Provider refusal ({cause}). Switch {id} stopped ({error}).");
                (
                    "stopped",
                    if skipped.is_empty() {
                        status
                    } else {
                        format!("{status} {skipped}")
                    },
                )
            }
            Ok(_) => (
                "queued",
                format!("Provider refusal ({cause}). Switch {id} is pending."),
            ),
            Err(error) if error.code == ErrorCode::NotFound => (
                "history_expired",
                format!("Provider refusal ({cause}). Switch {id} is no longer retained."),
            ),
            Err(error) => return Err(error),
        }
    } else {
        (
            "exhausted",
            format!("Provider refusal ({cause}). No later candidate remains in this role."),
        )
    };
    Ok(Some(routing_step(code, message, Some(event.ts))))
}

/// The latest ordinary handoff of this generation, for every reason.
fn handoff_step(
    store: &eliot_store::Store,
    agent: &str,
    generation: i64,
) -> Result<Option<DiagnoseStep>> {
    let Some(event) = store.latest_handoff_event(agent, generation)? else {
        return Ok(None);
    };
    let data = &event.data;
    let why = data["reason"]
        .as_str()
        .unwrap_or("handoff")
        .replace('_', " ");
    let (code, message) = if let Some(destination) = data["continued_to"].as_str() {
        let profile = data["profile"].as_str().unwrap_or("unknown profile");
        let uncertain = if data["uncertain"].as_bool() == Some(true) {
            " The last turn may have left partial effects; the brief says so."
        } else {
            ""
        };
        let message = if let Some(message) = data["message"].as_str() {
            format!("{message} ({destination}).{uncertain}")
        } else {
            format!("Handoff ({why}). Continued on {destination} ({profile}).{uncertain}")
        };
        ("handed_off", message)
    } else if event.kind == eliot_store::HANDOFF_WAITING {
        (
            "handoff_waiting",
            format!(
                "Handoff ({why}) is waiting. {}",
                data["message"]
                    .as_str()
                    .unwrap_or("No successor is eligible.")
            ),
        )
    } else if event.kind == eliot_store::HANDOFF_QUEUED {
        ("handoff_queued", format!("Handoff ({why}) is in progress."))
    } else {
        (
            "handoff_stopped",
            format!(
                "Handoff ({why}) stopped: {}.",
                data["message"]
                    .as_str()
                    .or_else(|| data["error"].as_str())
                    .unwrap_or("no successor")
            ),
        )
    };
    Ok(Some(routing_step(code, message, Some(event.ts))))
}

fn append_retained(summary: &str, unresolved: &[String]) -> String {
    // The failure message already names an unresolved item when it is the
    // chain's reason; repeat only the others.
    let unresolved: Vec<&str> = unresolved
        .iter()
        .map(String::as_str)
        .filter(|item| !summary.contains(item))
        .collect();
    if unresolved.is_empty() {
        return summary.to_owned();
    }
    // Reserve a prefix for the origin and target even when retained details
    // are long, then bound the failure message to leave space for the suffix.
    let retained = bound_chars(
        &format!("; retained {}", unresolved.join("; ")),
        MAX_DIAGNOSE_SUMMARY_CHARS * 3 / 4,
    );
    let prefix = bound_chars(
        summary,
        MAX_DIAGNOSE_SUMMARY_CHARS - retained.chars().count(),
    );
    format!("{prefix}{retained}")
}

fn unknown_command_message(command: &Command, observe_only: bool, settled_custody: bool) -> String {
    let resolution = if observe_only {
        "not Owner-resolvable: observe-only commands remain retained for the record"
    } else if settled_custody {
        "review proven exit with swarm cmd settle-stopped"
    } else {
        "resolve with swarm cmd resolve using an exact Owner assertion"
    };
    let reason = command
        .outcome
        .as_ref()
        .and_then(|outcome| outcome.get("message").or_else(|| outcome.get("reason")))
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .map_or_else(String::new, |text| format!("; {}", bound_chars(text, 256)));
    format!(
        "unknown command {} (generation {}){reason}; {resolution}",
        command.id,
        command
            .generation
            .map_or_else(|| "unassigned".to_owned(), |g| g.to_string())
    )
}

/// The previous-run crash marker only when the chain leaves the
/// terminal failure unexplained: a classified origin already names
/// the culprit, while an unknown origin may be the crash itself.
fn crash_if_unexplained(origin: &str, previous_crash: Option<CrashMarker>) -> Option<CrashMarker> {
    (origin == "unknown").then_some(previous_crash).flatten()
}

fn chain_origin(steps: &[DiagnoseStep]) -> String {
    steps
        .iter()
        .filter_map(|step| step.origin.as_deref())
        .find(|origin| *origin != "unknown")
        .unwrap_or("unknown")
        .to_owned()
}

fn command_step(command: &Command) -> DiagnoseStep {
    if command.verb == "worktree.remove"
        && let Some(step) = worktree_removal_problem(command.outcome.as_ref(), command.updated_at)
    {
        return step;
    }
    let mut step = command_outcome_step(command.outcome.as_ref(), command.updated_at);
    if step.code.is_none() {
        step.code = Some(format!("{:?}", command.state).to_lowercase());
    }
    step
}

fn worktree_removal_problem(outcome: Option<&Value>, at: i64) -> Option<DiagnoseStep> {
    let outcome = outcome?;
    let result = outcome.get("result")?;
    if outcome["stage"].as_str() != Some("removal")
        || !matches!(result["state"].as_str(), Some("failed" | "unknown"))
    {
        return None;
    }
    let mut step = command_outcome_step(Some(result), at);
    step.kind = "worktree.remove".to_owned();
    if step.origin.is_none()
        && (result["state"] == "failed"
            || result["code"] == "workspace_git_drain_unknown"
            || outcome["command_id"].as_str().is_some_and(|id| {
                eliot_store::Store::is_legacy_missing_branch_removal(outcome, id)
            }))
    {
        step.origin = Some("swarm".to_owned());
    }
    if result["state"] == "failed" {
        let next = match outcome["native_git_write_dispatched"].as_bool() {
            Some(false)
                if result["code"] == crate::workspace_git::WORKTREE_FROZEN_REPOSITORY_ABSENT =>
            {
                "Restore the original checkout and Git common directory at their recorded paths before retrying."
            }
            Some(false) if result["where"] == "daemon.workspace.remove.worktree_parent" => {
                "The worktree's parent directory cannot be read. Restore the daemon's read access to it."
            }
            Some(false) if result["where"] == "daemon.workspace.remove.writer_custody" => {
                "Settle the process, source or native session that still holds this workspace. If the worktree stays registered after that, run swarm worktree remove for this Agent."
            }
            Some(true) if result["where"] == "daemon.workspace.remove.archive_ref" => {
                "A Git write may have run. Inspect the archive ref, branch tip and worktree registration. Do not repeat an unresolved removal."
            }
            _ => return Some(step),
        };
        step.message = Some(match step.message.filter(|text| !text.is_empty()) {
            Some(prior) => {
                let prior = bound_chars(&prior, 1024 - next.len() - " Next: ".len());
                format!("{prior} Next: {next}")
            }
            None => next.to_owned(),
        });
    }
    Some(step)
}

#[cfg(test)]
#[test]
fn worktree_diagnosis_distinguishes_missing_source_from_uncertain_write() {
    let mut marker = serde_json::json!({
        "stage":"removal", "native_git_write_dispatched":false,
        "result":{"state":"failed","code":crate::workspace_git::WORKTREE_FROZEN_REPOSITORY_ABSENT,
                  "message":"Missing source."}
    });
    let message = |value: &Value| {
        worktree_removal_problem(Some(value), 1)
            .unwrap()
            .message
            .unwrap()
    };
    assert!(message(&marker).starts_with("Missing source. Next: Restore"));
    marker["native_git_write_dispatched"] = Value::Bool(true);
    assert_eq!(message(&marker), "Missing source.");
    marker["result"] = serde_json::json!({"state":"failed","code":"unavailable",
        "where":"daemon.workspace.remove.archive_ref","message":"Я".repeat(1024)});
    let diagnosis = message(&marker);
    assert_eq!(diagnosis.chars().count(), 1024);
    assert!(diagnosis.contains("Inspect the archive ref"));
    marker["result"]["state"] = Value::from("unknown");
    assert_eq!(message(&marker), "Я".repeat(1024));
}

/// Core policy for the `why` projection: unmapped native errors stay
/// `harness`. A stored outcome with a native adapter code but no recorded
/// origin keeps the harness origin instead of reporting `unknown`. A recorded
/// origin always wins; nothing is invented for non-native codes.
fn native_outcome_origin(code: Option<&str>, stored: Option<&str>) -> Option<String> {
    if stored.is_some_and(|origin| !origin.is_empty() && origin != "unknown") {
        return stored.map(|origin| bound_chars(origin, 32));
    }
    code.filter(|code| code.starts_with("native_"))
        .map(|_| "harness".to_owned())
}

fn command_outcome_step(outcome: Option<&Value>, at: i64) -> DiagnoseStep {
    let code = outcome.and_then(outcome_code);
    let stored_origin = outcome
        .and_then(|outcome| outcome.get("origin"))
        .and_then(Value::as_str);
    let origin = native_outcome_origin(code.as_deref(), stored_origin);
    let mut origin_evidence = outcome.and_then(|outcome| {
        outcome
            .get("origin_evidence")
            .and_then(Value::as_str)
            .map(|evidence| bound_chars(evidence, 512))
    });
    if origin_evidence.is_none()
        && origin.as_deref() == Some("harness")
        && stored_origin.is_none_or(|stored| stored == "unknown")
    {
        origin_evidence = Some("unmapped native error keeps the harness origin".to_owned());
    }
    DiagnoseStep {
        kind: "command".to_owned(),
        code,
        message: outcome.and_then(|outcome| {
            outcome
                .get("message")
                .and_then(Value::as_str)
                .map(|message| bound_chars(message, 1024))
        }),
        failure_where: outcome.and_then(|outcome| {
            outcome
                .get("where")
                .and_then(Value::as_str)
                .map(|where_| bound_chars(where_, 128))
        }),
        origin,
        origin_evidence,
        exit_code: outcome
            .and_then(|outcome| outcome.get("exit_code"))
            .and_then(Value::as_i64),
        ntstatus: outcome.and_then(|outcome| {
            outcome
                .get("ntstatus")
                .and_then(Value::as_str)
                .map(|ntstatus| bound_chars(ntstatus, 16))
        }),
        at: (at >= 0).then_some(at),
    }
}

fn outcome_code(outcome: &Value) -> Option<String> {
    for key in ["code", "error", "rejected", "failed", "state", "cause"] {
        if let Some(code) = outcome.get(key).and_then(Value::as_str)
            && !code.is_empty()
        {
            return Some(bound_chars(code, 128));
        }
    }
    None
}

fn turn_step(turn: &Turn, terminal: Option<&Event>) -> DiagnoseStep {
    let mut message = terminal
        .and_then(|event| event.data.get("native_error")?.get("message")?.as_str())
        .map(|message| bound_chars(message, 1024))
        .or_else(|| {
            let reason = terminal?.data.get("reason")?.as_str()?;
            (reason == "stopped_without_terminal_result"
                || eliot_core::swarm_loss_location(reason).is_some())
            .then(|| eliot_core::reason_words(reason))
        })
        .or_else(|| {
            turn.native_status
                .as_deref()
                .or(turn.status.as_deref())
                .map(|message| bound_chars(message, 1024))
        });
    if let Some(reset) = terminal.and_then(|event| {
        event
            .data
            .get("provider_restriction")?
            .get("retry_after")?
            .as_i64()
    }) {
        message = Some(bound_chars(
            &format!(
                "{}; reset at {reset} (Unix ms)",
                message.as_deref().unwrap_or("provider restriction")
            ),
            1024,
        ));
    }
    let code = terminal
        .and_then(|event| event.data.get("native_error")?.get("code")?.as_str())
        .map(|code| bound_chars(code, 128))
        .or_else(|| {
            if turn.state == eliot_core::TurnState::Unknown {
                Some("unknown".to_owned())
            } else {
                turn.outcome.map(|outcome| outcome.as_str().to_owned())
            }
        });
    let stored_origin = terminal
        .and_then(|event| event.data.get("origin")?.as_str())
        .map(|text| bound_chars(text, 32));
    let origin = native_outcome_origin(code.as_deref(), stored_origin.as_deref());
    let mut origin_evidence = terminal
        .and_then(|event| event.data.get("origin_evidence")?.as_str())
        .map(|text| bound_chars(text, 512));
    if origin_evidence.is_none()
        && origin.as_deref() == Some("harness")
        && stored_origin
            .as_deref()
            .is_none_or(|stored| stored == "unknown")
    {
        origin_evidence = Some("unmapped native error keeps the harness origin".to_owned());
    }
    DiagnoseStep {
        kind: "turn".to_owned(),
        code,
        message,
        failure_where: terminal
            .and_then(|event| event.data.get("where")?.as_str())
            .map(|text| bound_chars(text, 128)),
        origin,
        origin_evidence,
        exit_code: None,
        ntstatus: None,
        at: turn.completed_at.filter(|at| *at >= 0),
    }
}

/// Newest-first loss steps for one generation: one `process` step per
/// `agent.lost`/`agent.failed` event with the retained exit code and
/// NTSTATUS, plus one `stderr` step when the event kept a tail.
fn loss_steps(
    store: &eliot_store::Store,
    agent: &str,
    generation: i64,
) -> Result<Vec<DiagnoseStep>> {
    let mut steps = Vec::new();
    let events = store.latest_agent_terminal_events(agent, generation, 8)?;
    for event in events.into_iter().take(MAX_LOSS_EVENTS_PER_DIAGNOSIS) {
        let at = (event.ts >= 0).then_some(event.ts);
        steps.push(loss_step(&event, at));
        if let Some(tail) = event
            .data
            .get("stderr_tail")
            .and_then(Value::as_str)
            .map(|tail| bound_chars(tail.trim(), 1024))
            .filter(|tail| !tail.is_empty())
        {
            steps.push(DiagnoseStep {
                kind: "stderr".to_owned(),
                code: None,
                message: Some(tail),
                failure_where: None,
                origin: None,
                origin_evidence: None,
                exit_code: None,
                ntstatus: None,
                at,
            });
        }
    }
    Ok(steps)
}

/// One loss/failure event as a step. Its recorded `origin`/`where` come
/// first; a retained loss written before they were recorded classifies only
/// from its typed `reason` code (a daemon restart is Swarm's own), never
/// from text.
fn loss_step(event: &Event, at: Option<i64>) -> DiagnoseStep {
    let reason = event.data.get("reason").and_then(Value::as_str);
    let typed = reason.and_then(eliot_core::swarm_loss_location);
    let text = |key: &str, limit: usize| {
        event
            .data
            .get(key)
            .and_then(Value::as_str)
            .map(|value| bound_chars(value, limit))
    };
    let message = match reason {
        Some("daemon_restart") => Some("Swarm marked this generation lost during restart.".into()),
        Some("owned_exit_before_restart") => {
            Some("Swarm confirmed this generation's owned processes exited before restart.".into())
        }
        reason => reason.map(|reason| bound_chars(reason, 1024)),
    };
    DiagnoseStep {
        kind: "process".to_owned(),
        code: Some(bound_chars(&event.kind, 128)),
        message,
        failure_where: text("where", 128)
            .or_else(|| typed.map(|(_, location)| location.to_owned())),
        origin: text("origin", 32).or_else(|| typed.map(|(origin, _)| origin.as_str().to_owned())),
        origin_evidence: text("origin_evidence", 512),
        exit_code: event.data.get("exit_code").and_then(Value::as_i64),
        ntstatus: event
            .data
            .get("ntstatus")
            .and_then(Value::as_str)
            .map(|ntstatus| bound_chars(ntstatus, 16)),
        at,
    }
}

/// One plain-language line that starts with the failure origin: the most
/// informative step (command outcome, else turn outcome, else loss reason,
/// else agent state) rendered as origin, target, what, where and message.
fn summary_for(target: &str, steps: &[DiagnoseStep], fallback_what: &str) -> String {
    if healthy_agent(steps) {
        let code = steps[0].code.as_deref().unwrap_or("idle");
        let words =
            serde_json::from_value::<eliot_core::AgentState>(Value::String(code.to_owned()))
                .map(|state| eliot_core::agent_verdict(state, None).label)
                .unwrap_or(code);
        return bound_chars(
            &format!("{target} is {words}; nothing has failed in recent retained history"),
            MAX_DIAGNOSE_SUMMARY_CHARS,
        );
    }
    let step = eliot_core::api::diagnosis_reason(steps);
    let (origin, what, where_, message) = match step {
        Some(step) => (
            step.origin.as_deref().unwrap_or("unknown"),
            step.code.as_deref().unwrap_or(fallback_what),
            step.failure_where.as_deref(),
            step.message.as_deref(),
        ),
        None => ("unknown", fallback_what, None, None),
    };
    let mut summary = format!("{origin} origin: {target} {what}");
    if let Some(where_) = where_
        && !where_.is_empty()
    {
        summary.push_str(" at ");
        summary.push_str(where_);
    }
    if let Some(message) = message
        && !message.trim().is_empty()
    {
        summary.push_str(": ");
        summary.push_str(message.trim());
    }
    bound_chars(&summary, MAX_DIAGNOSE_SUMMARY_CHARS)
}

fn healthy_agent(steps: &[DiagnoseStep]) -> bool {
    steps.first().is_some_and(|step| step.kind == "agent")
        && steps[1..].iter().all(|step| {
            step.kind == "native_subagents"
                || (step.kind == "goal" && step.code.as_deref() != Some("blocked"))
        })
        && matches!(
            steps[0].code.as_deref(),
            Some("idle" | "busy" | "waiting" | "stopped")
        )
}

/// Hard cap: the command step plus bounded turn, loss and agent evidence
/// never exceed the response step budget.
fn bounded_steps(mut steps: Vec<DiagnoseStep>) -> Vec<DiagnoseStep> {
    steps.truncate(MAX_DIAGNOSE_STEPS);
    steps
}

/// Char-boundary truncation for step strings the store did not already
/// bound (native reasons, agent states, assembled summaries).
fn bound_chars(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_owned();
    }
    let end = text
        .char_indices()
        .take(limit)
        .last()
        .map(|(index, ch)| index + ch.len_utf8())
        .unwrap_or(0);
    text[..end].to_owned()
}
