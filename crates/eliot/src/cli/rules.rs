//! Owner-state commands: provider, project and goal.
use super::args::{
    GoalArgs, GoalClearArgs, GoalCommand, GoalPauseArgs, GoalResumeArgs, GoalRoundAction,
    GoalRoundArgs, GoalSetArgs, GoalShowArgs, ProjectArgs, ProjectCommand, ProjectShowArgs,
    ProviderArgs, ProviderClearHoldArgs, ProviderCommand, ProviderHoldsArgs,
};
use super::support::{
    Failure, mutate_and_print, mutation_id, print_value, print_value_or_human, read_and_print,
};
use eliot_core::ErrorCode;
use eliot_core::api::{
    GoalClearRequest, GoalCostLimit, GoalDefinition, GoalEscalation, GoalGetRequest, GoalMode,
    GoalPauseRequest, GoalResumeRequest, GoalRetirementStatus, GoalRetirementStatusRequest,
    GoalRoundRequest, GoalRoundResponse, GoalSetRequest, GoalView, ProjectOverviewRequest,
    ProjectOverviewResponse, ProjectRegistrationView, ProviderClearHoldRequest,
    ProviderCorrectiveEvidence, ProviderHoldsRequest,
};
use serde_json::{Value, json};
use std::path::PathBuf;

/// Parse a decimal amount in millionths without rounding.
fn cost_amount_micros(text: &str) -> Result<i64, eliot_core::Error> {
    let invalid = || {
        eliot_core::Error::new(
            ErrorCode::Invalid,
            "--max-cost takes a decimal amount with at most 6 fractional digits",
        )
    };
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    if whole.is_empty() && fraction.is_empty()
        || fraction.len() > 6
        || !whole
            .chars()
            .chain(fraction.chars())
            .all(|c| c.is_ascii_digit())
    {
        return Err(invalid());
    }
    let whole: i64 = if whole.is_empty() {
        0
    } else {
        whole.parse().map_err(|_| invalid())?
    };
    let fraction: i64 = format!("{fraction:0<6}").parse().map_err(|_| invalid())?;
    whole
        .checked_mul(1_000_000)
        .and_then(|micros| micros.checked_add(fraction))
        .ok_or_else(invalid)
}

fn print_goal_summary(goal: &GoalView) {
    outln!(
        "Goal for {} · {} · generation {} · {}",
        goal.agent,
        goal.mode.as_str(),
        goal.generation,
        goal.status.as_str()
    );
    outln!("{}", goal.definition.text);
    outln!("Check: {}", goal.definition.check.join(" "));
    let turns = goal
        .definition
        .max_turns
        .map(|max| format!("{}/{}", goal.counters.turns_used, max))
        .unwrap_or_else(|| goal.counters.turns_used.to_string());
    let rounds = goal
        .definition
        .max_rounds
        .map(|max| format!("{}/{}", goal.counters.rounds, max))
        .unwrap_or_else(|| goal.counters.rounds.to_string());
    outln!("Progress: {turns} turns · {rounds} rounds");
    if let Some(reason) = goal.blocked_reason.as_deref() {
        outln!("Blocked: {reason}");
    }
    if let Some(reason) = goal.paused_reason.as_deref() {
        outln!("Paused: {reason}");
    }
    outln!("Cost: {}", goal.cost_status);
    if let Some(at) = goal.cost_baseline_observed_at {
        outln!("Cost baseline snapshot observed at {at} ms since Unix epoch");
    }
}

pub(crate) async fn run_provider(
    ProviderArgs { command }: ProviderArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match command {
        ProviderCommand::Holds(ProviderHoldsArgs { after, limit }) => {
            let request = ProviderHoldsRequest { after, limit };
            read_and_print!(&data_dir, json_output, request)
        }
        ProviderCommand::ClearHold(ProviderClearHoldArgs {
            scope,
            corrective_evidence,
            expected_probe_command,
        }) => {
            let corrective_evidence: ProviderCorrectiveEvidence =
                serde_json::from_value(Value::String(corrective_evidence))
                    .map_err(|_| Failure::new(2, "invalid provider corrective evidence"))?;
            let request = ProviderClearHoldRequest {
                id: mutation_id(id)?,
                scope,
                corrective_evidence,
                expected_probe_command,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
    }
}

pub(crate) async fn run_project(
    ProjectArgs { command }: ProjectArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match command {
        ProjectCommand::Transfer(args) => {
            super::project_assignment::transfer(args, &data_dir, json_output, id).await
        }
        ProjectCommand::Assignment(args) => {
            super::project_assignment::run(args.command, &data_dir, json_output, id).await
        }
        ProjectCommand::Broadcast { project, text, .. } => {
            let text = super::support::required_text(text)?;
            super::project_broadcast::run(project, text, &data_dir, json_output, id).await
        }
        ProjectCommand::Budget {
            project,
            revision,
            max_live,
            priority,
            pause,
            resume,
        } => {
            let request = eliot_core::api::ManagerBudgetRequest {
                id: mutation_id(id)?,
                project,
                expected_revision: revision,
                max_live,
                priority,
                paused: (pause || resume).then_some(pause),
            };
            request.validate().map_err(Failure::for_mutation)?;
            let reply: eliot_core::api::ManagerBudgetView =
                crate::cli::support::call_typed(&data_dir, "project.budget.set", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            if reply.project != request.project {
                return Err(Failure::new(
                    4,
                    "project.budget.set response project differs",
                ));
            }
            print_value(&json!(reply), json_output);
            Ok(0)
        }
        ProjectCommand::List => {
            let response = eliot_client::client_call(&data_dir, "project.list", json!({}))
                .await
                .map_err(Failure::for_read)?;
            let Some(projects) = response.as_array() else {
                return Err(Failure::new(4, "project.list response is invalid"));
            };
            let projects: Vec<ProjectRegistrationView> =
                serde_json::from_value(Value::Array(projects.clone()))
                    .map_err(|_| Failure::new(4, "project.list response is invalid"))?;
            for project in &projects {
                project
                    .validate()
                    .map_err(|_| Failure::new(4, "project.list response is invalid"))?;
            }
            print_value(&response, json_output);
            Ok(0)
        }
        ProjectCommand::Overview { project, after } => {
            let request = ProjectOverviewRequest { project, after };
            request
                .validate()
                .map_err(|error| Failure::from_core(error, true))?;
            let response: ProjectOverviewResponse =
                crate::cli::support::call_typed(&data_dir, "project.overview", &request)
                    .await
                    .map_err(|error| Failure::from_core(error, false))?;
            request
                .validate_response(&response)
                .map_err(|_| Failure::new(4, "project.overview response is invalid"))?;
            let value = serde_json::to_value(response)
                .map_err(|_| Failure::new(4, "project.overview response is invalid"))?;
            print_value(&value, json_output);
            Ok(0)
        }
        ProjectCommand::Show(ProjectShowArgs { id }) => {
            let response: ProjectRegistrationView =
                crate::cli::support::call_typed(&data_dir, "project.get", &json!({"id":id}))
                    .await
                    .map_err(Failure::for_read)?;
            if response.id != id || response.validate().is_err() {
                return Err(Failure::new(4, "project.get response is invalid"));
            }
            let value = serde_json::to_value(&response)
                .map_err(|_| Failure::new(4, "project.get response is invalid"))?;
            print_value_or_human(&value, json_output, || {
                let repository = response.origin.as_deref().unwrap_or("unknown repository");
                outln!("Project {} ({repository})", response.id);
                outln!("Checkout: {}", response.checkout);
                outln!(
                    "Profiles: {}",
                    if response.profiles.is_empty() {
                        "none".to_owned()
                    } else {
                        response.profiles.join(", ")
                    }
                );
                outln!(
                    "Actions: {}",
                    if response.actions.is_empty() {
                        "none".to_owned()
                    } else {
                        response.actions.join(", ")
                    }
                );
                outln!("Revision: {}", response.revision);
                outln!(
                    "policy applied to {} of {} Agents in the last 24 h",
                    response.policy_usage.applied,
                    response.policy_usage.total
                );
                if !response.policy_usage.opt_outs.is_empty() {
                    outln!(
                        "Policy opt-outs (showing {} of {})",
                        response.policy_usage.opt_outs.len(),
                        response.policy_usage.opted_out
                    );
                    for opt_out in &response.policy_usage.opt_outs {
                        outln!("  {}: {}", opt_out.agent, opt_out.reason);
                    }
                }
                if !response.checkouts.is_empty() {
                    outln!("Registered checkouts: {}", response.checkouts.len());
                    for checkout in &response.checkouts {
                        let branch = checkout.branch.as_deref().unwrap_or("detached");
                        outln!(
                            "  {}{} ({branch})",
                            checkout.path,
                            if checkout.main { " (main)" } else { "" }
                        );
                    }
                }
            });
            Ok(0)
        }
    }
}

pub(crate) async fn run_goal(
    GoalArgs { command }: GoalArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match command {
        GoalCommand::RetirementStatus => {
            let request = GoalRetirementStatusRequest {};
            request.validate().map_err(Failure::for_read)?;
            let response: GoalRetirementStatus =
                crate::cli::support::call_typed(&data_dir, "goal.retirement_status", &request)
                    .await
                    .map_err(Failure::for_read)?;
            request
                .validate_response(&response)
                .map_err(Failure::invalid_response)?;
            let value = serde_json::to_value(&response)
                .map_err(|_| Failure::new(4, "goal retirement status response is invalid"))?;
            print_value_or_human(&value, json_output, || {
                print_goal_retirement_status(&response)
            });
            Ok(if response.drained { 0 } else { 6 })
        }
        GoalCommand::Set(args) => {
            let GoalSetArgs {
                agent,
                mode,
                text,
                positional_text: _,
                text_file: _,
                check,
                check_cwd,
                check_timeout_ms,
                check_timeout_retry_safe,
                max_turns,
                max_rounds,
                max_without_progress,
                cadence_ms,
                scope,
                check_inputs,
                max_cost,
                cost_unit,
                escalate_model,
                escalate_effort,
                escalate_reason,
            } = *args;
            let escalation = escalate_reason.map(|reason| GoalEscalation {
                model: escalate_model,
                effort: escalate_effort,
                reason,
            });
            let max_cost = match (max_cost, cost_unit) {
                (Some(amount), Some(unit)) => Some(GoalCostLimit {
                    unit,
                    amount_micros: cost_amount_micros(&amount).map_err(Failure::for_mutation)?,
                }),
                _ => None,
            };
            let request = GoalSetRequest {
                id: mutation_id(id)?,
                agent,
                mode: goal_mode(&mode)?,
                definition: GoalDefinition {
                    text: super::support::required_text(text)?,
                    check,
                    check_cwd,
                    check_timeout_ms,
                    check_timeout_retry_safe,
                    max_turns,
                    max_rounds,
                    max_without_progress,
                    cadence_ms,
                    scope,
                    policy_scope: Vec::new(),
                    check_inputs,
                    max_cost,
                    escalation,
                },
            };
            request.validate().map_err(Failure::for_mutation)?;
            let response: GoalView =
                crate::cli::support::call_typed(&data_dir, "goal.set", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            request
                .validate_response(&response)
                .map_err(Failure::for_mutation)?;
            let value = serde_json::to_value(response)
                .map_err(|_| Failure::new(4, "goal.set response is invalid"))?;
            print_value(&value, json_output);
            Ok(0)
        }
        GoalCommand::Show(GoalShowArgs { agent, mode }) => {
            let request = GoalGetRequest {
                agent,
                mode: goal_mode(&mode)?,
            };
            request.validate().map_err(Failure::for_read)?;
            let response: Option<GoalView> =
                crate::cli::support::call_typed(&data_dir, "goal.get", &request)
                    .await
                    .map_err(Failure::for_read)?;
            request
                .validate_response(&response)
                .map_err(Failure::invalid_response)?;
            let value = serde_json::to_value(&response)
                .map_err(|_| Failure::new(4, "goal.get response is invalid"))?;
            match &response {
                Some(view) => {
                    print_value_or_human(&value, json_output, || print_goal_summary(view))
                }
                None => print_value_or_human(&value, json_output, || {
                    outln!("No goal for {}", request.agent)
                }),
            }
            Ok(0)
        }
        GoalCommand::Pause(GoalPauseArgs {
            agent,
            mode,
            reason,
        }) => {
            let request = GoalPauseRequest {
                id: mutation_id(id)?,
                agent,
                mode: goal_mode(&mode)?,
                reason,
            };
            request.validate().map_err(Failure::for_mutation)?;
            let response: GoalView =
                crate::cli::support::call_typed(&data_dir, "goal.pause", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            request
                .validate_response(&response)
                .map_err(Failure::for_mutation)?;
            let value = serde_json::to_value(response)
                .map_err(|_| Failure::new(4, "goal.pause response is invalid"))?;
            print_value(&value, json_output);
            Ok(0)
        }
        GoalCommand::Clear(GoalClearArgs { agent, mode }) => {
            let request = GoalClearRequest {
                id: mutation_id(id)?,
                agent,
                mode: goal_mode(&mode)?,
            };
            request.validate().map_err(Failure::for_mutation)?;
            let response: GoalView =
                crate::cli::support::call_typed(&data_dir, "goal.clear", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            request
                .validate_response(&response)
                .map_err(Failure::for_mutation)?;
            let value = serde_json::to_value(response)
                .map_err(|_| Failure::new(4, "goal.clear response is invalid"))?;
            print_value(&value, json_output);
            Ok(0)
        }
        GoalCommand::Resume(GoalResumeArgs { agent, mode }) => {
            let request = GoalResumeRequest {
                id: mutation_id(id)?,
                agent,
                mode: goal_mode(&mode)?,
            };
            request.validate().map_err(Failure::for_mutation)?;
            let response: GoalView =
                crate::cli::support::call_typed(&data_dir, "goal.resume", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            request
                .validate_response(&response)
                .map_err(Failure::for_mutation)?;
            let value = serde_json::to_value(response)
                .map_err(|_| Failure::new(4, "goal.resume response is invalid"))?;
            print_value(&value, json_output);
            Ok(0)
        }
        GoalCommand::Round(GoalRoundArgs {
            agent,
            mode,
            idle_seq,
            slot,
            action,
        }) => {
            if let Some(GoalRoundAction::Close(close)) = action {
                let request = eliot_core::api::GoalRoundCloseRequest {
                    id: mutation_id(id)?,
                    agent: close.agent,
                    round: close.round,
                    generation: close.generation,
                    revision: close.revision,
                };
                request.validate().map_err(Failure::for_mutation)?;
                let response: eliot_core::api::GoalRoundCloseResponse =
                    crate::cli::support::call_typed(&data_dir, "goal.round.close", &request)
                        .await
                        .map_err(Failure::for_mutation)?;
                request
                    .validate_response(&response)
                    .map_err(Failure::for_mutation)?;
                let value = serde_json::to_value(response)
                    .map_err(|_| Failure::new(4, "goal.round.close response is invalid"))?;
                print_value(&value, json_output);
                return Ok(0);
            }
            let agent = agent.ok_or_else(|| Failure::new(2, "goal round needs an Agent"))?;
            if idle_seq.is_none() == slot.is_none() {
                return Err(Failure::new(
                    2,
                    "goal round needs exactly one of --idle-seq, --slot",
                ));
            }
            let request = GoalRoundRequest {
                id: mutation_id(id)?,
                agent,
                mode: goal_mode(&mode)?,
                idle_seq,
                slot,
            };
            request.validate().map_err(Failure::for_mutation)?;
            let response: GoalRoundResponse =
                crate::cli::support::call_typed(&data_dir, "goal.round", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            request
                .validate_response(&response)
                .map_err(Failure::for_mutation)?;
            let value = serde_json::to_value(response)
                .map_err(|_| Failure::new(4, "goal.round response is invalid"))?;
            print_value(&value, json_output);
            Ok(0)
        }
    }
}

fn print_goal_retirement_status(status: &GoalRetirementStatus) {
    outln!(
        "legacy Goal driver drained: {}",
        if status.drained { "yes" } else { "no" }
    );
    for (label, count) in [
        (
            "legacy launch intents without plain flag",
            status.legacy_launch_intents_without_plain,
        ),
        (
            "frozen Goal launch commands",
            status.frozen_goal_launch_commands,
        ),
        ("live or nonterminal Goals", status.live_goals),
        ("pending retained Goal rounds", status.pending_goal_rounds),
        (
            "unknown retained Goal round records",
            status.unknown_goal_round_records,
        ),
        ("unsettled Goal markers", status.unsettled_goal_markers),
        (
            "Goal continuation commands",
            status.goal_continuation_commands,
        ),
        (
            "pending Goal audit cycles",
            status.pending_goal_audit_cycles,
        ),
        ("audit-eligible Goals", status.audit_eligible_goals),
        ("Goal audit commands", status.goal_audit_commands),
        (
            "Goal auditors with unsettled custody",
            status.goal_auditor_custody,
        ),
        ("unknown Goal states", status.unknown_goal_states),
        (
            "missing referenced Goal commands",
            status.missing_goal_commands,
        ),
    ] {
        if count > 0 {
            outln!("{label}: {count}");
        }
    }
}

pub(crate) fn goal_mode(mode: &str) -> Result<GoalMode, Failure> {
    GoalMode::parse(mode).map_err(|_| Failure::new(2, "--mode must be eliot or native"))
}
