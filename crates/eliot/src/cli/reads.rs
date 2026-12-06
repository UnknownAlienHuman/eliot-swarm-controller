//! Read-only agent views and their table rendering.
use super::args::{
    EditsArgs, EventsArgs, GenerationArgs, GitStatusArgs, HeavyArgs, HistoryArgs, ListFilterArgs,
    LsArgs, OptionalAgent, PageArgs, ProcessesArgs, ReadGenerationArgs, ResultArgs, ShowArgs,
    StatsArgs, TopArgs, UsageArgs, WatchArgs, WhyArgs,
};
use super::support::read_and_print;
use super::support::{
    Failure, PAGE_SIZE, print_value, print_value_or_human, read_and_print_or_human, turn_exit_code,
    validate_limit, wait_deadline,
};
use super::waits::{WaitClient, unsettled, wait_read};
use eliot_core::ErrorCode;
use eliot_core::api::{
    AgentEditsRequest, AgentEditsResponse, AgentGetRequest, AgentGetResponse, AgentGitRequest,
    AgentGitResponse, AgentHistoryRequest, AgentListRequest, AgentListResponse, AgentListRow,
    AgentPatchDigestRequest, AgentPatchDigestResponse, AgentProcessesRequest,
    AgentProcessesResponse, AgentResultRequest, AgentResultResponse, AgentStatsRequest,
    AgentStatsResponse, DaemonStatusRequest, DaemonStatusResponse, DiagnoseRequest,
    DiagnoseResponse, EventsBoundsRequest, EventsBoundsResponse, EventsFilter, EventsReadRequest,
    EventsReadResponse, EventsSubscribeRequest, EventsSubscribeResponse, GoalCheckDeadlineSource,
    HarnessCheckOutcome, HarnessDoctorRequest, HarnessDoctorResponse, MAX_SWARM_MCP_TURNS,
    ObservationPage, ObserveHeavyRequest, ObserveHeavyResponse, ProfileCommandIssue,
    ProfileListRequest, ProfileListResponse, RouteQualificationStatus, RoutesQualificationRequest,
    RoutesQualificationResponse, SwarmWaitRequest, TaskGetRequest, TaskGetResponse,
    TurnCounterMissing, UsageCost, UsageSummaryRequest, UsageSummaryResponse, UsageTurn,
    WaitTurnRef,
};
use eliot_core::api::{AgentSummary, activity_state_name};
use eliot_core::{AgentState, Error as CoreError, TurnState};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub(crate) fn resolve_agent_target(
    positional: Option<String>,
    legacy: Option<String>,
) -> Result<Option<String>, Failure> {
    match (positional, legacy) {
        (Some(_), Some(_)) => Err(Failure::new(
            2,
            "provide the Agent target positionally or with --agent, not both",
        )),
        (positional, legacy) => Ok(positional.or(legacy)),
    }
}

struct TopListRead {
    response: AgentListResponse,
    rejected_rows: Vec<String>,
    continuation_error: Option<String>,
    byte_limited: bool,
}

pub(crate) async fn run_ls(
    LsArgs {
        after,
        page: PageArgs { limit },
        filter,
    }: LsArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    validate_limit(limit)?;
    let params = list_params(after, limit, false, json_output, filter)?;
    if json_output {
        read_and_print!(
            &data_dir,
            json_output,
            "agent.list",
            params,
            AgentListResponse
        )
    } else {
        let response = read_agent_list(&data_dir, &params).await?;
        print_agent_table(&response, false, 0, false);
        Ok(0)
    }
}

pub(crate) async fn run_top(
    TopArgs {
        after,
        page: PageArgs { limit },
        filter,
    }: TopArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    validate_limit(limit)?;
    let params = list_params(after, limit, true, json_output, filter)?;
    if json_output {
        read_and_print!(
            &data_dir,
            json_output,
            "agent.list",
            params,
            AgentListResponse
        )
    } else {
        let page = read_top_agent_list(&data_dir, &params).await?;
        print_agent_table(
            &page.response,
            true,
            page.rejected_rows.len(),
            page.byte_limited,
        );
        for diagnostic in &page.rejected_rows {
            diag!("rejected row: {diagnostic}");
        }
        if let Some(error) = &page.continuation_error {
            diag!("continuation withheld: {error}");
        }
        Ok(0)
    }
}

fn print_work_truth(work: &eliot_core::api::AgentWorkTruthView) {
    use eliot_core::api::GitCheckpointState as State;
    if let Some(task) = &work.task_ref {
        outln!("Task record: {task}");
    }
    if let Some(checkpoint) = &work.checkpoint {
        match checkpoint.state {
            State::Snapshot => outln!(
                "Uncommitted work: {} paths captured in {}",
                checkpoint.paths.len(),
                checkpoint
                    .checkpoint_ref
                    .as_deref()
                    .unwrap_or("unknown ref")
            ),
            State::Clean | State::Unchanged => outln!("Work in Git: all committed"),
            State::Failed => outln!(
                "Work NOT in Git: checkpoint failed ({})",
                checkpoint.error.as_deref().unwrap_or("unavailable")
            ),
        }
    }
    if let Some(checkpoint) = &work.checkpoint {
        for file in &checkpoint.withheld {
            outln!(
                "Not captured in Git: {} ({} bytes, {})",
                file.path,
                file.bytes,
                file.reason
            );
        }
        if checkpoint.withheld_truncated {
            outln!("Not captured in Git: more files omitted");
        }
    }
    if work.awaiting_exit {
        outln!("Final checkpoint: waiting for proof that the process tree exited");
    }
    if let Some(handoff) = &work.handoff {
        let why = handoff.reason.map_or("handoff", |reason| reason.as_str());
        let uncertainty = if handoff.uncertain {
            "; last turn may have left partial effects"
        } else {
            ""
        };
        match (&handoff.continued_to, handoff.message.as_deref()) {
            (Some(agent), Some(message))
                if handoff.reason
                    == Some(eliot_core::api::HandoffReason::ProviderResponseWithheld) =>
            {
                outln!("{message} ({agent}){uncertainty}");
            }
            (Some(agent), _) => outln!(
                "Handoff ({why}): continued on {agent} ({}){uncertainty}",
                handoff.profile.as_deref().unwrap_or("unknown profile")
            ),
            (None, Some(message)) => outln!("Handoff ({why}): {}. {message}", handoff.state),
            (None, None) => outln!("Handoff ({why}): {}", handoff.state),
        }
    }
}

pub(crate) async fn run_show(
    ShowArgs { agent }: ShowArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    if json_output {
        read_and_print!(
            &data_dir,
            json_output,
            "agent.get",
            AgentGetRequest::new(agent),
            AgentGetResponse
        )
    } else {
        let params = AgentGetRequest::new(agent);
        params.validate().map_err(Failure::for_read)?;
        let response: AgentGetResponse =
            eliot_client::client_call_typed(&data_dir, "agent.get", &params)
                .await
                .map_err(Failure::for_read)?;
        params
            .validate_response(&response)
            .map_err(Failure::invalid_response)?;
        let value = serde_json::to_value(&response)
            .map_err(|_| Failure::new(4, "agent.get response is invalid"))?;
        print_value_or_human(&value, false, || {
            let agent = &response.agent;
            outln!(
                "Agent {}: {} (generation {})",
                agent.id,
                format!("{:?}", agent.state).to_ascii_lowercase(),
                agent.generation
            );
            outln!("Project: {}", eliot_core::display_path(&agent.project));
            if let Some(reason) = &agent.policy_opt_out_reason {
                outln!("Policy opt-out: {reason}");
            }
            outln!("Harness/profile: {}/{}", agent.harness, agent.profile);
            if let Some(model) = agent.profile_snapshot["model"].as_str() {
                let source = agent.profile_snapshot["model_source"]
                    .as_str()
                    .or_else(|| (!agent.profile.is_empty()).then_some("profile"));
                if let Some(source) = source {
                    outln!("Launch model: {model} (source: {source})");
                } else {
                    outln!("Launch model: {model}");
                }
            }
            if let Some(effective) = &agent.effective
                && let Some(model) = effective["model"].as_str()
            {
                if effective["model_verified"].as_bool() == Some(false) {
                    if let Some(reason) = effective["model_unverified_reason"].as_str() {
                        outln!("Model: {model} (unverified, {reason})");
                    } else {
                        outln!("Model: {model} (unverified)");
                    }
                } else {
                    outln!("Model: {model}");
                }
            }
            if let Some(workspace) = &agent.workspace {
                outln!("Workspace: {workspace}");
            }
            if let Some(failure) = &response.last_resume_failure {
                outln!(
                    "Resume failed (generation {}, command {}): {}{}",
                    failure.generation,
                    failure.command_id,
                    failure.reason,
                    failure
                        .detail
                        .as_deref()
                        .map(|detail| format!(" — {detail}"))
                        .unwrap_or_default(),
                );
            }
            if let Some(turn) = &agent.active_turn {
                outln!("Active turn: {turn}");
            }
            if let Some(work) = &response.work_truth {
                print_work_truth(work);
            }
            if let Some(message) = &response.first_owner_message {
                outln!("First Owner message:\n{message}");
            }
            if let Some(objective) = &response.default_goal_objective {
                outln!("Default Goal objective:\n{objective}");
            }
            if let Some(choice) = &agent.profile_choice
                && choice
                    .skipped
                    .iter()
                    .any(|skip| skip.reason == eliot_core::RouteSkipReason::ProviderFailure)
            {
                outln!("Continued here: {}", choice.reason);
            }
            if let Some(activity) = response.agent.activity.as_ref() {
                outln!(
                    "Native activity: {} (lifecycle state: {})",
                    activity_state_name(activity.state),
                    if response.agent.state == AgentState::Stopped {
                        "stopped"
                    } else {
                        "not established by activity alone"
                    }
                );
            }
            if !agent.pending.is_empty() {
                outln!("Pending native requests: {}", agent.pending.len());
            }
            if let Some(instructions) = &response.instruction_delivery {
                print_project_instructions(instructions);
            }
            if let Some(owner_rules) = &response.owner_rules_delivery {
                print_owner_rules_delivery(owner_rules);
            }
            if let Some(wake) = &response.pending_background_wake {
                let truncated = if wake.command_truncated {
                    " [truncated]"
                } else {
                    ""
                };
                outln!(
                    "Pending background wake: {} (pid {}, state {}, expires_at {}) — {}{}",
                    wake.id,
                    wake.process.pid,
                    wake.state,
                    wake.expires_at,
                    wake.command_line,
                    truncated
                );
            }
        });
        Ok(0)
    }
}

fn print_owner_rules_delivery(delivery: &eliot_core::api::OwnerRulesDeliveryView) {
    use eliot_core::api::{OwnerRulesDeliveryMethod as Method, OwnerRulesDeliveryStatus as Status};
    let method = match delivery.method {
        Method::DeveloperInstructions => "codex developer_instructions",
        Method::AppendSystemPromptFile => "claude append-system-prompt-file",
        Method::AntigravitySystemPromptAppend => "Antigravity ACP systemPrompt.append",
        Method::SessionInstructionsFile => "OpenCode isolated AGENTS.md",
        Method::FirstInput => "first-input fallback",
    };
    let status = match delivery.status {
        Status::Pending => "pending",
        Status::Offered => "offered",
        Status::Delivered => "delivered",
        Status::Unknown => "unknown",
        Status::NotDelivered => "not delivered",
    };
    outln!(
        "Owner rules: revision {}, SHA-256 {}, method {}, status {}, delivered {}",
        delivery.revision,
        delivery.digest,
        method,
        status,
        if delivery.delivered { "yes" } else { "no" }
    );
}

fn print_project_instructions(instructions: &eliot_core::api::InstructionDeliveryView) {
    use eliot_core::api::{
        InstructionFileStatus, InstructionReadStatus, InstructionSourceStatus,
        PROJECT_RULES_WARNING_BYTES,
    };
    outln!("Project instructions");
    let project_bytes = instructions
        .files
        .iter()
        .filter(|file| file.status == InstructionFileStatus::Present)
        .filter_map(|file| file.size_bytes)
        .fold(0_u64, u64::saturating_add);
    if project_bytes > PROJECT_RULES_WARNING_BYTES {
        outln!(
            "  Warning: project instruction files use {project_bytes} UTF-8 bytes; the recommended budget is {PROJECT_RULES_WARNING_BYTES} bytes"
        );
    }
    let mut files = instructions
        .files
        .iter()
        .filter(|file| file.status != InstructionFileStatus::Missing)
        .peekable();
    if files.peek().is_none() {
        outln!("  No project instruction files found at launch");
    }
    for file in files {
        out!("  {}", file.path);
        if file.path == instructions.primary_path {
            out!(" (primary)");
        }
        if let Some(bytes) = file.size_bytes {
            out!(" · {bytes} bytes");
        }
        if let Some(digest) = &file.sha256 {
            out!(" · file SHA-256 {digest}");
        }
        let native = match file.native_read_status {
            InstructionReadStatus::Documented => "native reading documented",
            InstructionReadStatus::Partial => "exceeds the native instruction byte limit",
            InstructionReadStatus::Conditional => "native reading depends on settings",
            InstructionReadStatus::NotNative => "outside native instruction lookup",
            InstructionReadStatus::Unknown => "native reading unverified",
        };
        out!(" · {native}");
        match file.delivery_status {
            InstructionSourceStatus::Complete if file.delivery_redacted => {
                out!(" · Swarm attached the complete redacted text");
            }
            InstructionSourceStatus::Truncated if file.delivery_redacted => {
                out!(" · Swarm attached part of the redacted text");
            }
            InstructionSourceStatus::Complete => out!(" · Swarm attached the complete file"),
            InstructionSourceStatus::Truncated => out!(" · Swarm attached part of the file"),
            InstructionSourceStatus::Unavailable => out!(" · source attachment unavailable"),
            InstructionSourceStatus::NotNeeded => {}
        }
        if file.status != InstructionFileStatus::Present {
            out!(" · file status {:?}", file.status);
        }
        outln!();
    }
}

pub(crate) async fn run_processes(
    ProcessesArgs {
        agent,
        generation: ReadGenerationArgs { generation },
        scope,
        after,
        page: PageArgs { limit },
    }: ProcessesArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    validate_limit(limit)?;
    let params = AgentProcessesRequest {
        id: agent,
        generation,
        scope: Some(scope),
        after,
        limit,
    };
    read_and_print!(
        &data_dir,
        json_output,
        "agent.processes",
        params,
        AgentProcessesResponse
    )
}

pub(crate) async fn run_stats(
    StatsArgs {
        agent,
        generation: ReadGenerationArgs { generation },
    }: StatsArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    let params = AgentStatsRequest {
        id: agent,
        generation,
    };
    read_and_print_or_human!(
        &data_dir,
        json_output,
        "agent.stats",
        params,
        AgentStatsResponse,
        |response| print_stats_table(&response)
    )
}

/// Heavy-work rollup for `swarm stats`.
pub(crate) fn print_stats_table(response: &AgentStatsResponse) {
    outln!(
        "stats {}#{} heavy {}",
        response.agent,
        response.generation,
        heavy_cell(response.heavy.as_ref()),
    );
    if let Some(heavy) = &response.heavy {
        outln!(
            "  heavy episodes {} latest {} cpu_ms {}",
            heavy.episodes,
            heavy.latest_category.as_deref().unwrap_or("-"),
            heavy.total_cpu_ms,
        );
    }
}

/// Compact heavy cell for agent tables: - when no heavy episode was ever
/// recorded, otherwise `<episodes>:<category>` (for example `3:cargo-build`).
pub(crate) fn heavy_cell(heavy: Option<&eliot_core::api::HeavySummaryView>) -> String {
    match heavy {
        None => "-".to_owned(),
        Some(heavy) => format!(
            "{}{}",
            heavy.episodes,
            heavy
                .latest_category
                .as_deref()
                .map(|category| format!(":{category}"))
                .unwrap_or_default(),
        ),
    }
}

/// Compact Git-aware work cell for agent tables.
pub(crate) fn work_cell(summary: &eliot_core::api::AgentSummary) -> String {
    let Some(work) = &summary.work else {
        return "-".to_owned();
    };
    if !work.available {
        return format!(
            "unavailable: {}",
            work.reason.as_deref().unwrap_or("unavailable")
        );
    }
    let mut parts = Vec::new();
    parts.push(format!(
        "+{}/-{}",
        work.insertions.unwrap_or(0),
        work.deletions.unwrap_or(0)
    ));
    parts.push(format!("{} files", work.files_changed.unwrap_or(0)));
    if let Some(commits) = work.commits_ahead {
        parts.push(format!("{} commits", commits));
    }
    if let Some(last_write) = work.last_write_at {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as i64)
            .unwrap_or(0);
        let age = now.saturating_sub(last_write);
        parts.push(format!("last write {}s", age / 1000));
    }
    parts.join(", ")
}

pub(crate) async fn run_usage(
    UsageArgs {
        agent,
        agent_positional,
        generation: ReadGenerationArgs { generation },
        task,
        project,
        root,
    }: UsageArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    if let Some(task_id) = task {
        let request = TaskGetRequest {
            task_id,
            section: "detail".to_owned(),
            rev: None,
            content_digest: None,
            offset: None,
        };
        request.validate().map_err(Failure::for_read)?;
        let response: TaskGetResponse = super::support::call_typed(&data_dir, "task.get", &request)
            .await
            .map_err(Failure::for_read)?;
        request
            .validate_response(&response)
            .map_err(Failure::invalid_response)?;
        let usage = response
            .detail
            .as_ref()
            .map(|detail| &detail.usage)
            .ok_or_else(|| {
                Failure::invalid_response(CoreError::new(
                    ErrorCode::Internal,
                    "task.get omitted Task detail usage",
                ))
            })?;
        if json_output {
            let value = serde_json::to_value(usage)
                .map_err(|_| Failure::new(4, "task.get usage response is invalid"))?;
            print_value(&value, true);
        } else {
            print_task_usage(&response.task.task_id, usage);
        }
        return Ok(0);
    }
    let params = UsageSummaryRequest {
        agent: resolve_agent_target(agent_positional, agent)?,
        generation,
        project,
        root,
    };
    read_and_print_or_human!(
        &data_dir,
        json_output,
        "usage.summary",
        params,
        UsageSummaryResponse,
        |response| print_usage_table(&response)
    )
}

fn usage_token(value: Option<i64>) -> String {
    value.map_or_else(|| "unknown".to_owned(), |value| value.to_string())
}

fn usage_cost(cost: &UsageCost) -> String {
    match cost {
        UsageCost::Unknown => "unknown".to_owned(),
        UsageCost::Provider { amount, unit } => format!("provider {amount} {unit}"),
        UsageCost::Estimate { usd } => format!("estimate ${:.6}", usd),
    }
}

fn usage_turn_line(turn: &UsageTurn) -> String {
    let outcome = turn
        .outcome
        .map_or_else(|| "unknown".to_owned(), |outcome| format!("{outcome:?}"));
    let model = turn.model.as_deref().unwrap_or("unknown");
    format!(
        "turn {} state {:?} outcome {} model {} input {} cached_read {} cached_write {} output {} reasoning {} cost {}",
        turn.turn_id,
        turn.state,
        outcome,
        model,
        usage_token(turn.tokens.input_tokens),
        usage_token(turn.tokens.cache_read_tokens),
        usage_token(turn.tokens.cache_write_tokens),
        usage_token(turn.tokens.output_tokens),
        usage_token(turn.tokens.reasoning_tokens),
        usage_cost(&turn.cost),
    )
}

pub(super) fn print_task_usage(task: &str, usage: &eliot_core::api::TaskUsageView) {
    outln!("usage task {task}");
    if usage.attempts.is_empty() {
        outln!("  No retained Attempt usage.");
    }
    for attempt in &usage.attempts {
        let wall_time = attempt
            .wall_ms
            .map_or_else(|| "unknown".to_owned(), |elapsed| format!("{elapsed} ms"));
        outln!(
            "  Attempt {}#{} active wall time {}",
            attempt.attempt_id,
            attempt.generation,
            wall_time,
        );
        if let Some(totals) = &attempt.totals {
            let coverage = if totals.recent_only {
                "Recent turns"
            } else {
                "Retained turns"
            };
            outln!(
                "    {coverage}: {} terminal, reported tokens input={} output={} total={}",
                totals.terminal_turns,
                usage_token(totals.tokens.input_tokens),
                usage_token(totals.tokens.output_tokens),
                usage_token(totals.tokens.total_tokens),
            );
            if let Some(usd) = totals.billed_usd {
                outln!("    Billed USD {usd:.8}");
            }
            if let Some(usd) = totals.estimated_usd {
                outln!("    Estimated USD {usd:.8}");
            }
            if !totals.usd_complete {
                outln!("    Total USD unknown");
            }
        }
        if attempt.turns.is_empty() {
            outln!("    No retained turns; usage is unknown.");
        }
        for turn in &attempt.turns {
            outln!("    {}", usage_turn_line(turn));
        }
        for child in &attempt.native_child_turns {
            outln!(
                "    native child session {} parent turn {} {}",
                child.child_session_id,
                child.parent_turn_id,
                usage_turn_line(&child.turn)
            );
        }
        if attempt.turns_truncated {
            outln!("    Earlier Attempt turns are omitted.");
        }
        if attempt.native_child_turns_truncated {
            outln!("    Earlier native child turns for this Attempt are omitted.");
        }
    }
    if usage.truncated {
        outln!("  Earlier Attempt usage is omitted.");
    }
}

pub(crate) async fn run_doctor(
    data_dir: PathBuf,
    json_output: bool,
    acl_report: Option<eliot_core::Result<Vec<eliot_client::ForeignDataDirAce>>>,
) -> Result<u8, Failure> {
    let params = HarnessDoctorRequest {};
    params.validate().map_err(Failure::for_read)?;
    let acl_report = match acl_report {
        Some(Ok(entries)) => Ok(entries),
        Some(Err(_)) | None => eliot_client::data_dir_acl_report(&data_dir),
    };
    let response: HarnessDoctorResponse =
        match eliot_client::client_call_typed(&data_dir, "harness.doctor", &params).await {
            Ok(response) => response,
            Err(error) => {
                if eliot_client::startup::repairable_data_dir_acl(&error)
                    && !inherited_identity_context()
                {
                    report_doctor_acl(&acl_report, json_output);
                }
                return Err(Failure::for_read(error));
            }
        };
    params
        .validate_response(&response)
        .map_err(Failure::invalid_response)?;
    let status_request = DaemonStatusRequest {
        disk_usage_freshness: true,
        ..Default::default()
    };
    let disk_status = eliot_client::client_call_typed::<_, DaemonStatusResponse>(
        &data_dir,
        "daemon.status",
        &status_request,
    )
    .await
    .ok()
    .filter(|status| status_request.validate_response(status).is_ok());
    let route_qualification: Option<RoutesQualificationResponse> =
        match eliot_client::client_call_typed(
            &data_dir,
            "routes.qualification",
            &RoutesQualificationRequest::default(),
        )
        .await
        {
            Ok(report) => Some(report),
            Err(error) => {
                diag!("Task route qualification unavailable: {}", error.message);
                None
            }
        };
    let antigravity_limits = response
        .harnesses
        .iter()
        .any(|entry| entry.harness == "antigravity" && entry.installed)
        || eliot_client::client_call_typed::<_, ProfileListResponse>(
            &data_dir,
            "profile.list",
            &ProfileListRequest::default(),
        )
        .await
        .is_ok_and(|profiles| {
            profiles
                .profiles
                .iter()
                .any(|profile| profile.harness == "antigravity")
        });
    let acl_entries = match acl_report {
        Ok(entries) => entries,
        Err(error) => {
            diag!("data directory ACL report unavailable: {}", error.message);
            Vec::new()
        }
    };
    if json_output {
        let mut value = serde_json::to_value(&response)
            .map_err(|_| Failure::new(4, "harness.doctor response is invalid"))?;
        if let Some(status) = &disk_status {
            value["disk_usage"] = serde_json::json!(status.disk_usage);
            value["automatic_cleanup"] = serde_json::json!(status.automatic_cleanup);
        }
        if let Some(report) = route_qualification {
            value["task_route_qualification"] = serde_json::to_value(report)
                .map_err(|_| Failure::new(4, "Task route qualification response is invalid"))?;
        }
        if antigravity_limits {
            value["antigravity_runtime_limits"] = serde_json::json!(ANTIGRAVITY_RUNTIME_LIMITS);
        }
        if !acl_entries.is_empty() {
            let entries = serde_json::to_value(&acl_entries)
                .map_err(|_| Failure::new(4, "data directory ACL report is invalid"))?;
            let Some(object) = value.as_object_mut() else {
                return Err(Failure::new(4, "harness.doctor response is invalid"));
            };
            object.insert("foreign_data_dir_aces".to_owned(), entries);
        }
        print_value(&value, true);
    } else {
        print_doctor_table(&response);
        if let Some(status) = &disk_status {
            super::daemon::print_disk_report(status);
        }
        if antigravity_limits {
            for limit in ANTIGRAVITY_RUNTIME_LIMITS {
                outln!("  Antigravity {limit}");
            }
        }
        if let Some(report) = route_qualification.filter(|report| !report.routes.is_empty()) {
            outln!("\nTask route qualification");
            for (id, route) in report.routes {
                match route.status {
                    RouteQualificationStatus::Qualified => outln!("  {id} qualified"),
                    RouteQualificationStatus::Stale => {
                        outln!("  {id} requires `swarm routes qualify {id}`");
                    }
                    RouteQualificationStatus::Refused => {
                        let reason = route.record.and_then(|record| record.refusal).map_or_else(
                            || "qualification refused".to_owned(),
                            |r| r.description(),
                        );
                        outln!("  {id} {reason}");
                    }
                }
            }
        }
        if let Some(project_checks) = &response.project_checks {
            use eliot_core::api::ProjectCheckConfiguration;
            match project_checks {
                ProjectCheckConfiguration::Available {
                    registered,
                    configured,
                    unconfigured_projects,
                } => {
                    outln!(
                        "\nProject checks configured for {configured} of {registered} registered projects"
                    );
                    for project in unconfigured_projects {
                        outln!("  {project} needs policy.check.argv");
                    }
                    if *configured > *registered {
                        diag!(
                            "project check coverage is invalid: {configured} configured exceeds {registered} registered projects"
                        );
                    } else {
                        let omitted = registered
                            .saturating_sub(*configured)
                            .saturating_sub(unconfigured_projects.len());
                        if omitted > 0 {
                            outln!("  {omitted} additional projects need a check");
                        }
                    }
                }
                ProjectCheckConfiguration::Unavailable => {
                    outln!("\nProject check configuration is unavailable");
                }
            }
        }
        if let Some(latency) = &response.rpc_latency {
            outln!(
                "\nLocal RPC latency (µs, rolling {} s)",
                latency.window_seconds
            );
            for method in &latency.methods {
                let call = method.duration_us;
                let wait = method.store_wait_us;
                outln!(
                    "{}  n={}  total {}/{}/{}  Store wait {}/{}/{}  (p50/p95/max)",
                    method.method,
                    method.count,
                    call.p50,
                    call.p95,
                    call.max,
                    wait.p50,
                    wait.p95,
                    wait.max,
                );
            }
            if !latency.slowest.is_empty() {
                outln!("Slowest calls (µs)");
                for call in &latency.slowest {
                    outln!("{}  {}", call.method, call.duration_us);
                }
            }
        }
        print_foreign_data_dir_aces(&acl_entries);
    }
    Ok(0)
}

const ANTIGRAVITY_RUNTIME_LIMITS: [&str; 4] = [
    "ACP cannot read back a lost native prompt reply. Native completion remains unproven.",
    "Interrupting a native scheduled run may leave its outcome unknown if the native Stop hook is missing.",
    "Task steering and Task Stop-hook continuation decisions are unsupported.",
    "ACP has no effective MCP server inventory. Verify Swarm MCP with a tool call.",
];

pub(crate) fn report_doctor_acl(
    report: &eliot_core::Result<Vec<eliot_client::ForeignDataDirAce>>,
    json_output: bool,
) {
    match report {
        Ok(entries) => {
            if entries.is_empty() {
                return;
            }
            if json_output {
                print_value(&serde_json::json!({"foreign_data_dir_aces": entries}), true);
            } else {
                diag!("{}", format_foreign_data_dir_aces(entries));
            }
        }
        Err(error) => diag!("data directory ACL report unavailable: {}", error.message),
    }
}

pub(crate) fn format_foreign_data_dir_aces(entries: &[eliot_client::ForeignDataDirAce]) -> String {
    let mut output = String::from("Foreign data-directory ACL entries:");
    for entry in entries {
        let rights = entry
            .rights
            .map(|rights| format!("0x{rights:08X}"))
            .unwrap_or_else(|| "-".to_owned());
        let sid = entry.sid.as_deref().unwrap_or("-");
        let verdict = if entry.allowed { "allowed" } else { "refused" };
        output.push_str(&format!(
            "\n  path={} rights={} sid={} type=0x{:02X} flags=0x{:02X} verdict={verdict}",
            entry.path.display(),
            rights,
            sid,
            entry.ace_type,
            entry.flags
        ));
    }
    output
}

fn print_foreign_data_dir_aces(entries: &[eliot_client::ForeignDataDirAce]) {
    if !entries.is_empty() {
        outln!("{}", format_foreign_data_dir_aces(entries));
    }
}

fn inherited_identity_context() -> bool {
    [
        "ELIOT_AGENT_ID",
        "ELIOT_AGENT_GENERATION",
        "ELIOT_AGENT_TOKEN",
        "ELIOT_AGENT_DATA_DIR",
        "ELIOT_AGENT_DATA_SCOPE",
        "ELIOT_SHELL_IDENTITY_DISABLED",
        "ELIOT_RUN_COMMAND_ID",
        "ELIOT_RUN_TOKEN",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some())
}

pub(crate) fn print_profile_command_issue(issue: &ProfileCommandIssue) {
    outln!(
        "Profile {} ({}) is missing its configured executable {} (profiles.{}.cmd)",
        issue.profile,
        issue.harness,
        issue.configured_cmd,
        issue.profile
    );
}

pub(crate) fn print_doctor_table(response: &HarnessDoctorResponse) {
    outln!(
        "{:<12} {:<9} {:<14} {:<11} DOC",
        "HARNESS",
        "INSTALLED",
        "VERSION",
        "CHECK"
    );
    for entry in &response.harnesses {
        let check = match entry.check_outcome {
            HarnessCheckOutcome::NotChecked => "not-checked",
            HarnessCheckOutcome::Passed => "passed",
            HarnessCheckOutcome::Failed => "FAILED",
        };
        outln!(
            "{:<12} {:<9} {:<14} {:<11} {}",
            entry.harness,
            yes_no(entry.installed),
            entry.version.as_deref().unwrap_or("-"),
            check,
            entry.doc_section,
        );
        if let Some(executable) = &entry.executable {
            outln!("  executable: {}", executable.path);
        }
        if let Some(capabilities) = entry.launch_capabilities {
            outln!(
                "  adapter declares launch={}, resume={}",
                yes_no(capabilities.launch),
                yes_no(capabilities.resume),
            );
        }
        let checked_at = entry
            .checked_at
            .and_then(super::support::utc_datetime)
            .map_or(String::new(), |time| {
                let precision = if time.subsec_nanosecond() == 0 { 0 } else { 9 };
                format!(" at {time:.precision$}Z")
            });
        match entry.check_outcome {
            HarnessCheckOutcome::NotChecked => {
                if let Some(reason) = &entry.not_checked_reason {
                    outln!("  check: not checked ({})", reason.replace('_', " "));
                } else {
                    outln!("  check: not checked");
                }
            }
            HarnessCheckOutcome::Passed => {
                outln!(
                    "  check: passed{}{checked_at}",
                    entry
                        .check_profile
                        .as_deref()
                        .map_or(String::new(), |profile| format!(" on {profile}")),
                );
            }
            HarnessCheckOutcome::Failed => {
                outln!(
                    "  check: FAILED{checked_at} (step {}){}",
                    entry.failure_step.as_deref().unwrap_or("?"),
                    entry
                        .failure_error
                        .as_deref()
                        .map_or(String::new(), |error| format!(": {error}"))
                );
            }
        }
        if let Some(mismatch) = &entry.contract_mismatch {
            outln!("  contract mismatch: {mismatch}");
        }
        if let Some(agent) = &entry.check_agent {
            outln!("  check Agent: {agent}");
        }
    }
    for issue in &response.profile_command_issues {
        print_profile_command_issue(issue);
        let harness = response
            .harnesses
            .iter()
            .find(|row| row.harness == issue.harness);
        match (&issue.replacement, harness) {
            (Some(replacement), _) => {
                let version = replacement.version.as_deref().unwrap_or("version unknown");
                outln!("  installed replacement {} ({version})", replacement.cmd);
            }
            (None, Some(harness)) if harness.installed => {
                let version = harness.version.as_deref().unwrap_or("version unknown");
                outln!("  installed version {version}, replacement path unavailable");
            }
            (None, _) => outln!(
                "  no installed replacement found. Install or repair {} first.",
                issue.harness
            ),
        }
        outln!(
            "  repair: remove `cmd` from `[profiles.{}]` and save Profiles to follow the vendor installation.",
            issue.profile
        );
    }
    for (profile, reason) in &response.profile_cyber_access_program_issues {
        outln!("Codex profile {profile} has an unverified cyber access program. {reason}");
    }
    if response.owner_rules_check_unavailable {
        outln!("Owner rules comparison unavailable");
    }
    if !response.owner_rules_drift.is_empty() {
        use eliot_core::api::OwnerRulesGlobalFileStatus::{Different, Match, Missing, Unreadable};
        outln!("Global instruction files compared with Swarm owner rules");
        for file in &response.owner_rules_drift {
            let status = match file.status {
                Match => "matches",
                Different => "differs",
                Missing => "missing",
                Unreadable => "unreadable",
            };
            outln!("  {} {} ({status})", file.harness, file.path);
        }
    }
    outln!("First-call input by profile (tokens)");
    if response.profile_first_calls.is_empty() {
        outln!("  No measured profile samples");
    }
    for sample in &response.profile_first_calls {
        outln!(
            "  {} ({}, MCP {}) average {} over {} turns",
            sample.profile,
            sample.harness,
            sample.mcp_policy.as_deref().unwrap_or("unknown"),
            sample.average_input_tokens,
            sample.sampled_turns,
        );
    }
    if response.profile_first_calls_truncated {
        outln!(
            "  Limited to the newest {} retained turn rows",
            eliot_core::api::PROFILE_FIRST_CALL_WINDOW
        );
    }
    for sample in &response.profile_native_child_usage {
        outln!(
            "  {} ({}, MCP {}) native children on {}/{} turns with known attribution ({} unknown). Median parent tokens with children {} (n={}), without children {} (n={})",
            sample.profile,
            sample.harness,
            sample.mcp_policy.as_deref().unwrap_or("unknown"),
            sample.turns_with_children,
            sample.turns_with_children + sample.turns_without_children,
            sample.turns_with_unknown_children,
            counter_cell(sample.median_parent_tokens_with_children),
            sample.token_samples_with_children,
            counter_cell(sample.median_parent_tokens_without_children),
            sample.token_samples_without_children,
        );
    }
    if response.profile_native_child_usage_truncated {
        outln!(
            "  Native child comparison uses the newest {} retained turn rows",
            eliot_core::api::PROFILE_FIRST_CALL_WINDOW
        );
    }
    if !response.goal_check_deadlines.is_empty() {
        outln!("Goal check deadlines");
    }
    for check in &response.goal_check_deadlines {
        let source = match check.source {
            GoalCheckDeadlineSource::Explicit => "explicit",
            GoalCheckDeadlineSource::History => "history",
            GoalCheckDeadlineSource::Fallback => "fallback",
        };
        let subject = check.agent.as_deref().unwrap_or("project policy");
        outln!(
            "  {} / {} / {}  {} ms ({source}, {} successful runs)",
            check.project_id,
            subject,
            check.check_program,
            check.deadline_ms,
            check.history_size,
        );
    }
    if let Some(attention) = &response.attention_thresholds
        && !attention.pairs.is_empty()
    {
        outln!("Attention thresholds");
        for pair in &attention.pairs {
            outln!("  {} / {}", pair.project, pair.profile);
            for (kind, value) in [
                ("no_progress", pair.no_progress),
                ("no_code_progress", pair.no_code_progress),
            ] {
                let basis = match value.normal_p90_secs {
                    Some(normal) => format!("p90 {normal} s"),
                    None => "fallback".to_owned(),
                };
                outln!(
                    "    {kind}  {} s ({basis}, {} successful turns)",
                    value.threshold_secs,
                    value.history_count,
                );
            }
        }
        if attention.truncated {
            outln!("  Additional profile/project pairs omitted");
        }
    }
}

pub(crate) async fn run_heavy(
    HeavyArgs {
        agent:
            OptionalAgent {
                agent: agent_positional,
                legacy_agent,
            },
        generation: ReadGenerationArgs { generation },
        window_secs,
    }: HeavyArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    let params = ObserveHeavyRequest {
        agent: resolve_agent_target(agent_positional, legacy_agent)?,
        generation,
        window_secs,
    };
    read_and_print_or_human!(
        &data_dir,
        json_output,
        "observe.heavy",
        params,
        ObserveHeavyResponse,
        |response| print_heavy_table(&response)
    )
}

pub(crate) fn print_heavy_table(response: &ObserveHeavyResponse) {
    outln!(
        "Heavy work over the last {} s (since {}):",
        response.window_secs,
        response.since
    );
    outln!(
        "{:<8} {:<8} {:<10} {:<10} {:<12} LATEST",
        "AGENT",
        "EPISODES",
        "WALL_S",
        "CPU_S",
        "PEAK_RSS_B"
    );
    for totals in &response.agents {
        outln!(
            "{:<8} {:<8} {:<10} {:<10} {:<12} {}",
            totals.agent,
            totals.episodes.len(),
            totals.total_duration_ms / 1000,
            totals.total_cpu_ms / 1000,
            totals.peak_rss_bytes,
            totals
                .episodes
                .first()
                .map(|episode| episode.category.as_str())
                .unwrap_or("-"),
        );
    }
    if response.truncated {
        outln!("truncated: the window holds more episodes than shown");
    }
    if response.agents.is_empty() {
        outln!("no heavy episodes in this window");
    }
}

pub(crate) async fn run_git_status(
    GitStatusArgs {
        agent,
        generation: ReadGenerationArgs { generation },
    }: GitStatusArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    let params = AgentGitRequest {
        id: agent,
        generation,
    };
    read_and_print!(
        &data_dir,
        json_output,
        "agent.git",
        params,
        AgentGitResponse
    )
}

pub(crate) async fn run_patch_digest(
    GitStatusArgs {
        agent,
        generation: ReadGenerationArgs { generation },
    }: GitStatusArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    let params = AgentPatchDigestRequest {
        id: agent,
        generation,
    };
    read_and_print!(
        &data_dir,
        json_output,
        "agent.patch_digest",
        params,
        AgentPatchDigestResponse
    )
}

pub(crate) async fn run_diff(
    args: super::args::DiffArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    use eliot_core::api::{AgentDiffRequest, AgentDiffResponse, GitDiffSource};
    let request = AgentDiffRequest {
        id: args.target.agent,
        generation: args.target.generation.generation,
        source: match args.source.as_str() {
            "branch" => GitDiffSource::Branch,
            "last-turn" => GitDiffSource::LastTurn,
            _ => GitDiffSource::Uncommitted,
        },
        path: args.path,
    };
    read_and_print_or_human!(
        &data_dir,
        json_output,
        "agent.diff",
        request,
        AgentDiffResponse,
        |response: AgentDiffResponse| {
            for file in response.files {
                let mut text = String::with_capacity(file.text.len());
                for character in file.text.chars() {
                    if character.is_control() && !matches!(character, '\t' | '\n') {
                        text.extend(character.escape_default());
                    } else {
                        text.push(character);
                    }
                }
                super::render::multiline(&text, false);
                if file.truncated {
                    if !file.text.is_empty() && !file.text.ends_with('\n') {
                        outln!();
                    }
                    outln!("[Diff truncated for {}]", file.path);
                }
            }
            if response.truncated {
                diag!("Diff is truncated or has incomplete file coverage.");
            }
        }
    )
}

pub(crate) async fn run_edits(
    EditsArgs {
        agent,
        generation: ReadGenerationArgs { generation },
        after,
        page: PageArgs { limit },
    }: EditsArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    validate_limit(limit)?;
    let params = AgentEditsRequest {
        id: agent,
        generation,
        after,
        limit,
    };
    read_and_print!(
        &data_dir,
        json_output,
        "agent.edits",
        params,
        AgentEditsResponse
    )
}

pub(crate) async fn run_watch(
    WatchArgs { agent, after }: WatchArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    watch(&data_dir, agent.as_deref(), after, json_output).await
}

pub(crate) async fn run_result(
    ResultArgs {
        agent,
        generation: GenerationArgs { generation },
        turn_id,
        before,
        page: PageArgs { limit },
        metadata,
        wait,
        timeout_seconds,
    }: ResultArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    validate_limit(limit)?;
    let before = before
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|_| Failure::new(2, "--before must be a JSON result cursor"))?;
    let mut params = AgentResultRequest {
        id: agent,
        generation,
        turn_id,
        before,
        limit: if wait { 1 } else { limit },
        metadata,
    };
    params.validate().map_err(Failure::for_read)?;
    let deadline = wait.then(|| wait_deadline(timeout_seconds)).transpose()?;
    let mut response = read_result(&data_dir, &params, deadline).await?;
    let exit = if let (Some(deadline), Some(turn)) = (deadline, response.turns.first()) {
        let binding = WaitTurnRef::new(&turn.agent, turn.generation, &turn.turn_id);
        let selected_latest = params.turn_id.is_none();
        params.generation = Some(binding.generation);
        params.turn_id = Some(binding.turn_id.clone());
        if turn.state == TurnState::Running {
            let request = SwarmWaitRequest::new(Vec::new(), vec![binding], "all", 0);
            let reply = WaitClient::Caller(&data_dir)
                .wait_set(request, deadline)
                .await?;
            if !reply.is_some_and(|reply| reply.completed) {
                return Err(unsettled("turn", "still_running"));
            }
        }
        if selected_latest || turn.state == TurnState::Running {
            response = read_result(&data_dir, &params, Some(deadline)).await?;
        }
        let turn = &response.turns[0];
        if turn.state == TurnState::Running {
            return Err(Failure::new(
                4,
                "turn outcome is unknown; exact turn still running",
            ));
        }
        turn_exit_code(turn)
    } else {
        0
    };
    let value = serde_json::to_value(&response)
        .map_err(|_| Failure::new(4, "agent.result response is invalid"))?;
    print_value_or_human(&value, json_output, || {
        let newest = response.turns.iter().find_map(|turn| {
            turn.final_text
                .as_deref()
                .filter(|text| !text.is_empty())
                .map(|text| (turn, text))
        });
        if let Some((_, text)) = newest {
            super::render::multiline(text, false);
            if !text.ends_with('\n') {
                outln!();
            }
        } else if response.turns.is_empty() {
            outln!("No retained turns for Agent {}.", response.agent);
        } else {
            outln!("No retained final answer text.");
        }
        outln!();
        outln!(
            "Agent: {} · generation: {}",
            response.agent,
            response.generation
        );
        if let Some(turn) = newest
            .map(|(turn, _)| turn)
            .or_else(|| response.turns.first())
        {
            let outcome = turn
                .outcome
                .as_ref()
                .map(|value| format!("{value:?}").to_lowercase());
            outln!(
                "Turn {} · generation {} · state {} · status {}",
                turn.turn_id,
                turn.generation,
                format!("{:?}", turn.state).to_lowercase(),
                outcome
                    .as_deref()
                    .or(turn.status.as_deref())
                    .unwrap_or("pending")
            );
        }
        if response.turns.len() > 1 || response.next.is_some() {
            outln!("Use --json to read additional turns and the page cursor.");
        }
    });
    Ok(exit)
}

async fn read_result(
    data_dir: &Path,
    params: &AgentResultRequest,
    deadline: Option<tokio::time::Instant>,
) -> Result<AgentResultResponse, Failure> {
    let call = eliot_client::client_call_typed(data_dir, "agent.result", params);
    let response = match deadline {
        Some(end) => wait_read(call, end, "turn", "exact result read unavailable").await?,
        None => call.await.map_err(Failure::for_read)?,
    };
    params
        .validate_response(&response)
        .map_err(Failure::invalid_response)?;
    Ok(response)
}

pub(crate) async fn run_history(
    HistoryArgs {
        agent,
        generation: ReadGenerationArgs { generation },
        source,
        view,
        turn_id,
        after,
        page: PageArgs { limit },
    }: HistoryArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    validate_limit(limit)?;
    let params = AgentHistoryRequest {
        id: agent,
        generation,
        source,
        view,
        turn_id,
        cursor: after,
        limit,
    };
    read_and_print!(
        &data_dir,
        json_output,
        "agent.history",
        params,
        ObservationPage
    )
}

pub(crate) async fn run_events(
    EventsArgs {
        after,
        page: PageArgs { limit },
    }: EventsArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    validate_limit(limit)?;
    let after = match after {
        Some(after) => after,
        None => {
            let bounds: EventsBoundsResponse = eliot_client::client_call_typed(
                &data_dir,
                "events.bounds",
                &EventsBoundsRequest {
                    filter: EventsFilter::default(),
                },
            )
            .await
            .map_err(Failure::for_read)?;
            bounds.validate().map_err(Failure::for_read)?;
            bounds.pruned_through
        }
    };
    let params = EventsReadRequest {
        after,
        limit,
        filter: EventsFilter::default(),
    };
    params.validate().map_err(Failure::for_read)?;
    let response: EventsReadResponse =
        eliot_client::client_call_typed(&data_dir, "events.read", &params)
            .await
            .map_err(Failure::for_read)?;
    response.validate(params.after).map_err(Failure::for_read)?;
    let result = serde_json::to_value(response)
        .map_err(|_| Failure::new(1, "unavailable: cannot render typed events.read response"))?;
    print_value(&result, json_output);
    Ok(0)
}

/// Consecutive transient transport failures tolerated before one watch
/// stream gives up with a typed error naming its resume cursor.
pub(crate) const WATCH_TRANSIENT_RETRIES: u32 = 30;
/// First retry delay; doubles per consecutive failure up to WATCH_MAX_BACKOFF.
const WATCH_RETRY_BASE: Duration = Duration::from_millis(200);
const WATCH_MAX_BACKOFF: Duration = Duration::from_secs(5);

/// How a watch polling step ends without a usable page.
enum WatchAttempt<T> {
    /// A fresh page (or the initial cursor) is ready.
    Ready(T),
    /// Ctrl-C arrived; exit 0.
    Cancelled,
    /// A typed domain error; the caller decides how to report it.
    Fatal(CoreError),
    /// The transient budget ran out; already converted to a typed failure
    /// naming the resume cursor when one is known.
    Drained(Failure),
}

/// Transient transport failures a watch rides out by re-issuing
/// `events.subscribe` from its last cursor: the client-side absolute
/// deadline, a dropped connection, a failed frame write, or the daemon
/// closing the live event bus while draining.
pub(crate) fn is_transient_watch_error(error: &CoreError) -> bool {
    error.failure_where.as_deref() == Some("client.rpc.read_deadline")
        || error.code == ErrorCode::Unavailable
            && (error.failure_where.as_deref() == Some("client.ipc")
                || error.message.contains("event bus is closed"))
}

/// The daemon is unreachable (not running, refused endpoint, unreadable data
/// directory): fail fast, but keep the stream's resume cursor.
fn is_watch_unreachable(error: &CoreError) -> bool {
    matches!(
        error.code.as_str(),
        "unavailable" | "platform_io" | "data_dir_unavailable"
    ) && error.message.contains("hint: data_dir=")
}

/// Backoff before re-issuing a poll after `consecutive` transient failures.
pub(crate) fn watch_retry_delay(consecutive: u32) -> Duration {
    let shift = consecutive.min(5);
    WATCH_RETRY_BASE
        .checked_mul(1 << shift)
        .unwrap_or(WATCH_MAX_BACKOFF)
        .saturating_add(super::waits::retry_jitter())
        .min(WATCH_MAX_BACKOFF)
}

/// Append the stream's resume cursor to a typed watch failure, so a dead
/// watch never strands its position behind a generic error.
fn with_watch_resume_cursor(mut failure: Failure, after: i64) -> Failure {
    failure.message = format!("{}; resume with --after {after}", failure.message);
    failure
}

/// Bounded retry around one watch RPC. Transient transport failures back off
/// and re-issue from the same cursor; only Ctrl-C, typed domain errors, or
/// an exhausted retry budget end the poll.
#[expect(
    clippy::disallowed_methods,
    reason = "The watch poll owns its bounded retry wait."
)]
async fn watch_poll<T, Fut>(
    mut attempt: impl FnMut() -> Fut,
    resume_after: Option<i64>,
) -> WatchAttempt<T>
where
    Fut: std::future::Future<Output = Result<T, CoreError>>,
{
    let mut consecutive = 0_u32;
    loop {
        let poll = tokio::select! {
            result = attempt() => result,
            signal = tokio::signal::ctrl_c() => {
                return match signal {
                    Ok(()) => WatchAttempt::Cancelled,
                    Err(error) => WatchAttempt::Drained(Failure::new(
                        1,
                        format!("cannot listen for Ctrl+C: {error}"),
                    )),
                };
            }
        };
        match poll {
            Ok(value) => return WatchAttempt::Ready(value),
            Err(error) if is_transient_watch_error(&error) => {
                consecutive += 1;
                if consecutive > WATCH_TRANSIENT_RETRIES {
                    let failure = Failure::for_read(error);
                    return WatchAttempt::Drained(match resume_after {
                        Some(after) => with_watch_resume_cursor(failure, after),
                        None => failure,
                    });
                }
                let cancelled = tokio::select! {
                    () = tokio::time::sleep(watch_retry_delay(consecutive)) => false,
                    signal = tokio::signal::ctrl_c() => {
                        match signal {
                            Ok(()) => true,
                            Err(error) => {
                                return WatchAttempt::Drained(Failure::new(
                                    1,
                                    format!("cannot listen for Ctrl+C: {error}"),
                                ));
                            }
                        }
                    }
                };
                if cancelled {
                    return WatchAttempt::Cancelled;
                }
            }
            Err(error) => return WatchAttempt::Fatal(error),
        }
    }
}

/// Translate a pruned watch cursor into the retained resume cursor: the
/// journal's current prune floor replays exactly the retained history.
async fn watch_gap_failure(data_dir: &Path, after: i64, error: CoreError) -> Failure {
    let params = EventsBoundsRequest {
        filter: EventsFilter::default(),
    };
    let cursor = match eliot_client::client_call_typed::<_, EventsBoundsResponse>(
        data_dir,
        "events.bounds",
        &params,
    )
    .await
    {
        Ok(bounds) if bounds.validate().is_ok() && after < bounds.pruned_through => {
            Some(bounds.pruned_through)
        }
        _ => None,
    };
    let failure = Failure::for_read(error);
    match cursor {
        Some(cursor) => with_watch_resume_cursor(failure, cursor),
        None => with_watch_resume_cursor(failure, after),
    }
}

pub(crate) async fn watch(
    data_dir: &Path,
    agent: Option<&str>,
    after: Option<i64>,
    json_output: bool,
) -> Result<u8, Failure> {
    let writer = super::render::StreamWriter::new()
        .map_err(|error| Failure::new(1, format!("cannot start watch output: {error}")))?;
    let filter = EventsFilter {
        agents: agent.into_iter().map(str::to_owned).collect(),
        ..EventsFilter::default()
    };
    let mut after = match after {
        Some(after) => after,
        None => {
            let filter = filter.clone();
            match watch_poll(
                || async {
                    let params = EventsBoundsRequest {
                        filter: filter.clone(),
                    };
                    params.validate()?;
                    let bounds: EventsBoundsResponse =
                        eliot_client::client_call_typed(data_dir, "events.bounds", &params).await?;
                    bounds.validate()?;
                    Ok(bounds.hi)
                },
                None,
            )
            .await
            {
                WatchAttempt::Ready(hi) => hi,
                WatchAttempt::Cancelled => return Ok(0),
                WatchAttempt::Fatal(error) => {
                    return Err(Failure::for_read(error));
                }
                WatchAttempt::Drained(failure) => return Err(failure),
            }
        }
    };
    loop {
        let params = EventsSubscribeRequest {
            after,
            limit: PAGE_SIZE,
            wait_ms: 1_000,
            filter: filter.clone(),
        };
        params.validate().map_err(Failure::for_read)?;
        let data_dir = data_dir.to_path_buf();
        let response = match watch_poll(
            || {
                let params = EventsSubscribeRequest {
                    after,
                    limit: PAGE_SIZE,
                    wait_ms: 1_000,
                    filter: filter.clone(),
                };
                let data_dir = data_dir.clone();
                async move {
                    eliot_client::client_call_typed::<_, EventsSubscribeResponse>(
                        &data_dir,
                        "events.subscribe",
                        &params,
                    )
                    .await
                }
            },
            Some(after),
        )
        .await
        {
            WatchAttempt::Ready(response) => response,
            WatchAttempt::Cancelled => return Ok(0),
            WatchAttempt::Fatal(error) if error.code == ErrorCode::HistoryGap => {
                return Err(watch_gap_failure(&data_dir, after, error).await);
            }
            WatchAttempt::Fatal(error) if is_watch_unreachable(&error) => {
                return Err(with_watch_resume_cursor(Failure::for_read(error), after));
            }
            WatchAttempt::Fatal(error) => return Err(Failure::for_read(error)),
            WatchAttempt::Drained(failure) => return Err(failure),
        };
        response.validate(params.after).map_err(Failure::for_read)?;
        for event in &response.events {
            let value = serde_json::to_value(event).map_err(|_| {
                Failure::new(1, "unavailable: cannot render typed events.subscribe event")
            })?;
            let output = tokio::select! {
                result = writer.value(&value, json_output) => result,
                signal = tokio::signal::ctrl_c() => {
                    return signal
                        .map(|()| 0)
                        .map_err(|error| Failure::new(1, format!("cannot listen for Ctrl+C: {error}")));
                }
            };
            match output {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => return Ok(0),
                Err(error) => {
                    return Err(Failure::new(
                        1,
                        format!("cannot write or flush watch output: {error}"),
                    ));
                }
            }
        }
        // The server's scan cursor includes filtered-out records as well.
        after = response.next;
    }
}

/// Build a compact `agent.list` request from CLI paging, scope filters and the
/// observations flag behind `swarm top`. Unknown state names reject here so a
/// typo never reads back as an empty fleet.
pub(crate) fn list_params(
    after: Option<String>,
    limit: usize,
    observations: bool,
    json_output: bool,
    filter: ListFilterArgs,
) -> Result<AgentListRequest, Failure> {
    let state = filter
        .state
        .map(|value| {
            serde_json::from_value::<AgentState>(Value::String(value)).map_err(|_| {
                Failure::new(
                    2,
                    "state must be unknown, created, starting, idle, busy, waiting, stopped, failed or lost",
                )
            })
        })
        .transpose()?;
    // `recent` is the default only for humans reading the table: `--json`
    // keeps the stable ID order for scripts, and an `id`-form `--after aN`
    // cursor keeps ID order unless `--order` says otherwise. RPC and MCP
    // already default to ID order at the DTO.
    let order = match filter.order.as_deref() {
        Some("recent") => eliot_core::api::AgentListOrder::Recent,
        Some("id") => eliot_core::api::AgentListOrder::Id,
        Some(_) => return Err(Failure::new(2, "order must be recent or id")),
        None if json_output => eliot_core::api::AgentListOrder::Id,
        None if after.as_deref().is_some_and(|cursor| !cursor.contains('@')) => {
            eliot_core::api::AgentListOrder::Id
        }
        None => eliot_core::api::AgentListOrder::Recent,
    };
    Ok(AgentListRequest {
        archived: serde_json::from_value(Value::String(filter.archived))
            .map_err(|_| Failure::new(2, "invalid archived filter"))?,
        after,
        limit,
        observations,
        order,
        state,
        states: None,
        project: filter.project,
        project_scope: None,
        harness: filter.harness,
        parent: filter.parent,
        root: filter.root,
        query: None,
    })
}

pub(crate) async fn read_agent_list(
    data_dir: &Path,
    params: &AgentListRequest,
) -> Result<AgentListResponse, Failure> {
    params.validate().map_err(Failure::for_read)?;
    let response: AgentListResponse =
        eliot_client::client_call_typed(data_dir, "agent.list", params)
            .await
            .map_err(Failure::for_read)?;
    params
        .validate_response(&response)
        .map_err(Failure::invalid_response)?;
    Ok(response)
}

async fn read_top_agent_list(
    data_dir: &Path,
    params: &AgentListRequest,
) -> Result<TopListRead, Failure> {
    params.validate().map_err(Failure::for_read)?;
    let raw: Value = eliot_client::client_call_typed(data_dir, "agent.list", params)
        .await
        .map_err(Failure::for_read)?;
    let Some(raw_object) = raw.as_object() else {
        return Err(Failure::invalid_response(CoreError::invalid_field(
            "response",
            "object containing agents",
        )));
    };
    let Some(raw_rows) = raw_object.get("agents").and_then(Value::as_array) else {
        return Err(Failure::invalid_response(CoreError::invalid_field(
            "response.agents",
            "array of Agent rows",
        )));
    };

    let mut envelope = raw.clone();
    let Some(envelope_object) = envelope.as_object_mut() else {
        return Err(Failure::invalid_response(CoreError::invalid_field(
            "response",
            "object containing agents",
        )));
    };
    envelope_object.insert("agents".to_owned(), Value::Array(Vec::new()));
    let mut response: AgentListResponse =
        eliot_core::api::discovery::decode_params_at(envelope, "response")
            .map_err(Failure::invalid_response)?;

    let mut accepted_rows = Vec::with_capacity(raw_rows.len());
    let mut rejected_rows = Vec::new();
    let mut row_keys = Vec::with_capacity(raw_rows.len());
    for (index, raw_row) in raw_rows.iter().enumerate() {
        let agent_id = raw_row
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| eliot_core::parse_agent_id(id).is_ok());
        row_keys.push((
            raw_row
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            raw_row
                .get("updated_at")
                .and_then(Value::as_i64)
                .unwrap_or(-1),
        ));

        let decoded = eliot_core::api::discovery::decode_params_at::<AgentListRow>(
            raw_row.clone(),
            &format!("response.agents[{index}]"),
        );
        match decoded {
            Ok(row) => match params.validate_row(&row, index) {
                Ok(()) => accepted_rows.push(row),
                Err(error) => rejected_rows.push(top_row_diagnostic(index, agent_id, error)),
            },
            Err(error) => rejected_rows.push(top_row_diagnostic(index, agent_id, error)),
        }
    }

    response.agents = accepted_rows;
    let byte_limited = response.truncated && raw_rows.len() < params.limit;
    let page = params.validate_response_page(&response, &row_keys);
    let totals = params.validate_response_state_totals(&response);
    let continuation_error = match (page, totals) {
        (Ok(()), Ok(())) => None,
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Some(error.to_string()),
        (Err(page), Err(totals)) => Some(format!("{page}. {totals}")),
    };
    if continuation_error.is_some() {
        response.next = None;
    }

    Ok(TopListRead {
        response,
        rejected_rows,
        continuation_error,
        byte_limited,
    })
}

fn top_row_diagnostic(index: usize, agent_id: Option<&str>, error: CoreError) -> String {
    let identity = agent_id
        .map(|id| format!(" for Agent {id}"))
        .unwrap_or_else(|| " (Agent id unavailable)".to_owned());
    if error.details.is_some() {
        format!("response.agents[{index}]{identity}: {error}")
    } else {
        format!("response.agents[{index}]: {error}")
    }
}

/// Readable fleet table for `swarm ls` (summaries) and `swarm top` (plus
/// child activity, last-terminal usage and observation data availability).
/// `ACT_TURN` is the live active turn; `LAST_OUT`/`USAGE` belong to the
/// fleet usage cell (`last_turn_id` turn usage, or the session-snapshot
/// fallback), not the active turn. The usage cell shows the native total
/// when supplied, otherwise the input+output sum, with a scope suffix:
/// `(t)` turn-backed, `(s)` session fallback (fleet signal, never turn
/// expenditure; full session facts stay on `swarm usage`/`swarm show`).
/// `DATA` reports observation data availability only, never freshness or
/// liveness. `--json` keeps printing the raw response; this table never
/// replaces it.
/// Heavy-process observation for `swarm top`.
pub(crate) fn observe_cell(summary: &AgentSummary) -> String {
    heavy_cell(summary.heavy.as_ref())
}

pub(crate) fn print_agent_table(
    response: &AgentListResponse,
    with_observations: bool,
    rejected_rows: usize,
    byte_limited: bool,
) {
    if with_observations {
        outln!(
            "{:<6} {:<4} {:<22} {:<11} {:<12} {:<6} {:<11} {:<11} {:<12} {:<14}",
            "ID",
            "GEN",
            "STATE",
            "ACTIVITY",
            "ACT_TURN",
            "AGE",
            "LAST_OUT",
            "USAGE",
            "DATA",
            "OBS"
        );
    } else {
        outln!(
            "{:<6} {:<4} {:<22} {:<14} {:<9} {:<12} {:<6} {:<11} {:<11} {:<6} {:<22}",
            "ID",
            "GEN",
            "STATE",
            "PROJECT",
            "HARNESS",
            "ACT_TURN",
            "AGE",
            "LAST_OUT",
            "USAGE",
            "SEEN",
            "WORK"
        );
    }
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0);
    for row in &response.agents {
        let summary = &row.summary;
        let turn = summary.active_turn.as_deref().unwrap_or("-");
        let age = age_cell(summary.progress_age_ms);
        let outcome = summary
            .last_outcome
            .map(|outcome| outcome.as_str())
            .unwrap_or("-");
        if with_observations {
            let activity = summary
                .activity
                .as_ref()
                .map(|activity| activity_state_name(activity.state))
                .unwrap_or("-");
            let observation = row
                .observation
                .as_ref()
                .map(|view| match view {
                    eliot_core::api::ObservationView::Data(_) => "data".to_owned(),
                    eliot_core::api::ObservationView::Unavailable { error_code, .. } => {
                        truncate_cell(error_code, 12)
                    }
                })
                .unwrap_or_else(|| "-".to_owned());
            outln!(
                "{:<6} {:<4} {:<22} {:<11} {:<12} {:<6} {:<11} {:<11} {:<12} {:<14}",
                truncate_cell(&summary.id, 6),
                summary.generation,
                truncate_cell(&summary.display_state(), 22),
                activity,
                truncate_cell(turn, 12),
                age,
                outcome,
                fleet_usage_cell(summary),
                observation,
                truncate_cell(&observe_cell(summary), 14),
            );
        } else {
            let seen = age_cell(
                now_ms
                    .checked_sub(summary.updated_at)
                    .filter(|age| *age >= 0),
            );
            outln!(
                "{:<6} {:<4} {:<22} {:<14} {:<9} {:<12} {:<6} {:<11} {:<11} {:<6} {:<22}",
                truncate_cell(&summary.id, 6),
                summary.generation,
                truncate_cell(&summary.display_state(), 22),
                truncate_cell(&eliot_core::display_path(&summary.project), 14),
                truncate_cell(&summary.harness, 9),
                truncate_cell(turn, 12),
                age,
                outcome,
                fleet_usage_cell(summary),
                seen,
                truncate_cell(&work_cell(summary), 22),
            );
        }
        if let Some(status) = eliot_core::api::agent_status_line(
            summary.active_turn.as_deref(),
            summary.provider_hold.as_ref(),
            summary.native_notice.as_ref(),
            now_ms,
        ) {
            outln!("       {status}");
        }
    }
    if response.agents.is_empty() {
        if rejected_rows == 0 {
            outln!("(no Agents in scope for these filters)");
        } else {
            outln!("(no valid Agent rows in this page)");
        }
    }
    if with_observations {
        outln!(
            "total {} shown {} rejected {} truncated {} byte-budget {} next {} (full record: swarm show <id>)",
            response.total,
            response.agents.len(),
            rejected_rows,
            yes_no(response.truncated),
            yes_no(byte_limited),
            response.next.as_deref().unwrap_or("-"),
        );
    } else {
        outln!(
            "total {} shown {} truncated {} next {} (full record: swarm show <id>)",
            response.total,
            response.agents.len(),
            yes_no(response.truncated),
            response.next.as_deref().unwrap_or("-"),
        );
    }
}

/// Fleet usage cell for `swarm ls`/`swarm top`: the shared
/// [`AgentSummary::fleet_usage`] count with a scope suffix. `(t)` marks
/// turn-backed usage; `(s)` marks the session-snapshot fallback, which is
/// visibility only and never turn expenditure. No usage reads as `-`.
pub(crate) fn fleet_usage_cell(summary: &AgentSummary) -> String {
    match summary.fleet_usage() {
        None => "-".to_owned(),
        Some((tokens, scope)) => {
            let scope = if scope == "session" { "s" } else { "t" };
            let partial = if summary.fleet_usage_is_partial() {
                ",partial"
            } else {
                ""
            };
            format!("{tokens}({scope}{partial})")
        }
    }
}

/// Readable usage summary for `swarm usage`. Turn scopes never merge: each
/// row is one native attribution scope with its own subtotals, and `--`
/// marks a counter no counted turn supplied. Session cumulative counters
/// carry their coverage; cost sums only within one verbatim unit. `--json`
/// keeps printing the raw response; this table never replaces it.
pub(crate) fn print_usage_table(response: &UsageSummaryResponse) {
    let scope = if let Some(agent) = &response.scope.agent {
        match response.scope.generation {
            Some(generation) => format!("agent {agent}#{generation}"),
            None => format!("agent {agent} (all generations)"),
        }
    } else if let Some(project) = &response.scope.project {
        format!("project {project}")
    } else if let Some(root) = &response.scope.root {
        format!("tree {root}")
    } else {
        "-".to_owned()
    };
    outln!(
        "usage {scope} agents {} ({} observed native) generations {} truncated {} history {} (pruned_through {})",
        response.agents_included,
        response.observed_native_agents,
        response.generations_included,
        yes_no(response.truncated),
        if response.history_complete {
            "complete"
        } else {
            "partial"
        },
        response.pruned_through,
    );
    outln!("  {}", response.history_reason);
    outln!(
        "  turns counted {} with_usage {} without_usage {} excluded unknown {} running {}",
        response.turns.turns_counted,
        response.turns.turns_counted - response.turns.turns_without_usage,
        response.turns.turns_without_usage,
        response.turns.turns_unknown_excluded,
        response.turns.turns_running_excluded,
    );
    outln!("  usage by role (input counts cache reads once; cache writes are in normalized input)");
    outln!(
        "    context average uses retained session.usage observations; missing values are excluded"
    );
    outln!(
        "    {:<10} {:>12} {:>8} {:>12} {:>8} {:>12} {:>8} {:>8} {:>9}",
        "ROLE",
        "INPUT",
        "INPUT_N",
        "OUTPUT",
        "OUTPUT_N",
        "AVG_CTX/CALL",
        "CTX_OBS",
        "CTX_N",
        "CTX_MISS"
    );
    for (name, role) in [
        ("managers", &response.by_role.managers),
        ("executors", &response.by_role.executors),
    ] {
        outln!(
            "    {:<10} {:>12} {:>8} {:>12} {:>8} {:>12} {:>8} {:>8} {:>9}",
            name,
            counter_cell(role.input_tokens),
            role.input_samples,
            counter_cell(role.output_tokens),
            role.output_samples,
            counter_cell(role.average_context_tokens),
            role.context_observations,
            role.context_samples,
            role.context_missing,
        );
    }
    if response.swarm_mcp.is_empty() {
        outln!("  swarm MCP calls per turn: none retained");
    } else {
        outln!("  swarm MCP calls per turn:");
        for usage in &response.swarm_mcp {
            outln!(
                "    {}#{} turn {} calls {} refusals {}",
                usage.agent,
                usage.generation,
                usage.turn_id,
                usage.calls,
                usage.refusals
            );
        }
    }
    if response.swarm_mcp_truncated {
        outln!("  swarm MCP usage limited to the most recent {MAX_SWARM_MCP_TURNS} turns");
    }
    outln!("  first-call input (tokens)");
    if response.first_calls.is_empty() {
        outln!("    No measured turns");
    }
    for sample in &response.first_calls {
        outln!(
            "    {}#{} turn {} input {}",
            sample.agent,
            sample.generation,
            sample.turn_id,
            sample.input_tokens
        );
    }
    if response.first_calls_truncated {
        outln!(
            "    Limited to the newest {} measured turns",
            eliot_core::api::MAX_FIRST_CALL_TURNS
        );
    }
    if !response.native_child_turns.is_empty() {
        outln!("  native children by turn");
        for turn in &response.native_child_turns {
            let children = match turn.has_native_children {
                Some(true) => "yes",
                Some(false) => "none observed",
                None => "unbound",
            };
            outln!(
                "    {}#{} turn {} {children}",
                turn.agent,
                turn.generation,
                turn.turn_id
            );
        }
    }
    if response.native_child_turns_truncated {
        outln!(
            "    Limited to the newest {} retained turns",
            eliot_core::api::MAX_NATIVE_CHILD_TURN_MARKERS
        );
    }
    outln!(
        "  {:<14} {:<7} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10}",
        "SCOPE",
        "COUNTED",
        "INPUT",
        "OUTPUT",
        "REASON",
        "THINK",
        "CACHE_R",
        "CACHE_W",
        "TOTAL"
    );
    for entry in &response.turns.by_scope {
        let total = counter_cell(entry.totals.reported_total());
        let partial = if entry.turns_missing.total_tokens > 0 {
            "*"
        } else {
            ""
        };
        outln!(
            "  {:<14} {:<7} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10} {:>10}",
            truncate_cell(&entry.scope, 14),
            entry.turns_counted,
            counter_cell(entry.totals.input_tokens),
            counter_cell(entry.totals.output_tokens),
            counter_cell(entry.totals.reasoning_tokens),
            counter_cell(entry.totals.thinking_tokens),
            counter_cell(entry.totals.cache_read_tokens),
            counter_cell(entry.totals.cache_write_tokens),
            format!("{total}{partial}"),
        );
    }
    if response
        .turns
        .by_scope
        .iter()
        .any(|entry| entry.turns_missing.total_tokens > 0)
    {
        outln!("  * partial token count");
    }
    outln!(
        "  turns missing counters: {}",
        missing_cell(&response.turns.turns_missing)
    );
    outln!(
        "  sessions snapshots {} without_snapshot {} occupancy {} capacity {}",
        response.sessions.snapshots,
        response.sessions.generations_without_snapshot,
        response.sessions.context_occupancy_supplied,
        response.sessions.context_capacity_supplied,
    );
    for (name, subtotal) in [
        ("input", &response.sessions.cumulative_tokens.input_tokens),
        ("output", &response.sessions.cumulative_tokens.output_tokens),
        (
            "cache_read",
            &response.sessions.cumulative_tokens.cache_read_tokens,
        ),
        (
            "cache_write",
            &response.sessions.cumulative_tokens.cache_write_tokens,
        ),
    ] {
        outln!(
            "    cumulative {name}: total {} supplied {} missing {} complete {}",
            subtotal
                .total
                .map(|total| total.to_string())
                .as_deref()
                .unwrap_or("--"),
            subtotal.supplied,
            subtotal.missing,
            yes_no(subtotal.complete),
        );
    }
    if response.sessions.cost_by_unit.is_empty() {
        outln!(
            "    cost: none (snapshots without cost {})",
            response.sessions.snapshots_without_cost
        );
    } else {
        for cost in &response.sessions.cost_by_unit {
            outln!(
                "    cost [{}]: {} over {} snapshots",
                cost.unit,
                cost.total_amount,
                cost.snapshots
            );
        }
        outln!(
            "    snapshots without cost {}",
            response.sessions.snapshots_without_cost
        );
    }
    if response.recent_turns.is_empty() {
        outln!("  recent Agent turns: no retained turn provenance");
    } else {
        outln!("  recent Agent turns");
        for row in &response.recent_turns {
            outln!(
                "    Agent {}#{}{} {}",
                row.agent,
                row.generation,
                if row.native_child {
                    " native-child"
                } else {
                    ""
                },
                usage_turn_line(&row.turn)
            );
        }
    }
    if response.recent_turns_truncated {
        outln!("    Earlier Agent turns are omitted.");
    }
}

pub(crate) fn counter_cell(value: Option<i64>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "--".to_owned())
}

pub(crate) fn missing_cell(missing: &TurnCounterMissing) -> String {
    format!(
        "input {} output {} reasoning {} thinking {} cache_read {} cache_write {} total {}",
        missing.input_tokens,
        missing.output_tokens,
        missing.reasoning_tokens,
        missing.thinking_tokens,
        missing.cache_read_tokens,
        missing.cache_write_tokens,
        missing.total_tokens,
    )
}

pub(crate) fn age_cell(age_ms: Option<i64>) -> String {
    let Some(age_ms) = age_ms else {
        return "-".to_owned();
    };
    if age_ms < 0 {
        return "-".to_owned();
    }
    let seconds = age_ms / 1_000;
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3_600 {
        format!("{}m", seconds / 60)
    } else if seconds < 86_400 {
        format!("{}h", seconds / 3_600)
    } else {
        format!("{}d", seconds / 86_400)
    }
}

pub(crate) fn truncate_cell(value: &str, width: usize) -> String {
    if value.len() <= width {
        return value.to_owned();
    }
    if width == 0 {
        return String::new();
    }
    value
        .chars()
        .take(width.saturating_sub(1))
        .collect::<String>()
        + "~"
}

pub(crate) async fn run_why(
    WhyArgs { target }: WhyArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    let params = DiagnoseRequest { target };
    read_and_print_or_human!(
        &data_dir,
        json_output,
        "diagnose",
        params,
        DiagnoseResponse,
        |response| print_why_diagnosis(&response)
    )
}

fn why_heading(response: &DiagnoseResponse) -> String {
    let Some(step) = eliot_core::api::diagnosis_reason(&response.steps) else {
        return format!("No failure details are available for {}", response.target);
    };
    let in_flight = step.kind == "command"
        && matches!(
            step.code.as_deref(),
            Some("accepted" | "queued" | "dispatched")
        );
    let healthy = step.kind == "agent"
        && step.message.is_none()
        && matches!(
            step.code.as_deref(),
            Some("created" | "starting" | "idle" | "busy" | "waiting" | "stopped" | "unknown")
        )
        && step
            .origin
            .as_deref()
            .is_none_or(|origin| origin == "unknown");
    let label = if healthy || in_flight {
        response.target.as_str()
    } else {
        eliot_core::origin_words(step.origin.as_deref().unwrap_or("unknown"))
    };
    format!("{label}: {}", step.user_message())
}

fn print_why_diagnosis(response: &DiagnoseResponse) {
    outln!("{}", why_heading(response));
    for step in &response.steps {
        let mut line = format!("  [{}]", step.kind);
        line.push_str(&format!(" {}", step.user_message()));
        if let Some(where_) = step.failure_where.as_deref() {
            line.push_str(&format!(" at {where_}"));
        }
        if let Some(exit) = step.exit_code {
            line.push_str(&format!(" exit {exit}"));
        }
        if let Some(ntstatus) = step.ntstatus.as_deref() {
            line.push_str(&format!(" {ntstatus}"));
        }
        outln!("{line}");
        if let Some(origin) = step.origin.as_deref() {
            outln!("    {}", eliot_core::origin_words(origin));
        }
    }
    if let Some(preceded_by) = response.preceded_by.as_deref() {
        outln!("  preceded by: {preceded_by}");
    }
    for entry in &response.attention_steps {
        let reaction = &entry.reaction;
        outln!(
            "  [monitoring, generation {}] {} ({})",
            entry.generation,
            reaction.step.replace('_', " "),
            reaction.outcome.replace('_', " "),
        );
    }
    if let Some(crash) = response.previous_crash.as_ref() {
        outln!("  previous crash: {}", crash.summary());
        outln!(
            "  recovery action: {}",
            eliot_core::api::CrashMarker::DAEMON_RECOVERY_ACTION
        );
    }
}

pub(crate) fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}
