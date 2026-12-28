//! Command and turn resolution, mail, variables, workers and claims.
use super::args::{
    ClaimArgs, ClaimCommand, ClaimListArgs, ClaimReleaseArgs, ClaimSetArgs, CmdArgs,
    CmdChildrenArgs, CmdCommand, CmdResolveArgs, CmdSettleStoppedArgs, CmdShowArgs, InboxArgs,
    MsgAckArgs, MsgArgs, MsgCommand, MsgSendArgs, MsgShowArgs, OptionalAgent, OwnerInboxArgs,
    OwnerInboxCommand, PageArgs, TurnArgs, TurnCommand, TurnResolveArgs, VarArgs, VarCommand,
    VarGetArgs, VarListArgs, VarSetArgs, WhoArgs,
};
use super::reads::resolve_agent_target;
use super::render;
use super::support::{
    Failure, command_value, mutate_and_print, mutation_id, print_value, print_value_or_human,
    read_and_print, read_checked, sleep_before_deadline, validate_limit, wait_deadline,
};
use eliot_core::api::discovery::{Checked, IdentityRequest, IdentityResponse};
use eliot_core::api::{
    ClaimListRequest, ClaimReleaseRequest, ClaimSetRequest, CommandChildrenRequest,
    CommandGetRequest, CommandResolution, CommandResolveRequest, MAX_BULK_OWNER_DECISIONS,
    MAX_VAR_VALUE_BYTES, MailAckRequest, MailInboxRequest, MailMode, MailReadRequest,
    MailSendRequest, OwnerBulkDecideRequest, OwnerBulkDecideResponse, OwnerDecideRequest,
    OwnerDecideResponse, OwnerInboxItemRef, OwnerInboxKind, OwnerInboxRequest, OwnerInboxResponse,
    SettleStoppedRequest, SettleStoppedResponse, TurnResolveRequest, TurnResolveStatus,
    VarGetRequest, VarListRequest, VarSetRequest, WhoRequest,
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};
use tokio::time::{Instant, timeout_at};

pub(crate) async fn run_cmd(
    CmdArgs { command }: CmdArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match command {
        CmdCommand::ResolveCustody {
            agent,
            generation,
            reason,
        } => {
            let request = eliot_core::api::FailedCustodyResolveRequest {
                id: mutation_id(id)?,
                agent,
                generation,
                reason,
            };
            request.validate().map_err(Failure::for_mutation)?;
            let response: eliot_core::api::FailedCustodyResolveResponse =
                crate::cli::support::call_typed(&data_dir, "agent.custody.resolve", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            if response.id != request.id
                || response.agent != request.agent
                || response.generation != generation
            {
                return Err(Failure::new(
                    4,
                    "custody resolution response binding differs",
                ));
            }
            render::reply(response, json_output, "invalid custody resolution receipt")?;
            Ok(0)
        }
        CmdCommand::SettleStopped(CmdSettleStoppedArgs { apply, after }) => {
            let request = SettleStoppedRequest {
                id: mutation_id(id)?,
                after,
                review: apply,
            };
            request.validate().map_err(Failure::for_mutation)?;
            let response: SettleStoppedResponse =
                crate::cli::support::call_typed(&data_dir, "command.settle_stopped", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            if response.id != request.id
                || response.applied != request.review.is_some()
                || request
                    .review
                    .as_ref()
                    .is_some_and(|review| review != &response.review)
            {
                return Err(Failure::new(4, "stop settlement response binding differs"));
            }
            let value = serde_json::to_value(&response)
                .map_err(|_| Failure::new(4, "stop settlement response is invalid"))?;
            print_value_or_human(&value, json_output, || {
                outln!(
                    "Historical settlement {}: {} proven stop(s), {} linked interrupt fallback(s), {} exact request-reply receipt(s), {} stop(s) still awaiting proof.",
                    if response.applied {
                        "applied"
                    } else {
                        "preview"
                    },
                    response.stops.len(),
                    response
                        .stops
                        .iter()
                        .filter(|stop| stop.interrupt_fallback.is_some())
                        .count(),
                    response.request_replies.len(),
                    response.awaiting_proof.len()
                );
                outln!("Review digest: {}", response.review);
                for stop in &response.stops {
                    outln!(
                        "  Agent {} generation {} · command {} · mark stopped: {}{}",
                        stop.agent,
                        stop.generation,
                        stop.command_id,
                        stop.mark_stopped,
                        stop.interrupted_turn
                            .as_deref()
                            .map(|turn| format!(" · interrupted turn {turn}"))
                            .unwrap_or_default()
                    );
                    if let Some(fallback) = &stop.interrupt_fallback {
                        outln!(
                            "    Owner interrupt {} → applied by fallback stop · turn {} · {}",
                            fallback.command_id,
                            fallback.turn_id.as_deref().unwrap_or("<idle>"),
                            fallback.reason
                        );
                    }
                }
                for command in &response.awaiting_proof {
                    outln!("  Awaiting generation custody or terminal turn proof: {command}");
                }
                for reply in &response.request_replies {
                    outln!(
                        "  Agent {} generation {} · {} command {} · request {} · turn {} · native receipt event {}",
                        reply.agent,
                        reply.generation,
                        reply.verb,
                        reply.command_id,
                        reply.request_id,
                        reply.turn_id,
                        reply.receipt_seq
                    );
                }
                if let Some(next) = response.next.as_deref() {
                    outln!("Continue with --after {next}");
                }
            });
            Ok(0)
        }
        CmdCommand::Cancel(CmdShowArgs { command_id }) => {
            let request = eliot_core::api::CommandCancelRequest {
                id: mutation_id(id)?,
                command_id,
            };
            request.validate().map_err(Failure::for_mutation)?;
            let response: eliot_core::api::CommandCancelResponse =
                crate::cli::support::call_typed(&data_dir, "command.cancel", &request)
                    .await
                    .map_err(Failure::for_mutation)?;
            if response.command_id != request.command_id
                || response.state != eliot_core::CommandState::Cancelled
            {
                return Err(Failure::new(4, "cancel response binding differs"));
            }
            render::reply(response, json_output, "invalid cancel response")?;
            Ok(0)
        }
        CmdCommand::Show(CmdShowArgs { command_id }) => {
            let params = CommandGetRequest::new(command_id);
            let response = read_checked(&data_dir, &params).await?;
            let result = command_value(response.clone())?;
            print_value_or_human(&result, json_output, || {
                outln!(
                    "Command {} · {} · {}",
                    response.id,
                    response.verb,
                    format!("{:?}", response.state).to_lowercase()
                );
                outln!("Method: {}", response.method);
                if let Some(target) = response.target.as_deref() {
                    outln!("Target: {target}");
                }
                if let Some(generation) = response.generation {
                    outln!("Generation: {generation}");
                }
                if let Some(turn) = response.turn_id.as_deref() {
                    outln!("Turn: {turn}");
                }
                if let Some(request) = response.request_id.as_deref() {
                    outln!("Request: {request}");
                }
                if let Some(outcome) = &response.outcome {
                    outln!("Outcome: {outcome}");
                }
            });
            Ok(0)
        }
        CmdCommand::Children(CmdChildrenArgs {
            command_id,
            after,
            page: PageArgs { limit },
        }) => {
            validate_limit(limit)?;
            let request = CommandChildrenRequest {
                id: command_id,
                after,
                limit,
            };
            read_and_print!(&data_dir, json_output, request)
        }
        CmdCommand::Resolve(CmdResolveArgs {
            command_id,
            status,
            legacy_as,
            reason,
        }) => {
            let resolution = match (status.as_deref(), legacy_as.as_deref()) {
                (Some(_), Some(_)) => {
                    return Err(Failure::new(2, "--status and --as cannot be used together"));
                }
                (Some("completed"), None) | (None, Some("applied")) => CommandResolution::Applied,
                (Some("failed"), None) | (None, Some("failed")) => CommandResolution::Failed,
                (Some("rejected"), None) => CommandResolution::Rejected,
                (None, None) => {
                    return Err(Failure::new(2, "--status or legacy --as is required"));
                }
                _ => {
                    return Err(Failure::new(
                        2,
                        "--status must be completed, failed, or rejected; --as must be applied or failed",
                    ));
                }
            };
            let request = CommandResolveRequest {
                id: mutation_id(id)?,
                command_id,
                resolution,
                reason,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
    }
}

pub(crate) async fn run_turn(
    TurnArgs { command }: TurnArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match command {
        TurnCommand::Resolve(TurnResolveArgs {
            agent,
            generation,
            turn_id,
            status,
            reason,
        }) => {
            let status = TurnResolveStatus::parse(&status).map_err(|_| {
                Failure::new(2, "--status must be completed, failed, or interrupted")
            })?;
            let request = TurnResolveRequest {
                id: mutation_id(id)?,
                agent,
                generation,
                turn_id,
                status,
                reason,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
    }
}

pub(crate) async fn run_msg(
    MsgArgs { command }: MsgArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match command {
        MsgCommand::Inbox(args) => run_mail_inbox(args, data_dir, json_output).await,
        MsgCommand::Send(MsgSendArgs {
            to,
            text,
            text_file: _,
            thread,
            reply_to,
            mode,
            no_wake,
        }) => {
            let mode: MailMode = serde_json::from_value(Value::String(mode))
                .map_err(|_| Failure::new(2, "mail mode must be queue, send, steer or inject"))?;
            let request = MailSendRequest {
                id: mutation_id(id)?,
                to,
                mode,
                wake: !no_wake,
                text: super::support::required_text(text)?,
                thread,
                reply_to_delivery: reply_to,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
        MsgCommand::Show(MsgShowArgs {
            delivery,
            agent:
                OptionalAgent {
                    agent: agent_positional,
                    legacy_agent,
                },
        }) => {
            let request = MailReadRequest {
                agent: resolve_agent_target(agent_positional, legacy_agent)?,
                delivery_id: delivery,
            };
            read_and_print!(&data_dir, json_output, request)
        }
        MsgCommand::Ack(MsgAckArgs {
            delivery,
            agent:
                OptionalAgent {
                    agent: agent_positional,
                    legacy_agent,
                },
        }) => {
            let agent = resolve_agent_target(agent_positional, legacy_agent)?;
            let request = MailAckRequest {
                id: mutation_id(id)?,
                agent,
                deliveries: delivery,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
    }
}

pub(crate) async fn run_inbox(
    OwnerInboxArgs {
        page,
        aged,
        command,
    }: OwnerInboxArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    let owner_paging = page.agent.is_none()
        && page.thread.is_none()
        && page.reply_to.is_none()
        && page.wait.is_none();
    if let Some(command) = command {
        if aged {
            return Err(Failure::new(
                2,
                "--aged is available on the Owner inbox read",
            ));
        }
        match command {
            OwnerInboxCommand::Decide { item, choice, args } => {
                return decide_inbox(&data_dir, &item, choice, args, json_output, id).await;
            }
            OwnerInboxCommand::Snooze { item } => {
                return decide_inbox(
                    &data_dir,
                    &item,
                    "snooze".to_owned(),
                    Vec::new(),
                    json_output,
                    id,
                )
                .await;
            }
            OwnerInboxCommand::Apply { kind, items, yes } => {
                if !owner_paging {
                    return Err(Failure::new(
                        2,
                        "inbox apply accepts Owner inbox paging only",
                    ));
                }
                return bulk_decide_inbox(
                    &data_dir,
                    kind,
                    items,
                    yes,
                    OwnerInboxRequest {
                        after: page.after,
                        limit: page.limit,
                    },
                    json_output,
                    id,
                )
                .await;
            }
        }
    }
    // Agent's unflagged invocation is its mailbox, not the Owner decision queue.
    if owner_paging && std::env::var_os("ELIOT_AGENT_ID").is_none() {
        let request = OwnerInboxRequest {
            after: page.after,
            limit: page.limit,
        };
        let method = if aged {
            "owner.inbox.aged"
        } else {
            "owner.inbox"
        };
        let response: OwnerInboxResponse =
            crate::cli::support::call_typed(&data_dir, method, &request)
                .await
                .map_err(Failure::for_read)?;
        return print_owner_inbox(&response, json_output);
    }
    if aged {
        return Err(Failure::new(
            2,
            "--aged requires the Owner inbox without mail selectors",
        ));
    }
    run_mail_inbox(page, data_dir, json_output).await
}

async fn decide_inbox(
    data_dir: &Path,
    item: &str,
    choice: String,
    args: Vec<String>,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    let item = parse_owner_inbox_item_ref(item)?;
    let mut fields = serde_json::Map::new();
    for arg in args {
        let (key, value) = arg
            .split_once('=')
            .filter(|(key, _)| !key.is_empty())
            .ok_or_else(|| Failure::new(2, "--arg must use KEY=VALUE"))?;
        let value = match key {
            "answers" => serde_json::from_str(value)
                .map_err(|_| Failure::new(2, "--arg answers must be valid JSON"))?,
            "confirm" => Value::Bool(
                value
                    .parse()
                    .map_err(|_| Failure::new(2, "--arg confirm must be true or false"))?,
            ),
            _ => Value::String(value.to_owned()),
        };
        if fields.insert(key.to_owned(), value).is_some() {
            return Err(Failure::new(2, "duplicate --arg key"));
        }
    }
    let request = OwnerDecideRequest {
        id: mutation_id(id)?,
        item,
        choice,
        args: (!fields.is_empty()).then_some(Value::Object(fields)),
    };
    request.validate().map_err(Failure::for_mutation)?;
    let response: OwnerDecideResponse =
        crate::cli::support::call_typed(data_dir, "owner.decide", &request)
            .await
            .map_err(Failure::for_mutation)?;
    render::reply(response, json_output, "owner.decide response is invalid")?;
    Ok(0)
}

async fn bulk_decide_inbox(
    data_dir: &Path,
    kind: Option<String>,
    items: Vec<String>,
    yes: bool,
    page: OwnerInboxRequest,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    let OwnerInboxRequest { after, limit } = page;
    let refs = match kind {
        Some(kind) if items.is_empty() => {
            if !(1..=MAX_BULK_OWNER_DECISIONS).contains(&limit.unwrap_or(100)) {
                return Err(Failure::new(2, "--limit must be between 1 and 100"));
            }
            let kind = parse_owner_inbox_kind(&kind)
                .ok_or_else(|| Failure::new(2, "unknown Owner inbox item kind"))?;
            let mut refs = BTreeMap::new();
            let mut cursor = after;
            let mut seen = HashSet::new();
            loop {
                let request = OwnerInboxRequest {
                    after: cursor.clone(),
                    limit: Some(limit.unwrap_or(100)),
                };
                request.effective_limit().map_err(Failure::for_read)?;
                let response: OwnerInboxResponse =
                    crate::cli::support::call_typed(data_dir, "owner.inbox", &request)
                        .await
                        .map_err(Failure::for_read)?;
                for item in response.items.into_iter().filter(|item| item.kind == kind) {
                    if !yes
                        && item.recommended.as_ref().is_some_and(|action| {
                            action.method == "command.submit"
                                && action.args["verb"].as_str() == Some("stop")
                        })
                    {
                        return Err(Failure::new(
                            2,
                            "kind-wide apply includes Stop recommendations; pass --yes or use reviewed --item refs",
                        ));
                    }
                    refs.insert(
                        (item.kind, item.subject.clone()),
                        OwnerInboxItemRef {
                            kind: item.kind,
                            subject: item.subject,
                            revision: item.revision,
                        },
                    );
                }
                if refs.len() > MAX_BULK_OWNER_DECISIONS {
                    return Err(Failure::new(
                        2,
                        "this kind has more than 100 current items; narrow with --after or pass reviewed --item refs",
                    ));
                }
                match response.next {
                    Some(next) => {
                        if !seen.insert(next.clone()) {
                            return Err(Failure::new(
                                4,
                                "owner.inbox repeated a page cursor while collecting current items",
                            ));
                        }
                        cursor = Some(next);
                    }
                    None => break,
                }
            }
            refs.into_values().collect()
        }
        None if !items.is_empty() => {
            if after.is_some() || limit.is_some() {
                return Err(Failure::new(
                    2,
                    "--after and --limit apply only with --kind",
                ));
            }
            items
                .iter()
                .map(|item| parse_owner_inbox_item_ref(item))
                .collect::<Result<Vec<_>, _>>()?
        }
        Some(_) => {
            return Err(Failure::new(2, "choose --kind or repeat --item, not both"));
        }
        None => {
            return Err(Failure::new(
                2,
                "inbox apply requires --kind or at least one --item",
            ));
        }
    };
    if refs.is_empty() {
        return print_owner_bulk_decisions(&OwnerBulkDecideResponse::default(), json_output);
    }
    let request = OwnerBulkDecideRequest {
        id: mutation_id(id)?,
        items: refs,
        decisions: Vec::new(),
        readback: false,
    };
    request.validate().map_err(Failure::for_mutation)?;
    let response: OwnerBulkDecideResponse =
        crate::cli::support::call_typed(data_dir, "owner.decide.bulk", &request)
            .await
            .map_err(Failure::for_mutation)?;
    print_owner_bulk_decisions(&response, json_output)
}

fn parse_owner_inbox_item_ref(item: &str) -> Result<OwnerInboxItemRef, Failure> {
    let invalid_item =
        || Failure::new(2, "expected the inbox item reference KIND/SUBJECT@REVISION");
    let (cursor, revision) = item.rsplit_once('@').ok_or_else(invalid_item)?;
    let (kind, subject) = cursor.split_once('/').ok_or_else(invalid_item)?;
    let kind = parse_owner_inbox_kind(kind).ok_or_else(invalid_item)?;
    Ok(OwnerInboxItemRef {
        kind,
        subject: subject.to_owned(),
        revision: revision.to_owned(),
    })
}

fn parse_owner_inbox_kind(value: &str) -> Option<OwnerInboxKind> {
    OwnerInboxKind::ALL
        .into_iter()
        .find(|candidate| candidate.as_str() == value)
}

fn print_owner_bulk_decisions(
    response: &OwnerBulkDecideResponse,
    json_output: bool,
) -> Result<u8, Failure> {
    let value = serde_json::to_value(response)
        .map_err(|_| Failure::new(4, "owner.decide.bulk response is invalid"))?;
    if json_output {
        print_value(&value, true);
    } else {
        outln!(
            "Bulk owner decisions: {} applied, {} skipped, {} failed.",
            response.applied.len(),
            response.skipped.len(),
            response.failed.len()
        );
        for item in &response.applied {
            outln!(
                "  Applied {}/{}@{} · {} · id={}",
                item.item.kind.as_str(),
                item.item.subject,
                item.item.revision,
                item.outcome,
                item.mutation_id
            );
        }
        for item in &response.skipped {
            outln!(
                "  Skipped {}/{}@{} · {} · id={}",
                item.item.kind.as_str(),
                item.item.subject,
                item.item.revision,
                item.reason,
                item.mutation_id
            );
        }
        for item in &response.failed {
            let certainty = if item.uncertain { "unknown" } else { "failed" };
            outln!(
                "  {certainty} {}/{}@{} · {}: {} · id={}",
                item.item.kind.as_str(),
                item.item.subject,
                item.item.revision,
                item.code,
                item.message,
                item.mutation_id
            );
        }
    }
    if response.failed.iter().any(|item| item.uncertain) {
        Ok(4)
    } else if !response.failed.is_empty() {
        Ok(1)
    } else {
        Ok(0)
    }
}

async fn run_mail_inbox(
    InboxArgs {
        agent,
        limit,
        after,
        thread,
        reply_to,
        wait,
    }: InboxArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    let request = MailInboxRequest {
        agent,
        limit,
        after,
        wait_ms: 0,
        thread,
        reply_to,
    };
    let (page, exit) = wait_for_read(
        &data_dir,
        request,
        wait,
        |request, ms| request.wait_ms = ms,
        |page| !page.deliveries.is_empty(),
        Failure::inbox_timeout,
    )
    .await?;
    render::reply(page, json_output, "mail.inbox response is invalid")?;
    Ok(exit)
}

// No --wait reads once; --wait 0 also reports an unmet condition as exit 5.
// A positive wait bounds every RPC and sleep, retaining the last checked page.
async fn wait_for_read<R: Checked>(
    data_dir: &Path,
    mut request: R,
    wait: Option<u64>,
    set_wait: impl Fn(&mut R, u64),
    ready: impl Fn(&R::Reply) -> bool,
    timeout: impl FnOnce() -> Failure,
) -> Result<(R::Reply, u8), Failure> {
    let Some(seconds) = wait.filter(|&seconds| seconds > 0) else {
        let page = read_checked(data_dir, &request).await?;
        let exit = if wait.is_some() && !ready(&page) {
            5
        } else {
            0
        };
        return Ok((page, exit));
    };
    let end = wait_deadline(seconds).map_err(|_| Failure::new(2, "--wait value is too large"))?;
    let mut last = None;
    loop {
        let remaining = end.saturating_duration_since(Instant::now());
        set_wait(&mut request, remaining.as_millis().min(30_000) as u64);
        let Ok(result) = timeout_at(end, read_checked(data_dir, &request)).await else {
            return last.map(|page| (page, 5)).ok_or_else(timeout);
        };
        let page = result?;
        if ready(&page) {
            return Ok((page, 0));
        }
        if Instant::now() >= end || sleep_before_deadline(end).await.is_err() {
            return Ok((page, 5));
        }
        last = Some(page);
    }
}

fn print_owner_inbox(response: &OwnerInboxResponse, json_output: bool) -> Result<u8, Failure> {
    let value = serde_json::to_value(response)
        .map_err(|_| Failure::new(4, "owner.inbox response is invalid"))?;
    if json_output {
        print_value(&value, true);
    } else {
        if let Some(waiting) = response.waiting_over_24h {
            outln!("{waiting} Owner decisions waiting more than 24 hours.");
        }
        if response.items.is_empty() {
            if response.waiting_over_24h.is_some_and(|count| count > 0) {
                outln!("No visible decisions on this page.");
            } else {
                outln!("Owner inbox is clear.");
            }
        }
        for item in &response.items {
            let seconds = item.age_ms / 1000;
            let age = if seconds >= 86_400 {
                format!("{}d {}h", seconds / 86_400, seconds / 3_600 % 24)
            } else if seconds >= 3_600 {
                format!("{}h {}m", seconds / 3_600, seconds / 60 % 60)
            } else if seconds >= 60 {
                format!("{}m", seconds / 60)
            } else {
                format!("{seconds}s")
            };
            outln!("{}@{} · {age}", item.cursor(), item.revision);
            outln!("  {}", item.reason);
            if let Some(group) = item.group.as_ref().filter(|group| group.affected > 1) {
                outln!("  {} affected Agents", group.affected);
            }
            if let Some(detail) = &item.detail {
                outln!("  {detail}");
            }
            if let Some(envelope) = &item.envelope {
                let receipt = if envelope.seen { " (acknowledged)" } else { "" };
                outln!("  Envelope {}{receipt}", envelope.id);
                if !envelope.seen {
                    outln!(
                        "  Acknowledge: swarm inbox decide {}@{} acknowledge",
                        item.cursor(),
                        item.revision
                    );
                }
            }
            if let Some(wait) = item.owner_wait() {
                outln!("  Next automatic step: {}", wait.next_step);
                if let Some(at) = wait.next_at_ms {
                    outln!("  Due: {}", super::daemon::provider_timestamp(at));
                }
                if let Some(action) = &wait.owner_action {
                    outln!("  Owner action: {action}");
                }
            }
            if let Some(instructions) = &item.instructions {
                outln!("  Run:");
                for line in instructions.lines() {
                    outln!("    {line}");
                }
            }
            if let Some(action) = &item.recommended {
                outln!("  Recommended: {} {}", action.method, action.args);
            } else if item.kind == OwnerInboxKind::Stuck {
                outln!("  No safe recommended action.");
            }
            for action in &item.choices {
                if item.recommended.as_ref() == Some(action) {
                    continue;
                }
                outln!(
                    "  Choice: {} → {} {}",
                    action.choice,
                    action.method,
                    action.args
                );
            }
        }
        if let Some(next) = &response.next {
            outln!("Next: {next}");
        }
    }
    Ok(0)
}

pub(crate) async fn run_var(
    VarArgs { command }: VarArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    match command {
        VarCommand::Set(VarSetArgs {
            key,
            value,
            value_file,
            scope,
            as_json,
            expect_version,
            note,
        }) => {
            let raw_value = match (value, value_file) {
                (Some(value), None) => value,
                (None, Some(path)) => read_var_value_file(&path)?,
                _ => {
                    return Err(Failure::new(
                        2,
                        "provide exactly one of VALUE or --value-file",
                    ));
                }
            };
            let value = if as_json {
                serde_json::from_str(&raw_value)
                    .map_err(|_| Failure::new(2, "--as-json value must be valid JSON"))?
            } else {
                Value::String(raw_value)
            };
            let request = VarSetRequest {
                id: mutation_id(id)?,
                scope,
                key,
                value,
                expect_version,
                note,
            };
            mutate_and_print!(&data_dir, json_output, request)
        }
        VarCommand::List(VarListArgs {
            scope,
            limit,
            cursor,
        }) => {
            let cursor = cursor
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| {
                    Failure::new(2, "--cursor must be the JSON object returned as next")
                })?;
            let request = VarListRequest {
                scope,
                limit,
                cursor,
            };
            read_and_print!(&data_dir, json_output, request)
        }
        VarCommand::Get(VarGetArgs {
            key,
            scope,
            after_version,
            wait,
        }) => {
            if wait.unwrap_or(0) > 0 && after_version.is_none() {
                return Err(Failure::new(2, "--wait needs --after-version"));
            }
            let request = VarGetRequest {
                scope,
                key,
                after_version,
                wait_ms: 0,
            };
            let (response, exit) = wait_for_read(
                &data_dir,
                request,
                wait,
                |request, ms| request.wait_ms = ms,
                |response| after_version.is_none_or(|baseline| response.version != baseline),
                || Failure::new(5, "variable wait timed out before a read completed"),
            )
            .await?;
            render::reply(response, json_output, "var.get response is invalid")?;
            Ok(exit)
        }
    }
}

pub(crate) async fn run_who(
    WhoArgs { project, history }: WhoArgs,
    data_dir: PathBuf,
    json_output: bool,
) -> Result<u8, Failure> {
    let request = WhoRequest {
        project,
        history: Some(history),
    };
    read_and_print!(&data_dir, json_output, request)
}

pub(crate) async fn run_identity(data_dir: PathBuf, json_output: bool) -> Result<u8, Failure> {
    let request = IdentityRequest {};
    request.validate().map_err(Failure::for_read)?;
    let response: IdentityResponse =
        crate::cli::support::call_typed(&data_dir, "api.identity", &request)
            .await
            .map_err(Failure::for_read)?;
    render::reply(response, json_output, "api.identity response is invalid")?;
    Ok(0)
}

pub(crate) async fn run_claim(
    ClaimArgs { command }: ClaimArgs,
    data_dir: PathBuf,
    json_output: bool,
    id: Option<String>,
) -> Result<u8, Failure> {
    let data_dir = data_dir.as_path();
    match command {
        ClaimCommand::Set(ClaimSetArgs {
            glob,
            agent:
                OptionalAgent {
                    agent: agent_positional,
                    legacy_agent,
                },
            note,
            ttl_secs,
        }) => {
            let agent = resolve_agent_target(agent_positional, legacy_agent)?;
            let request = ClaimSetRequest {
                id: mutation_id(id)?,
                agent,
                glob,
                note,
                ttl_secs,
            };
            mutate_and_print!(data_dir, json_output, request)
        }
        ClaimCommand::List(ClaimListArgs {
            project,
            agent:
                OptionalAgent {
                    agent: agent_positional,
                    legacy_agent,
                },
        }) => {
            let agent = resolve_agent_target(agent_positional, legacy_agent)?;
            let request = ClaimListRequest { project, agent };
            read_and_print!(data_dir, json_output, request)
        }
        ClaimCommand::Release(ClaimReleaseArgs {
            glob,
            agent:
                OptionalAgent {
                    agent: agent_positional,
                    legacy_agent,
                },
        }) => {
            let agent = resolve_agent_target(agent_positional, legacy_agent)?;
            let request = ClaimReleaseRequest {
                id: mutation_id(id)?,
                agent,
                glob,
            };
            mutate_and_print!(data_dir, json_output, request)
        }
    }
}

pub(crate) fn read_var_value_file(path: &Path) -> Result<String, Failure> {
    let file = File::open(path).map_err(|_| Failure::new(2, "value file could not be read"))?;
    let mut bounded = file.take(MAX_VAR_VALUE_BYTES as u64 + 1);
    let mut bytes = Vec::new();
    let byte_count = bounded
        .read_to_end(&mut bytes)
        .map_err(|_| Failure::new(2, "value file could not be read"))?;
    if byte_count > MAX_VAR_VALUE_BYTES {
        return Err(Failure::new(
            2,
            format!("value file exceeds the {MAX_VAR_VALUE_BYTES} byte limit"),
        ));
    }
    String::from_utf8(bytes).map_err(|_| Failure::new(2, "value file must be UTF-8"))
}
