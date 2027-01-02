//! Persist frozen reports and settle their existing mail/notice deliveries.

use super::super::Principal;
use super::{AttentionReport, FrozenReport, ReportPhase, Router};
use crate::common::OrJsonError;
use eliot_core::ErrorCode;
use eliot_core::api::{
    ATTENTION_TOPIC, AttentionEventBinding, EmitDefinitionArgs, MailMode, MailSendRequest,
    UserEventCommand,
};
use eliot_core::{AgentState, CommandState, Error, Result};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::timeout;

const REPORT_SETTLEMENT_TIMEOUT: Duration = Duration::from_secs(15);

impl Router {
    pub(crate) async fn report_daemon_attention(&self, message: String) -> Result<()> {
        let id = ulid::Ulid::generate().to_string();
        self.report_daemon_attention_with_id(&id, message).await
    }

    pub(crate) async fn report_daemon_attention_with_id(
        &self,
        id: &str,
        message: String,
    ) -> Result<()> {
        let message = self.secret_policy_snapshot().redact_text(&message);
        Box::pin(self.submit(
            &json!({"id": id, "verb": "notify", "args": {
                "title": "Daemon attention",
                "message": message,
            }}),
            &Principal::Owner,
            "daemon.attention",
        ))
        .await?;
        wait_for_applied(self, id).await
    }
}

pub(super) async fn persist_report_event(router: &Router, delivery: &FrozenReport) -> Result<()> {
    let report = &delivery.report;
    let phase = match report.phase {
        ReportPhase::Incident => "incident",
        ReportPhase::Recovery => "recovery",
    };
    if router
        .inner
        .store
        .read(|snapshot| snapshot.attention_report_event(&report.incident_id, phase))?
        .is_some()
    {
        return Ok(());
    }
    let args = report_args(report)?;
    let already_admitted = {
        let store = router.inner.store.readers().snapshot()?;
        store.get_command(&delivery.emit_command_id)?.is_some()
    };
    if !already_admitted {
        router
            .submit_attention_event(
                &json!({"id": delivery.emit_command_id.clone(), "verb": "attention.emit", "args": args}),
            )
            .await?;
    }
    match wait_for_applied(router, &delivery.emit_command_id).await {
        Ok(()) => Ok(()),
        Err(_)
            if router
                .inner
                .store
                .read(|snapshot| snapshot.attention_report_event(&report.incident_id, phase))?
                .is_some() =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

pub(super) enum NoticeDelivery {
    Settled,
    Skipped,
}

pub(super) async fn persist_and_notify(
    router: &Router,
    delivery: &FrozenReport,
) -> Result<NoticeDelivery> {
    persist_report_event(router, delivery).await?;
    if delivery.report.reason == "children_unattended" {
        return send_child_notice(
            router,
            &delivery.report,
            &delivery.supervisor_mail_id,
            &delivery.owner_notify_id,
        )
        .await;
    }
    if matches!(
        delivery.report.reason.as_str(),
        "no_progress" | "no_code_progress"
    ) {
        return Ok(NoticeDelivery::Settled);
    }
    send_notice(
        router,
        &delivery.report,
        &delivery.supervisor_mail_id,
        &delivery.owner_notify_id,
    )
    .await?;
    Ok(NoticeDelivery::Settled)
}
/// Persist one frozen loss-evidence delivery. The deterministic mutation ids
/// replay the retained emit when this loss was already reported (a retained
/// command binding skips submission entirely), and per-thread presence skips
/// mail that is already delivered, so a crash between the emit commit and
/// notice delivery — or a restart re-report — cannot duplicate the incident.
pub(super) async fn persist_loss_delivery(
    router: &Router,
    delivery: &FrozenReport,
    resume_enabled: bool,
) -> Result<()> {
    let report = &delivery.report;
    let args = report_args(report)?;
    let already_admitted = {
        let store = router.inner.store.readers().snapshot()?;
        store.get_command(&delivery.emit_command_id)?.is_some()
    };
    if !already_admitted
        && let Err(error) = router
            .submit_attention_event(
                &json!({"id": delivery.emit_command_id.clone(), "verb": "attention.emit", "args": args}),
            )
            .await
        // A retained binding without a command row is this incident's own
        // emit (deterministic ids collide only with themselves): continue
        // to settlement instead of duplicating it.
        && (error.code != ErrorCode::IdConflict || !is_own_loss_emit(router, delivery).await?)
    {
        return Err(error);
    }
    wait_for_applied(router, &delivery.emit_command_id).await?;
    if !resume_enabled {
        return Ok(());
    }
    // Resume admission can keep failing while the account is full. Settle the
    // notice first so the existing delivery retry can focus on Resume.
    send_loss_notice(router, delivery).await?;
    if let Some(event_seq) = report.trigger_event_seq {
        router
            .resume_after_process_loss(
                &report.agent_id,
                report.generation,
                event_seq,
                &report.incident_id,
            )
            .await?;
        let command_id = {
            let store = router.inner.store.readers().snapshot()?;
            store
                .attention_step_event(&report.incident_id, "resume_after_process_loss")?
                .and_then(|event| event.data["command_id"].as_str().map(str::to_owned))
        };
        if let Some(command_id) = command_id {
            let _ = wait_for_applied(router, &command_id).await;
        }
    }
    Ok(())
}

/// Whether the retained command under this loss delivery's deterministic emit
/// id is this incident's own attention emit.
async fn is_own_loss_emit(router: &Router, delivery: &FrozenReport) -> Result<bool> {
    let store = router.inner.store.readers().snapshot()?;
    let retained = store.get_command(&delivery.emit_command_id)?;
    let Some(command) = retained else {
        return Ok(false);
    };
    let Ok(UserEventCommand::AttentionEmit(args)) =
        UserEventCommand::decode(&command.verb, command.args)
    else {
        return Ok(false);
    };
    Ok(args.topic == ATTENTION_TOPIC
        && AttentionEventBinding::from_report(&args.data).is_some_and(|binding| {
            binding.incident_id.as_deref() == Some(delivery.report.incident_id.as_str())
        }))
}

fn report_args(report: &AttentionReport) -> Result<Value> {
    let data = serde_json::to_value(report)
        .map_err(|_| Error::new(ErrorCode::Internal, "attention report could not be encoded"))?;
    serde_json::to_value(EmitDefinitionArgs {
        topic: ATTENTION_TOPIC.to_owned(),
        data,
        key: None,
    })
    .or_json_error(
        ErrorCode::Internal,
        "attention event args could not be encoded",
    )
}

async fn wait_for_applied(router: &Router, command_id: &str) -> Result<()> {
    let mut progress = router.progress_receiver();
    timeout(REPORT_SETTLEMENT_TIMEOUT, async {
        loop {
            let command = {
                let store = router.inner.store.readers().snapshot()?;
                store.get_command(command_id)?
            };
            match command.as_ref().map(|command| command.state) {
                Some(CommandState::Applied) => return Ok(()),
                Some(
                    CommandState::Rejected
                    | CommandState::Failed
                    | CommandState::Cancelled
                    | CommandState::Interrupted,
                ) => {
                    // Preserve a classified commit failure (notably
                    // `stale_generation` from the trusted attention commit)
                    // so callers can drop superseded evidence instead of
                    // retrying it.
                    let code = command
                        .as_ref()
                        .and_then(|command| command.outcome.as_ref())
                        .and_then(|outcome| outcome.get("code"))
                        .and_then(Value::as_str);
                    let message = if command
                        .as_ref()
                        .is_some_and(|command| command.state == CommandState::Interrupted)
                    {
                        "attention event commit was interrupted"
                    } else {
                        "attention event did not commit"
                    };
                    let code = match code {
                        Some("stale_generation") => ErrorCode::StaleGeneration,
                        Some("not_found") => ErrorCode::NotFound,
                        Some("invalid") => ErrorCode::Invalid,
                        Some("bad_state") => ErrorCode::BadState,
                        _ => ErrorCode::Unknown,
                    };
                    return Err(Error::new(code, message));
                }
                _ => {}
            }
            progress.changed().await.map_err(|_| {
                Error::new(ErrorCode::Unavailable, "router progress channel closed")
            })?;
        }
    })
    .await
    .map_err(|_| {
        Error::new(
            ErrorCode::Unknown,
            "attention event settlement deadline elapsed",
        )
    })?
}

pub(super) fn attention_thread(incident_id: &str) -> String {
    let prefix: String = incident_id.chars().take(20).collect();
    format!("attention-{prefix}")
}

async fn notice_recipient(router: &Router, candidate: Option<&str>) -> Result<Option<String>> {
    let Some(candidate) = candidate else {
        return Ok(None);
    };
    let store = router.inner.store.readers().snapshot()?;
    Ok(store
        .get_agent(candidate)?
        .filter(|agent| {
            !agent.observe_only
                && matches!(
                    agent.state,
                    AgentState::Idle | AgentState::Busy | AgentState::Waiting
                )
        })
        .map(|agent| agent.id))
}

pub(super) async fn send_notice(
    router: &Router,
    report: &AttentionReport,
    mail_id: &str,
    owner_id: &str,
) -> Result<()> {
    let title = match report.phase {
        ReportPhase::Incident => "Agent attention",
        ReportPhase::Recovery => "Agent attention recovered",
    };
    route_notice(
        router,
        report.parent_agent.as_deref(),
        mail_id,
        owner_id,
        &report.incident_id,
        title,
        attention_summary(report),
    )
    .await
}

async fn send_child_notice(
    router: &Router,
    report: &AttentionReport,
    mail_id: &str,
    owner_id: &str,
) -> Result<NoticeDelivery> {
    let (Some(suspicion_ms), ReportPhase::Incident) = (report.suspicion_window_ms, report.phase)
    else {
        return Ok(NoticeDelivery::Skipped);
    };
    let delivery = 'admission: {
        let mut store = router.inner.store.admission().await;
        let thread = attention_thread(&report.incident_id);
        if store
            .read()?
            .swarm_mail_receipt_matches_thread(mail_id, &thread)?
            || store
                .read()?
                .attention_owner_notice_exists(&report.incident_id)?
        {
            return Ok(NoticeDelivery::Settled);
        }
        let Some(parent) = store.read()?.get_agent(&report.agent_id)? else {
            return Ok(NoticeDelivery::Skipped);
        };
        if parent.generation != report.generation {
            return Ok(NoticeDelivery::Skipped);
        }
        let now = super::now_ms();
        let mut checks = Vec::new();
        for (id, _) in &report.children.children {
            let Some(generation) =
                store
                    .read()?
                    .native_child_generation(&parent.id, parent.generation, id)?
            else {
                continue;
            };
            let Some(child) = store.read()?.get_agent(id)? else {
                continue;
            };
            if let Some(activity) = child.activity
                && activity.needs_attention(now, suspicion_ms)
            {
                let state = if activity.state == eliot_core::NativeChildActivityState::Lost {
                    "observation lost"
                } else {
                    "stalled"
                };
                let turn = child.active_turn.as_deref().filter(|id| {
                    id.bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
                });
                let turn_option = turn.map_or_else(String::new, |id| format!(" --turn-id {id}"));
                checks.push(format!(
                "{id} ({state}). Read `swarm result {id} --generation {generation}{turn_option} --limit 1 --json`."
            ));
            }
        }
        if checks.is_empty() {
            return Ok(NoticeDelivery::Skipped);
        }
        let text = format!(
            "Check {}'s native child turns.\n{}",
            parent.id,
            checks.join("\n")
        );
        if parent.observe_only
            || !matches!(
                parent.state,
                AgentState::Idle | AgentState::Busy | AgentState::Waiting
            )
        {
            break 'admission Err(text);
        }
        let request = MailSendRequest {
            wake: true,
            id: mail_id.to_owned(),
            to: vec![parent.id],
            mode: MailMode::Queue,
            text,
            thread: Some(thread),
            reply_to_delivery: None,
        };
        request.validate()?;
        // Admit under the same guard that proved the recipient and its child turns.
        let change = router.service_mail_locked(&mut store, &request)?;
        Ok((request, change))
    };
    match delivery {
        Ok((request, change)) => {
            router.mail_send_finish(&request, change).await?;
        }
        Err(text) => {
            route_notice(
                router,
                None,
                mail_id,
                owner_id,
                &report.incident_id,
                "Agent attention",
                text,
            )
            .await?;
        }
    }
    Ok(NoticeDelivery::Settled)
}

async fn route_notice(
    router: &Router,
    candidate: Option<&str>,
    mail_id: &str,
    owner_id: &str,
    incident_id: &str,
    title: &str,
    text: String,
) -> Result<()> {
    if let Some(recipient) = notice_recipient(router, candidate).await? {
        let request = MailSendRequest {
            wake: true,
            id: mail_id.to_owned(),
            to: vec![recipient],
            mode: MailMode::Queue,
            text,
            thread: Some(attention_thread(incident_id)),
            reply_to_delivery: None,
        };
        crate::config::require_definition_safe(&request, &router.secret_policy_snapshot())?;
        let change = {
            let mut store = router.inner.store.admission().await;
            router.service_mail_locked(&mut store, &request)?
        };
        router.mail_send_finish(&request, change).await?;
    } else {
        resume_owner_notify(
            router,
            owner_id,
            json!({"title": title, "message": format!("{text} ({incident_id})")}),
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn resume_owner_notify(
    router: &Router,
    original_id: &str,
    args: Value,
) -> Result<()> {
    let id = owner_notice_operation_id(router, original_id).await?;
    let existing = router
        .inner
        .store
        .read(|snapshot| snapshot.get_command(&id))?;
    if let Some(command) = existing {
        if router
            .inner
            .store
            .read(|snapshot| snapshot.owner_notify_committed(&id))?
        {
            return Ok(());
        }
        if command.state == CommandState::Applied {
            if command
                .outcome
                .as_ref()
                .and_then(|outcome| outcome.get("kind"))
                .and_then(Value::as_str)
                == Some("x.user.notify")
            {
                // The event may have aged out; this command outcome was
                // committed atomically with that exact event.
                return Ok(());
            }
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "applied attention notice has no exact committed notify event",
            ));
        }
        // Admission already retained the exact operation. Read it back and
        // wait for its settlement; do not submit it again.
        return wait_for_applied(router, &id).await;
    }
    router
        .submit(
            &json!({"id": id, "verb": "notify", "args": args}),
            &Principal::Owner,
            "daemon.attention",
        )
        .await?;
    wait_for_applied(router, &id).await
}

/// Reuse an admitted notify while it is active. Once its atomic event commit
/// has returned `unknown` and exact command-bound readback finds no notify
/// event, advance to a deterministic retry id derived from the original id.
/// The bounded chain survives daemon replacement without changing general
/// command semantics.
async fn owner_notice_operation_id(router: &Router, original_id: &str) -> Result<String> {
    const MAX_RETRIES: u8 = 3;
    let store = router.inner.store.readers().snapshot()?;
    let mut id = original_id.to_owned();
    for retry in 0..=MAX_RETRIES {
        if store.owner_notify_committed(&id)? {
            return Ok(id);
        }
        let Some(command) = store.get_command(&id)? else {
            return Ok(id);
        };
        if command.principal != "owner" || command.verb != "notify" || command.target.is_some() {
            return Err(Error::new(
                ErrorCode::IdConflict,
                "attention notice id is bound to another command",
            ));
        }
        let commit_failed = command.state == CommandState::Interrupted
            && command
                .outcome
                .as_ref()
                .and_then(|outcome| outcome.get("cause"))
                .and_then(Value::as_str)
                == Some("user_event_commit_failed");
        if !commit_failed {
            if command.state == CommandState::Applied {
                if command
                    .outcome
                    .as_ref()
                    .and_then(|outcome| outcome.get("kind"))
                    .and_then(Value::as_str)
                    == Some("x.user.notify")
                {
                    return Ok(id);
                }
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "applied attention notice has no exact notify receipt",
                ));
            }
            // Accepted, queued, dispatched, and other unresolved commands
            // stay bound to the original id and settle by readback.
            return Ok(id);
        }
        if retry == MAX_RETRIES {
            return Err(Error::new(
                ErrorCode::Unknown,
                "attention owner notice retry limit reached without a committed event",
            ));
        }
        id = super::incidents::attention_ulid(
            original_id,
            "owner-notice",
            &format!("retry-{}", retry + 1),
            command.updated_at,
        );
    }
    unreachable!("bounded owner notice retry loop returns or fails")
}

/// A retained loss has a single manager or Owner notice, even on retries.
async fn loss_notice_exists(router: &Router, delivery: &FrozenReport) -> Result<bool> {
    let report = &delivery.report;
    let store = router.inner.store.readers().snapshot()?;
    let thread = attention_thread(&report.incident_id);
    Ok(store.attention_owner_notice_exists(&report.incident_id)?
        || store.swarm_mail_receipt_matches_thread(&delivery.supervisor_mail_id, &thread)?
        || report.parent_agent.as_deref().map_or(Ok(false), |parent| {
            store.swarm_mail_thread_exists(&thread, parent)
        })?)
}

async fn send_loss_notice(router: &Router, delivery: &FrozenReport) -> Result<()> {
    if loss_notice_exists(router, delivery).await? {
        return Ok(());
    }
    let report = &delivery.report;
    match send_notice(
        router,
        report,
        &delivery.supervisor_mail_id,
        &delivery.owner_notify_id,
    )
    .await
    {
        Err(error)
            if error.code == ErrorCode::IdConflict
                && loss_notice_exists(router, delivery).await? =>
        {
            Ok(())
        }
        Err(error)
            if error.code == ErrorCode::IdExpired
                && !loss_notice_exists(router, delivery).await? =>
        {
            // The old id was refused without dispatch after the retry window.
            let id = ulid::Ulid::generate().to_string();
            send_notice(router, report, &id, &id).await
        }
        result => result,
    }
}

fn attention_summary(report: &AttentionReport) -> String {
    let agent = &report.agent_id;
    let fact = if report.phase == ReportPhase::Recovery {
        match (report.agent_state.as_str(), report.reason.as_str()) {
            ("stopped", _) => format!("{agent} stopped and its alert cleared."),
            (_, "no_code_progress") => format!("{agent}'s code-progress alert cleared."),
            (_, "no_progress") => format!("{agent}'s model-progress alert cleared."),
            _ => format!("{agent}'s observation source recovered."),
        }
    } else {
        let age = match report.reason.as_str() {
            "no_code_progress" => report
                .code_progress_at
                .and_then(|at| report.observed_at.checked_sub(at)),
            _ => report.progress_age_ms,
        };
        let elapsed = age
            .filter(|age| *age >= 0)
            .map(|age| format!(" for {} s", age / 1000))
            .unwrap_or_default();
        match report.reason.as_str() {
            "no_code_progress" => format!("{agent} has made no code changes{elapsed}."),
            "no_progress" => format!("{agent} has shown no model progress{elapsed}."),
            _ if report.agent_state == "lost" => format!("{agent} lost its native session."),
            _ => format!("{agent} has an unhealthy observation source."),
        }
    };
    let fact = if report.phase == ReportPhase::Incident
        && matches!(report.reason.as_str(), "no_progress" | "no_code_progress")
    {
        let basis = match (
            report.threshold_fallback,
            report.threshold_history_count,
            report.normal_quiet_gap_p90_ms,
        ) {
            (Some(true), Some(count), _) => format!(
                "No p90 yet ({count}/20 valid turns); effective baseline {} s from configured {} s.",
                report.threshold_baseline_ms.unwrap_or_default() / 1_000,
                report.threshold_configured_ms.unwrap_or_default() / 1_000,
            ),
            (Some(false), Some(count), Some(p90_ms)) => format!(
                "Normal p90 {} s from {count} successful turns; effective threshold {} s.",
                p90_ms / 1_000,
                report.suspicion_window_ms.unwrap_or_default() / 1_000,
            ),
            _ => String::new(),
        };
        if basis.is_empty() {
            fact
        } else {
            format!("{fact} {basis}")
        }
    } else {
        fact
    };
    format!("{fact} Can you check it with `swarm show {agent} --json`?")
}
