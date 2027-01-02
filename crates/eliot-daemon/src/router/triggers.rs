use super::Router;
use crate::{automation::schedule, common::now_ms, logging};
use eliot_core::api::{
    MailMode, MailSendRequest, REPAIR_TRIGGER, TaskCreateRequest, TriggerAction,
    TriggerCheckpointView, TriggerDefinition, TriggerFiringView, TriggerOnEvent,
};
use eliot_core::{Error, ErrorCode, Event, Result};
use eliot_plugin::sync::LockExt;
use eliot_store::{TriggerAdmission, TriggerSettlement, TriggerSlotSource};
use std::time::Duration;
use tokio::sync::watch;

// Five-field cron has minute slots. Limit a delayed wake to the current
// scheduling window and never claim a slot that passed before worker startup.
const CRON_WINDOW_MS: i64 = 60_000;
const EVENT_PAGE: usize = 128;
const TRIGGER_RECONCILE_INTERVAL: Duration = Duration::from_secs(2);

enum EventSlot {
    Wait,
    Gap,
    Advance(i64, usize),
}

pub(crate) async fn run_trigger_scheduler(
    router: Router,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut reconcile = tokio::time::interval(TRIGGER_RECONCILE_INTERVAL);
    reconcile.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let started_at = now_ms();
    router.note_worker_task_running("trigger_scheduler");
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            _ = reconcile.tick() => {
                if let Err(error) = router.reconcile_triggers(started_at).await {
                    logging::record(
                        &router.secret_policy_snapshot(),
                        "daemon.triggers_unavailable",
                        &[],
                        Some(&error),
                    );
                }
            }
        }
    }
}

impl Router {
    pub(crate) async fn reconcile_triggers(&self, started_at: i64) -> Result<()> {
        if !self.background_admission_open() {
            return Ok(());
        }
        let snapshot = self
            .inner
            .store
            .read(|snapshot| snapshot.scheduler_triggers())?;
        let definition = snapshot.definition.unwrap_or_default();
        let folder_keys = definition
            .triggers
            .iter()
            .filter(|trigger| trigger.enabled)
            .filter_map(|trigger| trigger.folder.as_ref().map(|folder| folder.key.as_str()))
            .collect();
        self.inner
            .assignment_observations
            .lock_recover()
            .retain_queues(&folder_keys);
        for checkpoint in snapshot.checkpoints {
            if !self.background_admission_open() {
                break;
            }
            if checkpoint.disabled_reason.is_some() {
                continue;
            }
            let trigger = definition
                .triggers
                .iter()
                .find(|trigger| trigger.id == checkpoint.trigger_id && trigger.enabled);
            if let Err(error) = self
                .reconcile_trigger(&checkpoint, trigger, started_at)
                .await
            {
                logging::record(
                    &self.secret_policy_snapshot(),
                    "daemon.trigger_reconcile_failed",
                    &[("trigger", &checkpoint.trigger_id)],
                    Some(&error),
                );
            }
        }
        Ok(())
    }

    async fn reconcile_trigger(
        &self,
        checkpoint: &TriggerCheckpointView,
        trigger: Option<&TriggerDefinition>,
        started_at: i64,
    ) -> Result<()> {
        if let Some(firing) = &checkpoint.pending {
            return self.dispatch_trigger(&checkpoint.trigger_id, firing).await;
        }
        let repair = checkpoint.trigger_id == REPAIR_TRIGGER;
        if trigger.is_none() && !repair {
            return Ok(());
        }
        let selected = if let Some(cron) = trigger.and_then(|t| t.cron.as_ref()) {
            let schedule = schedule::parse_cron(&cron.expression, &cron.timezone)?;
            let now = now_ms();
            let after = checkpoint
                .cursor
                .max(started_at)
                .max(now.saturating_sub(CRON_WINDOW_MS));
            let Some(slot) = schedule::next_after(&schedule, after)?.filter(|slot| *slot <= now)
            else {
                return Ok(());
            };
            self.inner
                .store
                .write(|s, _| s.select_trigger_slot(checkpoint, slot, TriggerSlotSource::Cron, 1))
        } else {
            let subscription = trigger.and_then(|t| t.on_event.as_ref());
            // The write rechecks the replay floor, firing and checkpoint CAS.
            // Event decoding, filter matching and gap scans use one snapshot.
            let slot = self.inner.store.read(|store| {
                let bounds = store.event_bounds()?;
                if !(bounds.pruned_through..=bounds.hi).contains(&checkpoint.cursor) {
                    return Ok(EventSlot::Gap);
                }
                if checkpoint.cursor == bounds.hi {
                    return Ok(EventSlot::Wait);
                }
                let events = store.read_events(checkpoint.cursor, EVENT_PAGE, Some(bounds.hi))?;
                // Only advance through contiguous history. A missing first
                // event (including an empty tail below the head) holds the trigger.
                let mut through = checkpoint.cursor;
                for event in &events {
                    if through.checked_add(1) != Some(event.seq) {
                        break;
                    }
                    through = event.seq;
                    let matches = if repair {
                        usize::from(repair_event(event))
                    } else {
                        subscription.map_or(0, |s| event_matches(s, event))
                    };
                    if matches > 0 {
                        return Ok(EventSlot::Advance(through, matches));
                    }
                }
                if through == checkpoint.cursor {
                    Ok(EventSlot::Gap)
                } else {
                    Ok(EventSlot::Advance(through, 0))
                }
            })?;
            match slot {
                EventSlot::Wait => return Ok(()),
                EventSlot::Gap => {
                    return self
                        .inner
                        .store
                        .write(|s, now| s.hold_trigger_event_gap(checkpoint, now));
                }
                EventSlot::Advance(cursor, matched) => self.inner.store.write(|s, _| {
                    s.select_trigger_slot(checkpoint, cursor, TriggerSlotSource::Event, matched)
                }),
            }
        };
        match selected {
            Ok(Some(firing)) => self.dispatch_trigger(&checkpoint.trigger_id, &firing).await,
            Ok(None) => Ok(()),
            Err(error) if error.code == ErrorCode::HistoryGap => self
                .inner
                .store
                .write(|s, now| s.hold_trigger_event_gap(checkpoint, now)),
            Err(error) => Err(error),
        }
    }

    async fn dispatch_trigger(&self, trigger_id: &str, firing: &TriggerFiringView) -> Result<()> {
        let trigger = TriggerAdmission { trigger_id, firing };
        {
            let mut store = self.inner.store.admission().await;
            if !store.write(|s, _| s.trigger_firing_needs_dispatch(trigger))? {
                return Ok(());
            }
        }
        let action = self.inner.store.read(|store| {
            if trigger_id == REPAIR_TRIGGER {
                return Ok(store
                    .repair_task(firing.cursor, &self.secret_policy_snapshot())?
                    .map(|definition| {
                        (
                            TriggerAction::Task {
                                definition: Box::new(definition),
                            },
                            None,
                        )
                    }));
            }
            let definition = store.trigger_definition_at(trigger_id, firing.revision)?;
            Ok(Some((definition.action, definition.folder)))
        });
        let outcome = match action {
            Ok(Some((action, folder))) => {
                self.admit_trigger(trigger, action, folder.as_ref()).await
            }
            Ok(None) => Ok(false),
            Err(error) if error.code == ErrorCode::SourceIntegrity => Err(Error::new(
                ErrorCode::HistoryGap,
                "pending trigger definition is missing or unreadable",
            )),
            Err(error) => Err(error),
        };
        let settlement = match outcome {
            Ok(true) => return Ok(()),
            Ok(false) => TriggerSettlement::Accepted,
            Err(error) => match error.code {
                ErrorCode::StaleRevision => TriggerSettlement::Superseded,
                ErrorCode::HistoryGap => TriggerSettlement::SourceGap,
                ErrorCode::AgentMissing
                | ErrorCode::BadState
                | ErrorCode::IdConflict
                | ErrorCode::Invalid
                | ErrorCode::NotAllowed
                | ErrorCode::NotFound
                | ErrorCode::SecretInPayload
                | ErrorCode::Unsupported => TriggerSettlement::Refused(error.code),
                ErrorCode::Busy
                | ErrorCode::Capacity
                | ErrorCode::MailboxFull
                | ErrorCode::BriefSettling => return Ok(()),
                // Leave the firing pending. The next pass reads back its
                // admission id before deciding whether to dispatch.
                _ => return Err(error),
            },
        };
        self.inner
            .store
            .write(|s, now| s.settle_trigger(trigger_id, firing, settlement, now))
    }

    async fn admit_trigger(
        &self,
        trigger: TriggerAdmission<'_>,
        action: TriggerAction,
        folder: Option<&eliot_core::api::TriggerFolderSource>,
    ) -> Result<bool> {
        let policy = self.secret_policy_snapshot();
        match action {
            TriggerAction::Task { definition: task } => {
                if let Some(folder) = folder {
                    return self.admit_folder_trigger(trigger, folder, *task).await;
                }
                let request = TaskCreateRequest {
                    id: trigger.firing.id.clone(),
                    definition: *task,
                };
                let scope = self.task_scope_admission(&request.definition).await;
                let mut store = self.inner.store.control_admission().await;
                if !self.background_admission_open() {
                    return Err(Error::new(ErrorCode::Busy, "trigger admissions are paused"));
                }
                let scope = Self::bind_task_scope(store.read()?, &request.definition, scope);
                let change = store.write(|s, now| {
                    s.create_task_from_trigger(trigger, &request, scope, &policy, now)
                })?;
                self.publish_locked(&change.events);
                Ok(!change.events.is_empty())
            }
            TriggerAction::Message { to, text } => {
                let request = MailSendRequest {
                    id: trigger.firing.id.clone(),
                    to: vec![to],
                    text,
                    mode: MailMode::Queue,
                    wake: true,
                    thread: None,
                    reply_to_delivery: None,
                };
                crate::config::require_definition_safe(&request, &policy)?;
                let change = {
                    let mut store = self.inner.store.admission().await;
                    if !self.background_admission_open() {
                        return Err(Error::new(ErrorCode::Busy, "trigger admissions are paused"));
                    }
                    let change = store.write(|s, now| {
                        s.mail_send_from_trigger(trigger, &request, self.inner.mail.limits(), now)
                    })?;
                    self.publish_locked(&change.events);
                    change
                };
                let fresh = !change.events.is_empty();
                self.mail_send_finish(&request, change).await?;
                Ok(fresh)
            }
        }
    }
}

fn repair_event(event: &Event) -> bool {
    event.source == "daemon"
        && match event.kind.as_str() {
            "task.claim_blocked" => event.data["reason"] == "definition",
            "task.stop" => {
                event.data["role"] != "manager"
                    && matches!(
                        event.data["reason"].as_str(),
                        Some("blocked:cant" | "blocked:input")
                    )
            }
            "task.route_wait"
            | "task.launch_failed"
            | "task.result_rejected"
            | "task.check_infra"
            | "task.publication_blocked"
            | "task.analyst_failed"
            | "task.repair_needed" => true,
            "task.cyber_policy_refused" => event.data["final"] == true,
            _ => false,
        }
}

fn event_matches(subscription: &TriggerOnEvent, event: &Event) -> usize {
    // Commit and edit subscriptions use the original event's slot, not another Store event.
    if subscription.kind == "git.committed"
        && event.kind == "git.changed"
        && let Some(commits) = event.data["new_commits"].as_array()
    {
        let mut change = event.clone();
        change.kind.clone_from(&subscription.kind);
        change.data = serde_json::json!({"workspace":event.data["workspace"]});
        return commits
            .iter()
            .filter(|oid| {
                change.data["oid"] = (*oid).clone();
                matches_filter(subscription, &change)
            })
            .count();
    }
    if subscription.kind == "file.changed"
        && let Some((workspace, mut paths)) = event.edited_paths()
    {
        let mut change = event.clone();
        change.source = "git".into();
        return usize::from(paths.any(|path| {
            change.data =
                serde_json::json!({"workspace":workspace,"path":path,"cause_seq":event.seq});
            matches_filter(subscription, &change)
        }));
    }
    usize::from(event.kind == subscription.kind && matches_filter(subscription, event))
}

fn matches_filter(subscription: &TriggerOnEvent, event: &Event) -> bool {
    if subscription.filter.is_empty() {
        return true;
    }
    let Ok(event) = serde_json::to_value(event) else {
        return false;
    };
    subscription.filter.iter().all(|(path, expected)| {
        path.split('.')
            .try_fold(&event, |value, name| value.get(name))
            == Some(expected)
    })
}
