use super::Router;
use crate::rpc_latency::StoreChecks as _;
use crate::{automation::schedule, common::now_ms, logging};
use eliot_core::api::{
    MailMode, MailSendRequest, TaskCreateRequest, TriggerAction, TriggerCheckpointView,
    TriggerDefinition, TriggerFiringView, TriggerOnEvent,
};
use eliot_core::{Error, ErrorCode, Event, Result};
use eliot_plugin::sync::LockExt;
use eliot_store::{CompactionGap, TriggerAdmission, TriggerSettlement, TriggerSlotSource};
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
    Advance(i64, TriggerSlotSource, bool),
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
            .read(|snapshot| snapshot.triggers_definition())?;
        let Some(definition) = snapshot.definition else {
            return Ok(());
        };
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
        let Some(trigger) = trigger else {
            return Ok(());
        };
        let selected = if let Some(cron) = &trigger.cron {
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
                .select_trigger_slot(checkpoint, slot, TriggerSlotSource::Cron, true)
                .await
        } else if let Some(subscription) = &trigger.on_event {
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
                if events.is_empty() {
                    // A fully compacted tail is proven-removed duplicates, not lost
                    // history: wait for new events without holding the revision,
                    // unless the tail holds this subscription's firing.
                    match store.event_compaction_gap(
                        checkpoint.cursor,
                        bounds.hi,
                        &subscription.kind,
                        subscription.filter.is_empty(),
                    )? {
                        CompactionGap::Skip => Ok(EventSlot::Wait),
                        CompactionGap::FireAt(seq) => Ok(EventSlot::Advance(
                            seq,
                            TriggerSlotSource::CompactedEvent,
                            true,
                        )),
                        CompactionGap::Hold => Ok(EventSlot::Gap),
                    }
                } else {
                    let mut through = checkpoint.cursor;
                    let mut matched = false;
                    let mut tombstone_fire = None;
                    for event in &events {
                        if through.checked_add(1) != Some(event.seq) {
                            // Skip a proven compaction hole no tombstone can match;
                            // a kind-matching tombstone fires, and any unproven gap
                            // (or a filter needing the removed data) still holds.
                            let Some(gap_end) = event.seq.checked_sub(1) else {
                                break;
                            };
                            match store.event_compaction_gap(
                                through,
                                gap_end,
                                &subscription.kind,
                                subscription.filter.is_empty(),
                            )? {
                                CompactionGap::Skip => {}
                                CompactionGap::FireAt(seq) => {
                                    through = seq;
                                    matched = true;
                                    tombstone_fire = Some(seq);
                                    break;
                                }
                                CompactionGap::Hold => break,
                            }
                        }
                        through = event.seq;
                        if event_matches(subscription, event) {
                            matched = true;
                            break;
                        }
                    }
                    if through == checkpoint.cursor {
                        return Ok(EventSlot::Gap);
                    }
                    Ok(match tombstone_fire {
                        // The compacted row is gone, so no presence proof can pass
                        // for it, but the firing keeps the event's admission ID.
                        Some(seq) => {
                            EventSlot::Advance(seq, TriggerSlotSource::CompactedEvent, true)
                        }
                        None => EventSlot::Advance(through, TriggerSlotSource::Event, matched),
                    })
                }
            })?;
            match slot {
                EventSlot::Wait => return Ok(()),
                EventSlot::Gap => return self.inner.store.hold_trigger_event_gap(checkpoint).await,
                EventSlot::Advance(cursor, source, matched) => {
                    self.inner
                        .store
                        .select_trigger_slot(checkpoint, cursor, source, matched)
                        .await
                }
            }
        } else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "accepted trigger has no schedule or event filter",
            ));
        };
        match selected {
            Ok(Some(firing)) => self.dispatch_trigger(&checkpoint.trigger_id, &firing).await,
            Ok(None) => Ok(()),
            Err(error) if error.code == ErrorCode::HistoryGap => {
                self.inner.store.hold_trigger_event_gap(checkpoint).await
            }
            Err(error) => Err(error),
        }
    }

    async fn dispatch_trigger(&self, trigger_id: &str, firing: &TriggerFiringView) -> Result<()> {
        let trigger = TriggerAdmission { trigger_id, firing };
        let definition = {
            let mut store = self.inner.store.admission().await;
            if !store.trigger_firing_needs_dispatch(trigger)? {
                return Ok(());
            }
            store.trigger_definition_at(trigger_id, firing.revision)
        };
        let outcome = match definition {
            Ok(definition) => self.admit_trigger(trigger, definition).await,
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
            .settle_trigger(trigger_id, firing, settlement)
            .await
    }

    async fn admit_trigger(
        &self,
        trigger: TriggerAdmission<'_>,
        definition: TriggerDefinition,
    ) -> Result<bool> {
        let policy = self.secret_policy_snapshot();
        match definition.action {
            TriggerAction::Task { definition: task } => {
                if let Some(folder) = &definition.folder {
                    return self.admit_folder_trigger(trigger, folder, *task).await;
                }
                let request = TaskCreateRequest {
                    id: trigger.firing.id.clone(),
                    definition: *task,
                };
                let scope = self.task_scope_admission(&request.definition).await;
                let (mut store, _admission) = self.lock_after_task_controls(false).await?;
                if !self.background_admission_open() {
                    return Err(Error::new(ErrorCode::Busy, "trigger admissions are paused"));
                }
                let scope = Self::bind_task_scope(&store, &request.definition, scope);
                let change =
                    store.create_task_from_trigger(trigger, &request, scope, &policy, now_ms())?;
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
                    let change = store.mail_send_from_trigger(
                        trigger,
                        &request,
                        self.inner.mail.limits(),
                        now_ms(),
                    )?;
                    self.publish_locked(&change.events);
                    change
                };
                let fresh = change.outcome == eliot_store::MailSendOutcome::Fresh;
                self.mail_send_finish(&request, change).await?;
                Ok(fresh)
            }
        }
    }
}

fn event_matches(subscription: &TriggerOnEvent, event: &Event) -> bool {
    if event.kind != subscription.kind {
        return false;
    }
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
