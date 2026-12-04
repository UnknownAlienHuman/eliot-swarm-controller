use super::Router;
use crate::{automation::schedule, common::now_ms, logging};
use eliot_core::api::{
    MailMode, MailSendRequest, TaskCreateRequest, TriggerAction, TriggerCheckpointView,
    TriggerDefinition, TriggerFiringView, TriggerOnEvent,
};
use eliot_core::{Error, ErrorCode, Event, Result};
use eliot_store::{TriggerAdmission, TriggerSettlement};

// Five-field cron has minute slots. Limit a delayed wake to the current
// scheduling window and never claim a slot that passed before worker startup.
const CRON_WINDOW_MS: i64 = 60_000;
const EVENT_PAGE: usize = 128;

impl Router {
    pub(crate) async fn reconcile_triggers(&self, started_at: i64) -> Result<()> {
        if !self.rule_firings_open() {
            return Ok(());
        }
        let snapshot = self.inner.store.lock().await.triggers_definition()?;
        let Some(definition) = snapshot.definition else {
            return Ok(());
        };
        for checkpoint in snapshot.checkpoints {
            if !self.rule_firings_open() {
                break;
            }
            if checkpoint.disabled_reason.is_some() {
                continue;
            }
            let trigger = definition.triggers.iter().find(|trigger| {
                trigger.id == checkpoint.trigger_id
                    && trigger.enabled
                    && checkpoint.revision == snapshot.triggers_rev
            });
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
            let Some(slot) = schedule::next_after(&schedule, 0, after)?.filter(|slot| *slot <= now)
            else {
                return Ok(());
            };
            self.inner
                .store
                .lock()
                .await
                .select_trigger_slot(checkpoint, slot, false, true)
        } else if let Some(subscription) = &trigger.on_event {
            let mut store = self.inner.store.lock().await;
            let bounds = store.event_bounds()?;
            if !(bounds.pruned_through..=bounds.hi).contains(&checkpoint.cursor) {
                return store.hold_trigger_event_gap(checkpoint, now_ms());
            }
            if checkpoint.cursor == bounds.hi {
                return Ok(());
            }
            let events = store.read_events(checkpoint.cursor, EVENT_PAGE, Some(bounds.hi))?;
            if let Some(event) = events
                .iter()
                .find(|event| event_matches(subscription, event))
            {
                store.select_trigger_slot(checkpoint, event.seq, true, true)
            } else if let Some(last) = events.last() {
                store.select_trigger_slot(checkpoint, last.seq, true, false)
            } else {
                return store.hold_trigger_event_gap(checkpoint, now_ms());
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
            Err(error) if error.code == ErrorCode::HistoryGap => self
                .inner
                .store
                .lock()
                .await
                .hold_trigger_event_gap(checkpoint, now_ms()),
            Err(error) => Err(error),
        }
    }

    async fn dispatch_trigger(&self, trigger_id: &str, firing: &TriggerFiringView) -> Result<()> {
        let trigger = TriggerAdmission { trigger_id, firing };
        let action = self
            .inner
            .store
            .lock()
            .await
            .trigger_action_at(trigger_id, firing.revision);
        let outcome = match action {
            Ok(action) => self.admit_trigger(trigger, action).await,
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
                ErrorCode::Busy | ErrorCode::Capacity | ErrorCode::MailboxFull => return Ok(()),
                // Retry through the same admission with the same id. Admission
                // reads its committed receipt before attempting a fresh write.
                _ => return Err(error),
            },
        };
        self.inner
            .store
            .lock()
            .await
            .settle_trigger(trigger_id, firing, settlement, now_ms())
    }

    async fn admit_trigger(
        &self,
        trigger: TriggerAdmission<'_>,
        action: TriggerAction,
    ) -> Result<bool> {
        let policy = self.secret_policy_snapshot();
        match action {
            TriggerAction::Task { definition } => {
                let request = TaskCreateRequest {
                    id: trigger.firing.id.clone(),
                    definition: *definition,
                };
                let scope = self.task_scope_admission(&request.definition).await;
                let mut store = self.inner.store.lock().await;
                if !self.rule_firings_open() {
                    return Err(Error::new(ErrorCode::Busy, "trigger admissions are paused"));
                }
                self.flush_task_controls(&mut store)?;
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
                    let mut store = self.inner.store.lock().await;
                    if !self.rule_firings_open() {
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
