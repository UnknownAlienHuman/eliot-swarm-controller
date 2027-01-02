use super::{Bus, StoreHandle};
use crate::common::OrJsonError;
use eliot_core::ErrorCode;
use eliot_core::{
    Error as CoreError, Result as CoreResult, SecretPolicy, SourceHandoff, SourceHealthUpdate,
};
use eliot_store::{Change, Store};
use serde_json::Value;
use tokio::time::{Instant, timeout_at};

#[derive(Clone, Copy)]
pub(super) struct SourceBinding<'a> {
    pub agent_id: &'a str,
    pub generation: i64,
}

impl SourceBinding<'_> {
    fn validate(self, agent: &str, generation: i64) -> CoreResult<()> {
        if agent != self.agent_id {
            return Err(CoreError::new(
                ErrorCode::NotAllowed,
                "source callback Agent does not match this plugin connection",
            ));
        }
        if generation != self.generation {
            return Err(CoreError::new(
                ErrorCode::StaleGeneration,
                "source callback generation does not match this plugin connection",
            ));
        }
        Ok(())
    }
}

pub(super) async fn record_source_handoff(
    store: &StoreHandle,
    bus: &Bus,
    params: Value,
    binding: SourceBinding<'_>,
    secrets: &[String],
    until: Instant,
) -> CoreResult<Value> {
    let mut handoff: SourceHandoff = serde_json::from_value(params)
        .map_err(|_| CoreError::new(ErrorCode::Invalid, "source.handoff params are malformed"))?;
    binding.validate(&handoff.agent_id, handoff.generation)?;
    handoff.prepare(&SecretPolicy::new(secrets))?;
    write_change(store, bus, until, "source.handoff", secrets, |s, now| {
        s.record_source_handoff(handoff, now)
    })
    .await
}

pub(super) async fn record_source_health(
    store: &StoreHandle,
    bus: &Bus,
    params: Value,
    binding: SourceBinding<'_>,
    secrets: &[String],
    until: Instant,
) -> CoreResult<Value> {
    let update: SourceHealthUpdate = serde_json::from_value(params)
        .map_err(|_| CoreError::new(ErrorCode::Invalid, "source.health params are malformed"))?;
    binding.validate(&update.agent_id, update.generation)?;
    let policy = SecretPolicy::new(secrets);
    if [&update.agent_id, &update.source, &update.health]
        .into_iter()
        .any(|value| policy.contains_sensitive_output(value))
    {
        return Err(CoreError::new(
            ErrorCode::SecretInPayload,
            "source.health contains a known secret in immutable metadata",
        ));
    }
    write_change(store, bus, until, "source.health", secrets, |s, now| {
        s.set_source_health(update, now)
    })
    .await
}

/// Commit once, publish the committed events, then return the stored
/// acknowledgement; the Store's writer is never held across an await.
async fn write_change<T: serde::Serialize>(
    store: &StoreHandle,
    bus: &Bus,
    until: Instant,
    label: &str,
    secrets: &[String],
    apply: impl FnOnce(&mut Store, i64) -> CoreResult<Change<T>>,
) -> CoreResult<Value> {
    let (result, write_faulted) = {
        let mut admission = timeout_at(until, store.admission()).await.map_err(|_| {
            CoreError::new(
                ErrorCode::Busy,
                format!("Store lock deadline elapsed for {label}"),
            )
        })?;
        let result = admission.write(apply);
        (result, admission.is_write_faulted())
    };
    match result {
        Ok(change) => {
            bus.publish(&change.events);
            serde_json::to_value(change.value)
                .or_json_error(ErrorCode::Unknown, "source acknowledgement is unavailable")
        }
        Err(_) if write_faulted => Err(CoreError::new(
            ErrorCode::Unknown,
            format!("{label} outcome is unknown"),
        )),
        Err(error) => Err(super::redact_native_error(error, secrets)),
    }
}
