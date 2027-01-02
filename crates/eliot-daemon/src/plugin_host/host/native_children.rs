//! Native-child observation on an authenticated producer connection.
//!
//! Producer identity comes from the private connection, never the wire. A child
//! receives no credential and no control verbs.

use super::{Bus, StoreHandle};
use crate::common::OrJsonError;
use eliot_core::ErrorCode;
use eliot_core::{ChildRegistration, Error, Result, SecretPolicy};
use serde_json::Value;
use tokio::time::{Instant, timeout_at};

pub(super) async fn register_child(
    store: &StoreHandle,
    bus: &Bus,
    params: Value,
    producer: &str,
    producer_generation: i64,
    secrets: &[String],
    until: Instant,
) -> Result<Value> {
    let registration: ChildRegistration = serde_json::from_value(params["registration"].clone())
        .map_err(|_| Error::new(ErrorCode::Invalid, "child params are malformed"))?;
    check_registration_secrets(&registration, secrets)?;
    let mut store = timeout_at(until, store.admission())
        .await
        .map_err(|_| Error::new(ErrorCode::Busy, "Store lock deadline elapsed for child"))?;
    let result = store
        .write(|s, now| s.register_native_child(producer, producer_generation, registration, now));
    let faulted = store.is_write_faulted();
    match result {
        Ok(change) => {
            bus.publish(&change.events);
            let ack = change.value;
            drop(store);
            serde_json::to_value(ack).or_json_error(
                ErrorCode::Unknown,
                "child acknowledgement is unavailable; settle with source.state",
            )
        }
        Err(_) if faulted => Err(Error::new(
            ErrorCode::Unknown,
            "child outcome is unknown; settle with source.state",
        )),
        Err(error) => Err(super::redact_native_error(error, secrets)),
    }
}

pub(super) fn has_native_child_grant(store: &StoreHandle, producer: &str) -> Result<bool> {
    let agent = store
        .read(|s| s.get_agent(producer))?
        .ok_or_else(|| Error::new(ErrorCode::NotFound, "native child producer was not found"))?;
    Ok(eliot_core::native_child_families_for_harness(&agent.harness).is_some())
}

pub(super) async fn mark_children_unavailable(
    store: &StoreHandle,
    bus: &Bus,
    producer: &str,
    producer_generation: i64,
    reason: &str,
    reader_closed: bool,
) -> Result<()> {
    let mut store = timeout_at(super::deadline(), store.admission())
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "native child availability persistence timed out",
            )
        })?;
    let events = store.write(|s, now| {
        s.mark_native_children_unavailable(
            producer,
            producer_generation,
            reason,
            reader_closed,
            now,
        )
    })?;
    bus.publish(&events);
    Ok(())
}

fn check_registration_secrets(registration: &ChildRegistration, secrets: &[String]) -> Result<()> {
    let policy = SecretPolicy::new(secrets);
    if [
        registration.registration_id.as_str(),
        registration.parent_id.as_str(),
        registration.parent_native_ref.as_str(),
        registration.native_scope.as_str(),
        registration.native_ref.as_str(),
    ]
    .into_iter()
    .any(|value| policy.contains_sensitive_output(value))
    {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "native source payload contains a known secret in immutable metadata",
        ));
    }
    Ok(())
}
