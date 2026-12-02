//! Native-child observation on an authenticated producer connection.
//!
//! Producer identity comes from the private connection, never the wire. A child
//! receives no credential and no control verbs.

use super::{Bus, StoreHandle};
use crate::common::now_ms;
use eliot_core::ErrorCode;
use eliot_core::{ChildRegistration, Error, Result, SecretPolicy, SourceGap};
use eliot_plugin::protocol::ChildParams;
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
    let ChildParams { registration, .. } = serde_json::from_value(params)
        .map_err(|_| Error::new(ErrorCode::Invalid, "child params are malformed"))?;
    registration.validate()?;
    check_registration_secrets(&registration, secrets)?;
    let mut store = timeout_at(until, store.lock())
        .await
        .map_err(|_| Error::new(ErrorCode::Busy, "Store lock deadline elapsed for child"))?;
    let result = store.register_native_child(producer, producer_generation, registration, now_ms());
    let faulted = store.is_write_faulted();
    match result {
        Ok(change) => {
            bus.publish(&change.events);
            let ack = change.value;
            drop(store);
            serde_json::to_value(ack).map_err(|_| {
                Error::new(
                    ErrorCode::Unknown,
                    "child acknowledgement is unavailable; settle with source.state",
                )
            })
        }
        Err(_) if faulted => Err(Error::new(
            ErrorCode::Unknown,
            "child outcome is unknown; settle with source.state",
        )),
        Err(error) => Err(super::redact_native_error(error, secrets)),
    }
}

pub(super) async fn record_child_gap(
    store: &StoreHandle,
    bus: &Bus,
    params: Value,
    producer: &str,
    producer_generation: i64,
    secrets: &[String],
    until: Instant,
) -> Result<Value> {
    let mut gap: SourceGap = serde_json::from_value(params)
        .map_err(|_| Error::new(ErrorCode::Invalid, "source.gap params are malformed"))?;
    super::redact_source_gap(&mut gap, secrets)?;
    let mut store = timeout_at(until, store.lock()).await.map_err(|_| {
        Error::new(
            ErrorCode::Busy,
            "Store lock deadline elapsed for source.gap",
        )
    })?;
    let result = store.record_native_child_source_gap(producer, producer_generation, gap, now_ms());
    let faulted = store.is_write_faulted();
    match result {
        Ok(change) => {
            bus.publish(&change.events);
            let ack = change.value;
            drop(store);
            serde_json::to_value(ack).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "source.gap acknowledgement could not be encoded",
                )
            })
        }
        Err(_) if faulted => Err(Error::new(
            ErrorCode::Unknown,
            "source.gap outcome is unknown",
        )),
        Err(error) => Err(super::redact_native_error(error, secrets)),
    }
}

pub(super) fn child_state_binding(params: &Value) -> Result<(String, i64, String)> {
    let object = params
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "source.state params must be an object"))?;
    if object
        .keys()
        .any(|key| !["agent_id", "generation", "source"].contains(&key.as_str()))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "source.state contains an unsupported field",
        ));
    }
    let agent = object
        .get("agent_id")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "source.state requires agent_id"))?;
    let generation = object
        .get("generation")
        .and_then(Value::as_i64)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "source.state requires generation"))?;
    let source = object
        .get("source")
        .and_then(Value::as_str)
        .filter(|source| !source.trim().is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "source.state requires source"))?;
    Ok((agent.to_owned(), generation, source))
}

pub(super) async fn read_child_state(
    store: &StoreHandle,
    params: &Value,
    producer: &str,
    producer_generation: i64,
    secrets: &[String],
    until: Instant,
) -> Result<Value> {
    let (child, child_generation, source) = child_state_binding(params)?;
    let store = timeout_at(until, store.lock()).await.map_err(|_| {
        Error::new(
            ErrorCode::Busy,
            "Store lock deadline elapsed for source.state",
        )
    })?;
    match store.read_native_child_source_state(
        producer,
        producer_generation,
        &child,
        child_generation,
        &source,
    ) {
        Ok(mut state) => {
            crate::redaction::redact_value(&mut state, secrets);
            Ok(state)
        }
        Err(error) => Err(super::redact_native_error(error, secrets)),
    }
}

pub(super) async fn has_native_child_grant(store: &StoreHandle, producer: &str) -> Result<bool> {
    let store = timeout_at(super::deadline(), store.lock())
        .await
        .map_err(|_| Error::new(ErrorCode::Unknown, "native child producer read timed out"))?;
    let agent = store
        .get_agent(producer)?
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
    let mut store = timeout_at(super::deadline(), store.lock())
        .await
        .map_err(|_| {
            Error::new(
                ErrorCode::Unknown,
                "native child availability persistence timed out",
            )
        })?;
    let events = store.mark_native_children_unavailable(
        producer,
        producer_generation,
        reason,
        reader_closed,
        now_ms(),
    )?;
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
    .any(|value| policy.contains_native_secret(value))
    {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "native source payload contains a known secret in immutable metadata",
        ));
    }
    Ok(())
}
