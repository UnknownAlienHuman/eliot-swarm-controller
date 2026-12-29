//! Compact, retention-coupled facts for the context portion of usage summaries.
use crate::{Result, encode_json};
use eliot_core::ErrorCode;
use eliot_core::{Error, SessionUsage};
use rusqlite::{Transaction, params};
use serde::Deserialize;
use serde_json::Value;

const MISSING: &str = "retained session usage event has no usage";
const MALFORMED: &str = "retained session usage data is malformed";

pub(crate) fn record(
    tx: &Transaction<'_>,
    seq: i64,
    agent: i64,
    generation: i64,
    ts: i64,
    data: &Value,
) -> Result<()> {
    let usage = match data.get("usage") {
        None => Err(Error::new(ErrorCode::Internal, MISSING)),
        Some(value @ (Value::Object(_) | Value::Array(_))) => {
            SessionUsage::deserialize(value).map_err(|_| Error::new(ErrorCode::Internal, MALFORMED))
        }
        Some(_) => Err(Error::new(ErrorCode::Internal, MALFORMED)),
    };
    let (tokens, error) = match usage.and_then(|usage| {
        usage.validate()?;
        Ok(usage.valid_context_used_tokens())
    }) {
        Ok(tokens) => (tokens, None),
        Err(error) => (None, Some(encode_json(&error)?)),
    };
    tx.prepare_cached(
        "INSERT INTO usage_context_observations(seq, agent, generation, ts, tokens, error)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
    )
    .map_err(sql_error!())?
    .execute(params![seq, agent, generation, ts, tokens, error])
    .map_err(sql_error!())?;
    Ok(())
}
