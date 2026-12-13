use super::*;

pub(crate) const MAX_PAGE_ENTRIES: usize = 1_000;

pub(crate) const MAX_PAGE_BYTES: usize = 900 * 1024;

/// One due provider hold that the daemon may probe through its normal
/// launch/SEND command path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderProbeCandidate {
    pub scope: String,
    pub profile: String,
    pub route: Option<core::AcceptedRouteBinding>,
}

/// Lightweight scan result. Load and check the source separately so one
/// maintenance scan never holds the writer while inspecting every Agent.
pub struct AutomaticHandoffSource {
    pub agent: i64,
    pub reason: core::api::HandoffReason,
    pub(crate) generation: i64,
    pub(crate) refusal_event_seq: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Change<T> {
    pub value: T,
    pub events: Vec<Event>,
}

impl<T> Change<T> {
    pub fn without_events(value: T) -> Self {
        Self {
            value,
            events: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceGitReservation {
    Reserved,
    Deferred,
    /// A fresh ordinary removal was vetoed before recording a native effect.
    OverlappingAgent,
    MayHaveBegun,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BatchCommit {
    pub ack: BatchAck,
    /// The input matched the last retained source receipt.
    pub replayed: bool,
    pub events: Vec<Event>,
}

pub(crate) fn contains_secret_marker(value: &Value) -> bool {
    match value {
        Value::Object(object) => object.iter().any(|(key, child)| {
            (matches!(key.as_str(), "is_secret" | "isSecret") && child.as_bool() == Some(true))
                || contains_secret_marker(child)
        }),
        Value::Array(items) => items.iter().any(contains_secret_marker),
        _ => false,
    }
}

pub(crate) fn require_nonempty(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(Error::new(
            ErrorCode::Invalid,
            format!("{field} must not be empty"),
        ));
    }
    Ok(())
}

pub(crate) fn required_string(value: &Value, field: &str) -> Result<String> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Invalid,
                format!("{field} must be a non-empty string"),
            )
        })
}

pub(crate) fn check_input(text: &str) -> Result<()> {
    if text.len() > MAX_TEXT_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "inline input exceeds 512 KiB",
        ));
    }
    Ok(())
}

pub(crate) fn check_rpc_frame(method: &str, params: &impl serde::Serialize) -> Result<()> {
    let frame = json!({
        "jsonrpc": "2.0",
        "id": "preflight",
        "method": method,
        "params": params,
    });
    if encode_json(&frame)?.len() > MAX_FRAME_BYTES {
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "encoded plugin request exceeds 1 MiB",
        ));
    }
    Ok(())
}

pub(crate) fn validate_limit(limit: usize) -> Result<()> {
    if !(1..=MAX_PAGE_ENTRIES).contains(&limit) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "page limit must be between 1 and 1,000",
        ));
    }
    Ok(())
}

pub(crate) fn enforce_page_bytes<T: serde::Serialize>(items: &mut Vec<T>) -> Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    // Linear sizing: serialize each candidate entry once (escaped JSON bytes)
    // and account for the enclosing brackets plus one comma per gap, matching
    // exactly how `serde_json` encodes `Vec<T>` (`[` entries `,` `]`).
    // The result is the longest fitting prefix, identical to reserializing
    // each shrinking prefix but without the quadratic work under the Store
    // mutex. `MAX_PAGE_BYTES` (900 KiB) leaves headroom for the 1 MiB
    // response frame envelope.
    let mut total = 2_usize;
    let mut keep = 0_usize;
    for (index, item) in items.iter().enumerate() {
        let len = encode_json(item)?.len();
        let next = total
            .saturating_add(len)
            .saturating_add(if index == 0 { 0 } else { 1 });
        if next > MAX_PAGE_BYTES {
            break;
        }
        total = next;
        keep = index + 1;
    }
    if keep == 0 {
        items.clear();
        return Err(Error::new(
            ErrorCode::FrameTooLarge,
            "one page entry exceeds the 900 KiB response bound",
        ));
    }
    items.truncate(keep);
    Ok(())
}

pub(crate) fn encode_json(value: &impl serde::Serialize) -> Result<String> {
    serde_json::to_string(value).map_err(|error| Error::new(ErrorCode::Invalid, error.to_string()))
}

pub(crate) fn decode_json(value: &str) -> Result<Value> {
    decode_typed_json(value)
}

pub(crate) fn decode_typed_json<T: DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_str(value).map_err(|error| Error::new(ErrorCode::Internal, error.to_string()))
}

pub(super) fn decode_pending_requests(value: &str) -> Result<Vec<PendingRequest>> {
    serde_json::from_str(value).map_err(|error| {
        Error::new(
            ErrorCode::Internal,
            format!("invalid stored pending requests: {error}"),
        )
    })
}

pub(crate) fn parse_enum<T: DeserializeOwned>(value: &str, what: &str) -> Result<T> {
    serde_json::from_value(Value::String(value.to_owned())).map_err(|error| {
        Error::new(
            ErrorCode::Internal,
            format!("invalid stored {what}: {error}"),
        )
    })
}

pub(crate) fn format_agent_id(id: i64) -> String {
    format!("a{id}")
}
