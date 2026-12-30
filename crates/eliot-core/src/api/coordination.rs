//! One delivery per recipient. Inline delivery and explicit acknowledgement mark it read.

use super::{mutations::nullable, reads::validate_identifier};
use crate::ErrorCode;
use crate::{AgentState, Error, GitCommit, Result, parse_agent_id};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;

/// Mail body bound from the coordination contract: 32 KiB.
pub const MAX_MAIL_TEXT_BYTES: usize = 32 * 1024;
/// Service identity used for daemon-produced mailbox messages.
pub const SWARM_MAIL_SENDER: &str = "swarm";
/// Service mail carrying a framed command liveness note.
pub const LIVENESS_MAIL_THREAD_PREFIX: &str = "liveness-";
/// One admission fans out to at most this many concrete recipients.
pub const MAX_MAIL_RECIPIENTS: usize = 100;
/// Thread labels stay small enough for list output.
pub const MAX_MAIL_THREAD_BYTES: usize = 256;
/// `mail.inbox` returns at most this many rows per page.
pub const MAX_MAIL_INBOX_ROWS: usize = 100;
/// One acknowledgement names at most this many exact delivery ids.
pub const MAX_MAIL_ACK_IDS: usize = 100;
/// Encoded variable values are at most 16 KiB.
pub const MAX_VAR_VALUE_BYTES: usize = 16 * 1024;
/// Variable keys stay small enough for list output.
pub const MAX_VAR_KEY_BYTES: usize = 256;
/// Optional variable notes stay small.
pub const MAX_VAR_NOTE_BYTES: usize = 1024;
/// Variable scopes encode as `global` or `project:<name>`.
pub const MAX_VAR_SCOPE_BYTES: usize = 1024;
pub const MAX_VAR_LIST_ROWS: usize = 100;
/// Default unread-text bound per Agent mailbox: 10 MiB.
pub const DEFAULT_MAX_UNREAD_BYTES_PER_AGENT: i64 = 10 * 1024 * 1024;
/// Default unread-message bound per Agent mailbox: 10,000 rows.
pub const DEFAULT_MAX_UNREAD_MESSAGES_PER_AGENT: i64 = 10_000;

/// Owner-configured unread bounds for one Agent mailbox (`[mail]` config).
/// Admission rejects an overfull mailbox with `mailbox_full` before writing
/// any row, so there is never a partial fanout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MailLimits {
    pub max_unread_bytes_per_agent: i64,
    pub max_unread_messages_per_agent: i64,
}

impl Default for MailLimits {
    fn default() -> Self {
        Self {
            max_unread_bytes_per_agent: DEFAULT_MAX_UNREAD_BYTES_PER_AGENT,
            max_unread_messages_per_agent: DEFAULT_MAX_UNREAD_MESSAGES_PER_AGENT,
        }
    }
}

impl MailLimits {
    pub fn validate(&self) -> Result<()> {
        if self.max_unread_bytes_per_agent <= 0 || self.max_unread_messages_per_agent <= 0 {
            return Err(Error::new(
                ErrorCode::Invalid,
                "mail unread bounds must be positive integers",
            ));
        }
        Ok(())
    }
}

#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum MailMode {
    #[default]
    Queue,
    Send,
    Steer,
    Inject,
}

impl MailMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queue => "queue",
            Self::Send => "send",
            Self::Steer => "steer",
            Self::Inject => "inject",
        }
    }
}

#[derive(schemars::JsonSchema)]
#[schemars(untagged)]
#[doc(hidden)]
#[allow(
    dead_code,
    reason = "Schemars consumes this hidden schema through field overrides."
)] // Used only through Schemars field overrides.
enum MailIdentifierListSchema {
    One(#[schemars(length(min = 1))] String),
    Many(
        #[schemars(length(min = 1, max = MAX_MAIL_RECIPIENTS), extend("uniqueItems" = true))]
        Vec<String>,
    ),
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MailSendRequest {
    #[schemars(
        description = "Caller-retained mutation id; MCP callers may omit id and the server mints a ULID, returned for retry. Otherwise use a fresh ULID for a new write."
    )]
    pub id: String,
    #[serde(deserialize_with = "super::deserialize_string_list")]
    #[schemars(
        with = "MailIdentifierListSchema",
        description = "One address or up to 100 distinct addresses. Agents use a<number>. Task Attempts use task:<id> and a contract:<name> thread in their project."
    )]
    pub to: Vec<String>,
    #[serde(default)]
    #[schemars(
        description = "Defaults to queue. Only queue is implemented; send/steer/inject parse but return unsupported."
    )]
    pub mode: MailMode,
    #[serde(default = "default_mail_wake")]
    #[schemars(
        description = "Defaults to true. False defers inline delivery to an ordinary recipient turn and cannot wake the recipient."
    )]
    pub wake: bool,
    #[schemars(extend("x-maxBytes" = MAX_MAIL_TEXT_BYTES), description = "Mail body, at most 32768 UTF-8 bytes, no NUL; empty text is allowed.")]
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-maxBytes" = MAX_MAIL_THREAD_BYTES), description = "Optional nonblank thread label, no control characters.")]
    pub thread: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "Exact <write-id>/<recipient> delivery id, at most 512 bytes, no NUL."
    )]
    pub reply_to_delivery: Option<String>,
}

const fn default_mail_wake() -> bool {
    true
}

fn validate_mail(
    to: &[String],
    text: &str,
    thread: Option<&str>,
    reply: Option<&str>,
) -> Result<()> {
    if !(1..=MAX_MAIL_RECIPIENTS).contains(&to.len())
        || to.iter().collect::<HashSet<_>>().len() != to.len()
    {
        return Err(Error::invalid_field(
            "params.to",
            "1 to 100 distinct addresses",
        ));
    }
    for address in to {
        validate_mail_address(address)?;
    }
    validate_mail_text(text)?;
    if let Some(thread) = thread {
        validate_mail_thread(thread)?;
    }
    if let Some(reply) = reply {
        validate_delivery_id(reply)?;
    }
    Ok(())
}

impl MailSendRequest {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.id, "mail write id must not be empty")?;
        validate_mail(
            &self.to,
            &self.text,
            self.thread.as_deref(),
            self.reply_to_delivery.as_deref(),
        )
    }
}

/// Literal rule definition for one scoped `mail.send` rule action.
///
/// Rule execution always queues (`MailMode::Queue`); the definition carries
/// no mode field. Field-for-field it mirrors `MailSendRequest` without the
/// public write id: the Store derives the child command id deterministically
/// and never reuses the public write-id namespace.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MailDefinitionArgs {
    #[serde(deserialize_with = "super::deserialize_string_list")]
    #[schemars(
        with = "MailIdentifierListSchema",
        description = "One concrete canonical a<positive i64> Agent id or an array of 1 to 100 distinct ids."
    )]
    pub to: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_delivery: Option<String>,
    pub text: String,
}

impl MailDefinitionArgs {
    pub fn validate(&self) -> Result<()> {
        validate_mail(
            &self.to,
            &self.text,
            self.thread.as_deref(),
            self.reply_to_delivery.as_deref(),
        )?;
        for recipient in &self.to {
            parse_agent_id(recipient)?;
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailDeliverySummary {
    pub delivery_id: String,
    pub recipient: String,
    pub recipient_generation: i64,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailSendResponse {
    pub deliveries: Vec<MailDeliverySummary>,
}

/// Bodyless event emitted for each concrete mail recipient.
#[derive(Serialize)]
pub struct MailDeliveredEvent<'a> {
    pub recipient: &'a str,
    pub delivery_id: &'a str,
    pub sender: &'a str,
    pub thread: Option<&'a str>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MailDelivery {
    pub delivery_id: String,
    pub sender: String,
    pub sender_generation: Option<i64>,
    pub recipient: String,
    pub recipient_generation: i64,
    pub thread: Option<String>,
    pub reply_to_delivery: Option<String>,
    pub mode: MailMode,
    pub text: String,
    pub admitted_at: i64,
    pub presentation_command: Option<String>,
    pub read_at: Option<i64>,
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MailInboxRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "Owner or authorized manager may name task:<id>. Attempts default to self. Agents may read their own or a handoff predecessor's mailbox."
    )]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = MAX_MAIL_INBOX_ROWS))]
    pub limit: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(description = "Exact last delivery id returned by this mailbox selection.")]
    pub after: Option<String>,
    /// Long-poll up to this many milliseconds for the first matching
    /// delivery; values above 30000 are accepted and clamped to 30000.
    #[serde(default)]
    #[schemars(
        range(min = 0),
        description = "Unsigned milliseconds; values above 30000 are accepted and clamped to 30000."
    )]
    pub wait_ms: u64,
    /// Narrow the page to one thread label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-maxBytes" = MAX_MAIL_THREAD_BYTES), description = "Optional nonblank thread label, no control characters.")]
    pub thread: Option<String>,
    /// Narrow the page to one exact `reply_to_delivery` reference.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "Exact <write-id>/<recipient> delivery id, at most 512 bytes, no NUL."
    )]
    pub reply_to: Option<String>,
}

impl MailInboxRequest {
    pub fn effective_limit(&self) -> usize {
        self.limit.unwrap_or(MAX_MAIL_INBOX_ROWS)
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(address) = &self.agent {
            validate_mail_address(address)?;
        }
        if !(1..=MAX_MAIL_INBOX_ROWS).contains(&self.effective_limit()) {
            return Err(Error::invalid_field("params.limit", "1 to 100"));
        }
        if let Some(thread) = &self.thread {
            validate_mail_thread(thread)?;
        }
        if let Some(after) = &self.after {
            validate_delivery_id(after)?;
        }
        if let Some(reply) = &self.reply_to {
            validate_delivery_id(reply)?;
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MailInboxResponse {
    pub deliveries: Vec<MailDelivery>,
    #[serde(deserialize_with = "nullable")]
    pub next: Option<String>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MailReadRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "Owner names a mailbox. Attempts read their own deliveries. Agents may read their own or a handoff predecessor's mailbox."
    )]
    pub agent: Option<String>,
    pub delivery_id: String,
}

impl MailReadRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(address) = &self.agent {
            validate_mail_address(address)?;
        }
        validate_delivery_id(&self.delivery_id)
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MailAckRequest {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(deserialize_with = "super::deserialize_string_list")]
    #[schemars(
        with = "MailIdentifierListSchema",
        description = "One exact delivery id or an array of 1 to 100 distinct delivery ids; reading a delivery never acknowledges it."
    )]
    pub deliveries: Vec<String>,
}

impl MailAckRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(address) = &self.agent {
            validate_mail_address(address)?;
        }
        if !(1..=MAX_MAIL_ACK_IDS).contains(&self.deliveries.len()) {
            return Err(Error::invalid_field(
                "params.deliveries",
                "1 to 100 delivery ids",
            ));
        }
        for id in &self.deliveries {
            validate_delivery_id(id)?;
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailAckResponse {
    pub acked: Vec<String>,
}

/// A parsed variable scope. Tree scopes stay `unsupported` until hierarchy
/// (L5.3) connects tree membership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VarScope {
    Global,
    Project(String),
}

impl VarScope {
    pub fn encoded(&self) -> String {
        match self {
            Self::Global => "global".to_owned(),
            Self::Project(project) => format!("project:{project}"),
        }
    }

    pub fn project(&self) -> Option<&str> {
        match self {
            Self::Global => None,
            Self::Project(project) => Some(project),
        }
    }
}

pub fn parse_var_scope(scope: &str) -> Result<VarScope> {
    if scope == "global" {
        return Ok(VarScope::Global);
    }
    if scope == "tree" || scope.starts_with("tree:") {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "tree variable scopes need hierarchy membership",
        ));
    }
    if let Some(project) = scope.strip_prefix("project:") {
        if project.is_empty() || scope.len() > MAX_VAR_SCOPE_BYTES || scope.contains('\0') {
            return Err(Error::new(
                ErrorCode::Invalid,
                "project variable scope is invalid",
            ));
        }
        return Ok(VarScope::Project(project.to_owned()));
    }
    Err(Error::new(
        ErrorCode::Invalid,
        "variable scope must be global or project:<name>",
    ))
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VarSetRequest {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-maxBytes" = MAX_VAR_SCOPE_BYTES), description = "global (Owner only) or project:<nonempty name>, no NUL. Omission defaults to the Agent project; Owner must supply scope. tree is unsupported.")]
    pub scope: Option<String>,
    #[schemars(extend("x-maxBytes" = MAX_VAR_KEY_BYTES), description = "Nonblank variable key, at most 256 UTF-8 bytes, no NUL.")]
    pub key: String,
    #[schemars(extend("x-maxEncodedBytes" = MAX_VAR_VALUE_BYTES), description = "Any JSON value, including null; compact encoded JSON is at most 16384 bytes.")]
    pub value: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        range(min = 0),
        description = "Optional CAS version: zero creates an absent key; a stale version conflicts."
    )]
    pub expect_version: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(extend("x-maxBytes" = MAX_VAR_NOTE_BYTES), description = "Optional note, at most 1024 UTF-8 bytes, no NUL.")]
    pub note: Option<String>,
}

impl VarSetRequest {
    pub fn validate(&self) -> Result<()> {
        validate_var_scope_and_key(self.scope.as_deref(), &self.key)?;
        validate_var_value(&self.value).map_err(|e| {
            e.with_field("params.value", "JSON value encoded in at most 16384 bytes")
        })?;
        if self.expect_version.is_some_and(|version| version < 0) {
            return Err(Error::invalid_field(
                "params.expect_version",
                "integer zero or greater",
            ));
        }
        if let Some(note) = self.note.as_deref() {
            validate_var_note(note).map_err(|e| {
                e.with_field("params.note", "string at most 1024 UTF-8 bytes, no NUL")
            })?;
        }
        Ok(())
    }
}

/// Literal rule definition for one versioned `var.set` rule action.
///
/// Mirrors `VarSetRequest` for a saved trigger definition. Scope defaults are
/// resolved under the saved originating principal at admission and again at
/// execution: an omitted scope means the principal's own project, `global`
/// stays Owner-only, and any other project scope is rejected.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VarDefinitionArgs {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    pub key: String,
    pub value: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_version: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl VarDefinitionArgs {
    pub fn validate(&self) -> Result<()> {
        if let Some(scope) = self.scope.as_deref() {
            parse_var_scope(scope)?;
        }
        validate_var_key(&self.key)?;
        validate_var_value(&self.value)?;
        if self.expect_version.is_some_and(|version| version < 0) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "expected variable version must be zero or positive",
            ));
        }
        if let Some(note) = self.note.as_deref() {
            validate_var_note(note)?;
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VarSetResponse {
    pub scope: String,
    pub key: String,
    pub version: i64,
    pub set_by: String,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VarGetRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "global (readable by Agents; Owner-only writes) or project:<name>; omitted for the Agent project, required for Owner. tree is unsupported."
    )]
    pub scope: Option<String>,
    #[schemars(extend("x-maxBytes" = MAX_VAR_KEY_BYTES), description = "Nonblank key, no NUL.")]
    pub key: String,
    /// Long-poll until the version differs from this one; `None` reads once.
    /// An absent row reads as version 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        range(min = 0),
        description = "Optional CAS baseline: wait until the version differs; absent rows read as version 0."
    )]
    pub after_version: Option<i64>,
    /// Long-poll up to this many milliseconds for a version change; values
    /// above 30000 are accepted and clamped to 30000.
    #[serde(default)]
    #[schemars(
        range(min = 0),
        description = "Unsigned milliseconds; values above 30000 are accepted and clamped to 30000."
    )]
    pub wait_ms: u64,
}

impl VarGetRequest {
    pub fn validate(&self) -> Result<()> {
        validate_var_scope_and_key(self.scope.as_deref(), &self.key)?;
        if self.after_version.is_some_and(|version| version < 0) {
            return Err(Error::invalid_field(
                "params.after_version",
                "integer zero or greater",
            ));
        }
        if self.wait_ms > 0 && self.after_version.is_none() {
            return Err(Error::invalid_field(
                "params.wait_ms",
                "a variable wait needs after_version",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VarGetResponse {
    pub scope: String,
    pub key: String,
    pub value: Value,
    pub version: i64,
    pub set_by: String,
    pub note: Option<String>,
    pub set_at: i64,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VarListRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = MAX_VAR_LIST_ROWS))]
    pub limit: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<VarListCursor>,
}

impl VarListRequest {
    pub fn validate(&self) -> Result<()> {
        if let Some(scope) = &self.scope {
            parse_var_scope(scope)?;
        }
        if !(1..=MAX_VAR_LIST_ROWS).contains(&self.page_size()) {
            return Err(Error::invalid_field(
                "params.limit",
                "an integer from 1 to 100",
            ));
        }
        if let Some(cursor) = &self.cursor {
            if cursor.scope.len() > MAX_VAR_SCOPE_BYTES {
                return Err(Error::new(
                    ErrorCode::InvalidCursor,
                    "variable list cursor is malformed",
                ));
            }
            validate_var_key(&cursor.after).map_err(|_| {
                Error::new(
                    ErrorCode::InvalidCursor,
                    "variable list cursor key is malformed",
                )
            })?;
        }
        Ok(())
    }

    pub fn page_size(&self) -> usize {
        self.limit.unwrap_or(50)
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VarListCursor {
    pub scope: String,
    pub after: String,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VarListEntry {
    pub key: String,
    pub version: i64,
    pub set_by: String,
    pub set_at: i64,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VarListResponse {
    pub scope: String,
    pub entries: Vec<VarListEntry>,
    pub next: Option<VarListCursor>,
}

pub(super) fn validate_mail_text(text: &str) -> Result<()> {
    if text.len() > MAX_MAIL_TEXT_BYTES {
        return Err(Error::new(
            ErrorCode::Invalid,
            "mail text exceeds the 32 KiB bound",
        ));
    }
    if text.contains('\0') {
        return Err(Error::new(
            ErrorCode::Invalid,
            "mail text must not contain NUL",
        ));
    }
    Ok(())
}

fn validate_mail_thread(thread: &str) -> Result<()> {
    if thread.trim().is_empty()
        || thread.len() > MAX_MAIL_THREAD_BYTES
        || thread.chars().any(char::is_control)
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "mail thread label is invalid",
        ));
    }
    Ok(())
}

fn validate_mail_address(address: &str) -> Result<()> {
    if let Some(task) = address.strip_prefix("task:") {
        crate::validate_command_id(task)?;
        if task.trim() != task || task.contains('/') || task.chars().any(char::is_control) {
            return Err(Error::new(ErrorCode::Invalid, "invalid Task mail address"));
        }
        return Ok(());
    }
    parse_agent_id(address).map(|_| ())
}

fn validate_delivery_id(delivery: &str) -> Result<()> {
    let Some((head, tail)) = delivery.split_once('/') else {
        return Err(Error::new(
            ErrorCode::Invalid,
            "mail delivery id must use the <write-id>/<recipient> form",
        ));
    };
    if head.trim().is_empty() || delivery.len() > 512 || delivery.contains('\0') {
        return Err(Error::new(
            ErrorCode::Invalid,
            "mail delivery id is invalid",
        ));
    }
    validate_mail_address(tail)
}

fn validate_var_scope_and_key(scope: Option<&str>, key: &str) -> Result<()> {
    if let Some(scope) = scope {
        parse_var_scope(scope).map_err(|e| {
            e.with_field(
                "params.scope",
                "global or project:<nonempty name>; tree is unsupported",
            )
        })?;
    }
    validate_var_key(key).map_err(|e| {
        e.with_field(
            "params.key",
            "nonblank string at most 256 UTF-8 bytes, no NUL",
        )
    })
}

fn validate_var_key(key: &str) -> Result<()> {
    if key.trim().is_empty() || key.len() > MAX_VAR_KEY_BYTES || key.contains('\0') {
        return Err(Error::new(ErrorCode::Invalid, "variable key is invalid"));
    }
    Ok(())
}

fn validate_var_value(value: &Value) -> Result<()> {
    let encoded = serde_json::to_string(value)
        .map_err(|_| Error::new(ErrorCode::Invalid, "variable value is invalid"))?;
    if encoded.len() > MAX_VAR_VALUE_BYTES {
        return Err(Error::new(
            ErrorCode::Invalid,
            "variable value exceeds the 16 KiB bound",
        ));
    }
    Ok(())
}

fn validate_var_note(note: &str) -> Result<()> {
    if note.len() > MAX_VAR_NOTE_BYTES || note.contains('\0') {
        return Err(Error::new(ErrorCode::Invalid, "variable note is invalid"));
    }
    Ok(())
}

/// Project-relative claim globs stay small enough for list output.
pub const MAX_CLAIM_GLOB_BYTES: usize = 1024;
/// Optional claim notes stay small.
pub const MAX_CLAIM_NOTE_BYTES: usize = 1024;
/// Live claims per Agent generation stay bounded.
pub const MAX_CLAIMS_PER_AGENT: usize = 100;
/// Claims expire one hour after admission unless the caller says otherwise.
pub const DEFAULT_CLAIM_TTL_SECS: u64 = 3_600;
/// Claims live at most one day; refresh explicitly instead.
pub const MAX_CLAIM_TTL_SECS: u64 = 24 * 3_600;
/// `who` returns at most this many current workers.
pub const MAX_WHO_WORKERS: usize = 100;
pub const MAX_WHO_TASKS: usize = 100;
/// Each `who` path list is truncated to this many entries.
pub const MAX_WHO_PATHS: usize = 100;

/// Normalize a project-relative claim glob: collapse duplicate slashes, drop
/// leading `./` segments and one trailing slash. Absolute paths, `..`
/// segments, NUL, backslashes and bracket/brace metacharacters are rejected:
/// globs use `/` separators with `*`, `**` and `?` only.
pub fn normalize_claim_glob(glob: &str) -> Result<String> {
    if glob.len() > MAX_CLAIM_GLOB_BYTES || glob.contains('\0') || glob.trim().is_empty() {
        return Err(Error::new(ErrorCode::Invalid, "claim glob is invalid"));
    }
    if glob.contains('\\')
        || glob.contains('[')
        || glob.contains(']')
        || glob.contains('{')
        || glob.contains('}')
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "claim globs use / separators with *, ** and ? only",
        ));
    }
    if glob.starts_with('/')
        || glob.starts_with("~/")
        || (glob.len() >= 2
            && glob.as_bytes()[0].is_ascii_alphabetic()
            && glob.as_bytes()[1] == b':')
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "claim globs are project-relative",
        ));
    }
    let mut segments: Vec<&str> = Vec::new();
    for segment in glob.split('/') {
        if segment.is_empty() || segment == "." {
            continue;
        }
        if segment == ".." {
            return Err(Error::new(
                ErrorCode::Invalid,
                "claim globs must not escape the project",
            ));
        }
        segments.push(segment);
    }
    if segments.is_empty() {
        return Err(Error::new(ErrorCode::Invalid, "claim glob is invalid"));
    }
    Ok(segments.join("/"))
}

fn is_literal_glob(normalized: &str) -> bool {
    !normalized.contains(['*', '?'])
}

/// Match a normalized glob against a normalized project-relative path. A
/// `**` segment crosses directories; a trailing `/**` also matches the
/// directory itself. Inputs that fail normalization never match.
pub fn claim_glob_matches(pattern: &str, path: &str) -> bool {
    let Ok(pattern) = normalize_claim_glob(pattern) else {
        return false;
    };
    let Ok(path) = normalize_claim_glob(path) else {
        return false;
    };
    claim_glob_matches_normalized(&pattern, &path)
}

/// `claim_glob_matches` for an already-normalized pattern and a canonical
/// relative path (a Git path is used as is).
pub fn claim_glob_matches_normalized(pattern: &str, path: &str) -> bool {
    if is_literal_glob(pattern) {
        return pattern == path;
    }
    let Ok(glob) = globset::GlobBuilder::new(pattern)
        .literal_separator(true)
        .build()
    else {
        return false;
    };
    if glob.compile_matcher().is_match(path) {
        return true;
    }
    // A trailing `/**` also covers the directory itself.
    pattern
        .strip_suffix("/**")
        .is_some_and(|directory| directory == path)
}

/// Match advisory claims with the platform's path spelling rules.
/// The Goal scope matcher retains its existing case-sensitive behavior.
pub fn advisory_claim_matches(pattern: &str, path: &str) -> bool {
    if cfg!(windows) {
        claim_glob_matches_normalized(
            &pattern.to_lowercase(),
            &path.replace('\\', "/").to_lowercase(),
        )
    } else {
        claim_glob_matches_normalized(pattern, path)
    }
}

/// Whether two claim globs may overlap. A literal side reduces to exact
/// matching against the other side; two wildcard sides stay conservative:
/// segments are compatible when equal or either side carries a wildcard,
/// and `**` realigns either side across directories — so `src/**` overlaps
/// both `src/*.rs` and `src/lib/**`. A false positive only adds an
/// advisory notice; a false negative would hide one.
/// Both inputs must already be normalized by `normalize_claim_glob`.
pub fn claim_globs_overlap_normalized(left: &str, right: &str) -> bool {
    #[cfg(windows)]
    let folded = (left.to_lowercase(), right.to_lowercase());
    #[cfg(windows)]
    let (left, right) = (folded.0.as_str(), folded.1.as_str());
    if left == right {
        return true;
    }
    if is_literal_glob(left) {
        return claim_glob_matches_normalized(right, left);
    }
    if is_literal_glob(right) {
        return claim_glob_matches_normalized(left, right);
    }
    // Compare fixed directory positions; a recursive wildcard frees the middle.
    let compatible = |(a, b): (&str, &str)| a == b || !is_literal_glob(a) || !is_literal_glob(b);
    let mut left = left.split('/');
    let mut right = right.split('/');
    loop {
        match (left.next(), right.next()) {
            (Some("**"), _) | (_, Some("**")) => {
                return left
                    .rev()
                    .zip(right.rev())
                    .take_while(|&(a, b)| a != "**" && b != "**")
                    .all(compatible);
            }
            (Some(a), Some(b)) if compatible((a, b)) => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

fn validate_claim_note(note: &str) -> Result<()> {
    if note.len() > MAX_CLAIM_NOTE_BYTES || note.contains('\0') {
        return Err(Error::new(ErrorCode::Invalid, "claim note is invalid"));
    }
    Ok(())
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimSetRequest {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    pub glob: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_secs: Option<u64>,
}

impl ClaimSetRequest {
    pub fn effective_ttl_secs(&self) -> u64 {
        self.ttl_secs.unwrap_or(DEFAULT_CLAIM_TTL_SECS)
    }

    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.id, "claim id must not be empty")?;
        if self
            .agent
            .as_deref()
            .is_some_and(|agent| parse_agent_id(agent).is_err())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "claim Agent must name an Agent",
            ));
        }
        normalize_claim_glob(&self.glob)?;
        if let Some(note) = self.note.as_deref() {
            validate_claim_note(note)?;
        }
        if self
            .ttl_secs
            .is_some_and(|ttl| ttl == 0 || ttl > MAX_CLAIM_TTL_SECS)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "claim TTL must be between 1 second and one day",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimConflict {
    pub agent: String,
    pub generation: i64,
    pub glob: String,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimSetResponse {
    pub agent: String,
    pub generation: i64,
    pub glob: String,
    #[serde(deserialize_with = "nullable")]
    pub note: Option<String>,
    pub expires_at: i64,
    pub admitted_at: i64,
    pub conflicts: Vec<ClaimConflict>,
    pub truncated: bool,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimView {
    pub agent: String,
    pub generation: i64,
    pub glob: String,
    #[serde(deserialize_with = "nullable")]
    pub note: Option<String>,
    pub expires_at: i64,
    pub created_at: i64,
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimListRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
}

impl ClaimListRequest {
    pub fn validate(&self) -> Result<()> {
        if self
            .project
            .as_deref()
            .is_some_and(|project| project.trim().is_empty())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "claim project filter is invalid",
            ));
        }
        if self
            .agent
            .as_deref()
            .is_some_and(|agent| parse_agent_id(agent).is_err())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "claim Agent filter must name an Agent",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimListResponse {
    pub claims: Vec<ClaimView>,
    pub truncated: bool,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimReleaseRequest {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    pub glob: String,
}

impl ClaimReleaseRequest {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(&self.id, "claim id must not be empty")?;
        if self
            .agent
            .as_deref()
            .is_some_and(|agent| parse_agent_id(agent).is_err())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "claim Agent must name an Agent",
            ));
        }
        normalize_claim_glob(&self.glob)?;
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimReleaseResponse {
    pub agent: String,
    pub generation: i64,
    pub glob: String,
    #[schemars(range(max = 1))]
    pub released: usize,
}

#[derive(schemars::JsonSchema, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WhoRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<bool>,
}

impl WhoRequest {
    pub fn want_history(&self) -> bool {
        self.history.unwrap_or(false)
    }

    pub fn validate(&self) -> Result<()> {
        if self
            .project
            .as_deref()
            .is_some_and(|project| project.trim().is_empty())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "who project filter is invalid",
            ));
        }
        Ok(())
    }
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WhoWorker {
    pub agent: String,
    pub generation: i64,
    /// True only on the row owned by the calling principal. Set
    /// server-side from the authenticated identity, so `swarm who`
    /// answers "which one am I" without trusting client state.
    #[serde(default)]
    pub is_self: bool,
    pub state: AgentState,
    /// True for a private chat Agent, which carries no project. Mirrors
    /// AgentSummary chat handling: projectless rows are valid only for chats.
    #[serde(default)]
    pub chat: bool,
    pub project: String,
    #[serde(deserialize_with = "nullable")]
    pub workspace: Option<String>,
    pub singly_owned: bool,
    pub git_available: bool,
    pub attribution_complete: bool,
    pub edits_truncated: bool,
    pub attributed_edits: Vec<String>,
    pub dirty: Vec<String>,
    pub committed_paths: Vec<String>,
    #[serde(deserialize_with = "nullable")]
    pub base_oid: Option<String>,
    pub claims: Vec<ClaimView>,
    pub recent_history: Vec<GitCommit>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WhoSharedWorkspace {
    pub workspace: String,
    pub agents: Vec<String>,
    pub dirty: Vec<String>,
}

/// A Task commit whose exact object was read back from Git and whose trailers
/// match the retained Task and generation identity.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WhoTaskCommit {
    pub task: String,
    pub project: String,
    /// Project-relative paths included in the Task's authorized write scope.
    pub scope: Vec<String>,
    pub commits: Vec<WhoTaskCommitEvidence>,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WhoTaskCommitEvidence {
    pub generation: i64,
    pub commit: GitCommit,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WhoAttempt {
    pub project: String,
    pub task: String,
    pub rev: i64,
    pub r#gen: i64,
    pub attempt_id: String,
    pub route: String,
    pub changed_paths: Vec<String>,
    pub paths_complete: bool,
}

#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WhoResponse {
    pub workers: Vec<WhoWorker>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attempts: Vec<WhoAttempt>,
    pub shared: Vec<WhoSharedWorkspace>,
    #[serde(default)]
    pub task_commits: Vec<WhoTaskCommit>,
    pub truncated: bool,
}
