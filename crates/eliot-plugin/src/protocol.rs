use eliot_core::ErrorCode;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

pub use eliot_core::limits::{
    MAX_COMMAND_ID_BYTES, MAX_CREDENTIAL_BYTES, MAX_EVENT_BYTES, MAX_FRAME_BYTES, MAX_TEXT_BYTES,
};
pub use eliot_core::rpc::{RpcError, RpcRequest, RpcResponse};
pub use eliot_core::{AgentStartParams, NativeStoreBinding, ProfileStoreResult};
use eliot_core::{ContextItem, Error, SessionUsage};

/// Version 1 of the local adapter connection. The unqualified legacy name
/// denotes minor 0 and is also the family name in a range offer.
pub const PLUGIN_PROTOCOL: &str = "eliot-plugin/1";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PluginProtocolRange {
    pub min: u16,
    pub max: u16,
}

impl PluginProtocolRange {
    fn select(self, offered: Self) -> eliot_core::Result<PluginProtocolVersion> {
        let min = offered.min.max(self.min);
        let max = offered.max.min(self.max);
        if min > max {
            return Err(unsupported_plugin_protocol());
        }
        Ok(PluginProtocolVersion(max))
    }
}

pub const PLUGIN_PROTOCOL_RANGE: PluginProtocolRange = PluginProtocolRange { min: 0, max: 0 };

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PluginProtocolVersion(u16);

impl PluginProtocolVersion {
    fn parse(wire: &str) -> eliot_core::Result<Self> {
        if wire == PLUGIN_PROTOCOL {
            return Ok(Self(0));
        }
        let minor = wire
            .strip_prefix(PLUGIN_PROTOCOL)
            .and_then(|suffix| suffix.strip_prefix('.'))
            .ok_or_else(unsupported_plugin_protocol)?;
        let version = minor
            .parse::<u16>()
            .ok()
            .filter(|version| version.to_string() == minor)
            .ok_or_else(unsupported_plugin_protocol)?;
        Ok(Self(version))
    }

    fn wire_name(self) -> String {
        if self.0 == 0 {
            PLUGIN_PROTOCOL.to_owned()
        } else {
            format!("{PLUGIN_PROTOCOL}.{}", self.0)
        }
    }
}

fn unsupported_plugin_protocol() -> Error {
    Error::new(
        ErrorCode::UnsupportedProtocolVersion,
        "No compatible local plugin protocol revision",
    )
}

pub fn validate_plugin_protocol(wire: &str) -> eliot_core::Result<()> {
    let selected = PluginProtocolVersion::parse(wire)?;
    if !(PLUGIN_PROTOCOL_RANGE.min..=PLUGIN_PROTOCOL_RANGE.max).contains(&selected.0) {
        return Err(unsupported_plugin_protocol());
    }
    Ok(())
}

/// Live session usage sample sent to the bound daemon source without adding a
/// native event row. `turn_id` is an optional source authority check only;
/// the usage snapshot remains session scoped.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct SessionUsageSampleRequest {
    pub agent_id: String,
    pub generation: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub usage: SessionUsage,
}

impl SessionUsageSampleRequest {
    pub fn validate(&self) -> eliot_core::Result<()> {
        if self.agent_id.trim().is_empty()
            || self.generation < 1
            || self
                .turn_id
                .as_deref()
                .is_some_and(|turn_id| turn_id.trim().is_empty() || turn_id.len() > 256)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "session usage sample binding is invalid",
            ));
        }
        self.usage.validate()
    }
}

/// Positive response after the host accepts the sample.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionUsageSampleAck {
    pub accepted: bool,
}

pub(crate) fn empty_object() -> Value {
    Value::Object(Map::new())
}

/// A decoded frame on Eliot's private host/plugin connection.
pub enum PrivateIncoming {
    Request(RpcRequest),
    Response(RpcResponse),
}

/// Grammar failures, mapped to errors by each end of the private connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeErrorKind {
    InvalidJson,
    NotObject,
    InvalidVersion,
    InvalidRequest,
    InvalidRequestParams,
    InvalidResponse,
}

/// Decode the private protocol grammar, without transport or error policy.
pub fn decode_private_frame(line: &str) -> Result<PrivateIncoming, DecodeErrorKind> {
    let value: Value = serde_json::from_str(line).map_err(|_| DecodeErrorKind::InvalidJson)?;
    let object = value.as_object().ok_or(DecodeErrorKind::NotObject)?;
    if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Err(DecodeErrorKind::InvalidVersion);
    }

    if object.contains_key("method") {
        let request: RpcRequest =
            serde_json::from_value(value).map_err(|_| DecodeErrorKind::InvalidRequest)?;
        if !valid_private_id(&request.id) || !request.params.is_object() {
            return Err(DecodeErrorKind::InvalidRequestParams);
        }
        Ok(PrivateIncoming::Request(request))
    } else {
        let response: RpcResponse =
            serde_json::from_value(value).map_err(|_| DecodeErrorKind::InvalidResponse)?;
        if !valid_private_id(&response.id) {
            return Err(DecodeErrorKind::InvalidResponse);
        }
        Ok(PrivateIncoming::Response(response))
    }
}

pub fn valid_private_id(id: &Value) -> bool {
    id.is_null() || id.is_string() || id.is_number()
}

/// Encoding failures, mapped to errors by each end of the private connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EncodeErrorKind {
    Unencodable,
    TooLarge,
}

/// Encode the private protocol grammar, without transport or error policy.
pub fn encode_private_frame<T: Serialize>(message: &T) -> Result<String, EncodeErrorKind> {
    let encoded = serde_json::to_string(message).map_err(|_| EncodeErrorKind::Unencodable)?;
    if encoded.len().saturating_add(1) > MAX_FRAME_BYTES {
        return Err(EncodeErrorKind::TooLarge);
    }
    Ok(encoded)
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct PluginManifest {
    pub name: String,
    pub version: String,
    pub protocol: String,
    pub available: bool,
    pub mode: String,
    pub verbs: Vec<String>,
    pub child_verbs: Vec<String>,
    pub features: ManifestFeatures,
    pub sources: BTreeMap<String, BTreeMap<String, String>>,
    pub proxy: String,
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct ManifestFeatures {
    pub start_requires_input: bool,
    pub native_children: bool,
    #[serde(default)]
    pub discover: bool,
    #[serde(default)]
    pub observe: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub task_live_edits: bool,
}

impl PluginManifest {
    /// The manifest of a per-Agent native adapter: protocol `eliot-plugin/1`,
    /// available, no child verbs. Each adapter passes its own name, package
    /// version, verbs, features, sources and proxy.
    pub fn per_agent(
        name: &str,
        version: &str,
        verbs: &[&str],
        features: ManifestFeatures,
        sources: BTreeMap<String, BTreeMap<String, String>>,
        proxy: &str,
    ) -> Self {
        Self {
            name: name.to_owned(),
            version: version.to_owned(),
            protocol: PLUGIN_PROTOCOL.to_owned(),
            available: true,
            mode: "per_agent".to_owned(),
            verbs: verbs.iter().map(|verb| (*verb).to_owned()).collect(),
            child_verbs: Vec::new(),
            features,
            sources,
            proxy: proxy.to_owned(),
        }
    }

    pub fn with_protocol(mut self, selected: PluginProtocolVersion) -> Self {
        self.protocol = selected.wire_name();
        self
    }

    /// Validate the selected wire revision independently of the adapter's
    /// package release version. Prereleases and build metadata are allowed.
    pub fn validate_version(&self) -> eliot_core::Result<()> {
        validate_plugin_protocol(&self.protocol)?;
        semver::Version::parse(&self.version).map_err(|_| {
            Error::new(
                ErrorCode::Unsupported,
                "Plugin manifest version must be a semantic package version",
            )
        })?;
        Ok(())
    }
}

/// One stream-family source map: every listed family streams.
pub fn stream_sources(families: &[&str]) -> BTreeMap<String, String> {
    families
        .iter()
        .map(|family| ((*family).to_owned(), "stream".to_owned()))
        .collect()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileStoreParams {
    pub profile: Value,
    pub target_environment: Value,
    pub workspace: String,
}

/// `native.archive`: delete or archive exactly one retained native session
/// of a terminal Swarm-created Agent through a dedicated reader instance
/// with no turn and no inference. The daemon owns cleanup policy; the plugin
/// only maps the harness's documented native call (Codex `thread/archive`,
/// OpenCode `DELETE /api/session/{id}`). Raw store files are never touched.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeArchiveParams {
    pub profile: Value,
    pub native_ref: String,
    /// Request the exact transitive native subtree in session presence.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub subtree_inventory: bool,
    /// Exact descendants authorized for a recursive OpenCode archive.
    /// `Some(vec![])` authorizes the root only; `None` grants no subtree
    /// authorization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_descendants: Option<Vec<String>>,
    /// Evidence already settled by this apply. A reappearing ID is a conflict.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub confirmed_absent: Vec<String>,
    /// Read-only verification of an already retired, empty legacy store.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub verify_retired_store: bool,
    /// Prepared environment for a workspace-bound reader or retained store
    /// selectors for a store-bound reader.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_environment: Option<Value>,
    /// The Agent whose frozen store the reader must prove it serves before
    /// the delete. Required by harnesses whose sessions live in a per-Agent
    /// store (OpenCode); Codex pins its store through the frozen binding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// The frozen native scope recorded with the session. The reader proves
    /// its served store derives this exact scope before the delete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_scope: Option<String>,
    /// The Agent workspace the per-Agent server binds its directory context
    /// to (OpenCode). Absent for harnesses without a directory-bound server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetiredNativeStore {
    pub path: std::path::PathBuf,
    pub shared: bool,
}

/// `native.delete` targets one retained session of a terminal Swarm-created
/// Agent through a dedicated reader with no turn or inference. Codex
/// `thread/delete` can also remove spawned descendants. The reader reports
/// witnessed references in [`NativeDeleteEvidence`] for cleanup settlement.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeDeleteParams {
    pub profile: Value,
    pub native_ref: String,
    /// Prepared environment for a workspace-bound reader or retained store
    /// selectors for a store-bound reader.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_environment: Option<Value>,
    /// The Agent whose frozen store the reader must prove it serves before
    /// the delete. Required by harnesses whose sessions live in a per-Agent
    /// store (OpenCode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// The frozen native scope recorded with the session. The reader proves
    /// its served store derives this exact scope before the delete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_scope: Option<String>,
    /// The Agent workspace the per-Agent server binds its directory context
    /// to (OpenCode). Absent for harnesses without a directory-bound server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
}

/// Witnessed native delete effects. A partial result keeps the root
/// unsettled while preserving individually confirmed retained references.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeDeleteEvidence {
    pub deleted: bool,
    pub deleted_native_refs: Vec<String>,
}

/// Bind an archived-session fact and the subsequent native operations to the
/// still-owned start attempt. This binding is also the unarchive acknowledgement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivedResumeBinding {
    pub agent_id: String,
    pub generation: i64,
    pub command_id: String,
    pub native_ref: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(
    tag = "state",
    content = "binding",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum AgentStartBlocker {
    NativeSessionArchived(ArchivedResumeBinding),
}

/// Read the terminal outcome for one native turn, with no vendor write.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeTurnEvidenceRequest {
    pub native_scope: String,
    pub native_ref: String,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detector_op_id: Option<String>,
    pub profile: Value,
    pub target_environment: Value,
}

/// One catalogue phase per owned reader lifetime. OpenCode's native CLI uses
/// separate commands for ids and metadata. The host closes each family before
/// starting the next phase. Other harnesses use the default complete inventory.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelListParams {
    pub profile: Value,
    #[serde(default)]
    pub target_environment: Option<Value>,
    #[serde(default)]
    pub workspace: Option<String>,
    #[serde(default)]
    pub part: ModelListPart,
    /// Check the frozen profile's selected program against the exact model.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub qualify_cyber_access_program: bool,
}

/// Host-owned scratch subtree for OpenCode's short-lived reader credentials.
pub const MODEL_READER_DIR: &str = "model-catalogue";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelListPart {
    #[default]
    Models,
    /// OpenCode model names and variants for the exact ids on the models phase.
    Variants,
}

/// Normalized catalogue rows from either metadata reader. Vendor formats
/// are decoded in the adapter before this private protocol boundary.
pub struct ModelCatalogue {
    pub models: Vec<eliot_core::api::HarnessModelEntry>,
    pub default: Option<String>,
    pub provenance: &'static str,
    pub degraded: bool,
}

impl ModelCatalogue {
    pub fn decode(
        mut value: Value,
        session: Option<&AgentModelsParams>,
    ) -> eliot_core::Result<Self> {
        let mut degraded = false;
        let provenance = if let Some(binding) = session {
            if value["provenance"] != "session"
                || value["agent_id"].as_str() != Some(binding.agent_id.as_str())
                || value["generation"].as_i64() != Some(binding.generation)
            {
                return Err(Error::new(
                    ErrorCode::SourceIntegrity,
                    "plugin session catalogue did not bind to the requested live Agent generation",
                ));
            }
            "session"
        } else {
            match value["provenance"].as_str() {
                Some("preview") => "preview",
                Some("session") => {
                    return Err(Error::new(
                        ErrorCode::SourceIntegrity,
                        "dedicated model reader returned session provenance",
                    ));
                }
                Some("canonical") => "canonical",
                _ => {
                    degraded = value.get("provenance").is_some();
                    "canonical"
                }
            }
        };
        let default = match value.get_mut("default").map(Value::take) {
            Some(Value::String(text)) if session.is_none() => {
                Some(text).filter(|text| !text.trim().is_empty())
            }
            None | Some(Value::Null) => None,
            Some(_) => {
                degraded = true;
                None
            }
        };
        let Some(Value::Array(rows)) = value.get_mut("models").map(Value::take) else {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "plugin catalogue is malformed",
            ));
        };
        let max = eliot_core::api::harness::MAX_HARNESS_MODELS;
        if rows.len() > max {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                format!("plugin catalogue exceeds {max} entries"),
            ));
        }
        let row_count = rows.len();
        let models: Vec<_> = rows
            .into_iter()
            .filter_map(|row| catalogue_row(row, &mut degraded))
            .collect();
        Ok(Self {
            degraded: degraded || models.len() != row_count,
            models,
            default,
            provenance,
        })
    }
}

fn catalogue_row(
    mut value: Value,
    degraded: &mut bool,
) -> Option<eliot_core::api::HarnessModelEntry> {
    use eliot_core::api::harness::{MAX_HARNESS_MODEL_ID_BYTES, native_model_display_name};

    let row = value.as_object_mut()?;
    let id = row.get("id")?.as_str()?;
    if id.trim().is_empty()
        || id.len() > MAX_HARNESS_MODEL_ID_BYTES
        || id.chars().any(char::is_control)
    {
        return None;
    }
    row.remove("source");
    let fields = row.len();
    row.retain(|key, field| match key.as_str() {
        "default" => field.is_boolean(),
        "display_name" => {
            field.is_null() || field.as_str().and_then(native_model_display_name).is_some()
        }
        "default_effort" => field.is_null() || field.is_string(),
        "efforts" => {
            field.is_null()
                || field
                    .as_array()
                    .is_some_and(|values| values.iter().all(Value::is_string))
        }
        _ => true,
    });
    *degraded |= row.len() != fields;
    serde_json::from_value(value).ok()
}

#[derive(Serialize)]
#[serde(tag = "provenance", rename = "session")]
pub struct AgentModelCatalogue {
    #[serde(flatten)]
    pub binding: AgentModelsParams,
    pub models: Vec<eliot_core::api::HarnessModelEntry>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoverParams {
    pub profile: Value,
    pub target_environment: Value,
    #[serde(default)]
    pub native_scope: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub archived: bool,
    pub limit: usize,
}

#[derive(Deserialize)]
pub struct InitializeParams {
    pub protocol: String,
    #[serde(default)]
    pub protocol_range: Option<PluginProtocolRange>,
    pub credential: String,
    pub instance_dir: String,
    #[serde(default)]
    pub store_root: Option<String>,
    #[serde(default = "empty_object")]
    pub config: Value,
}

impl InitializeParams {
    /// Select the highest shared minor before accepting initialization. A
    /// peer without a range offers only the revision named in `protocol`.
    pub fn select_protocol(&self) -> eliot_core::Result<PluginProtocolVersion> {
        let requested = PluginProtocolVersion::parse(&self.protocol)?;
        let offered = match self.protocol_range {
            Some(range) if self.protocol == PLUGIN_PROTOCOL => range,
            Some(_) => return Err(unsupported_plugin_protocol()),
            None => PluginProtocolRange {
                min: requested.0,
                max: requested.0,
            },
        };
        PLUGIN_PROTOCOL_RANGE.select(offered)
    }
}

pub use eliot_core::CommandVerb as AgentCommandVerb;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AgentCommandParams {
    pub agent_id: String,
    pub generation: i64,
    pub command_id: String,
    pub verb: AgentCommandVerb,
    /// Daemon-authorized Owner interrupt of this controlled native session.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub owner_control: bool,
    #[serde(default = "empty_object")]
    pub args: Value,
    #[serde(default)]
    pub turn_id: Option<String>,
    #[serde(default)]
    pub request_id: Option<String>,
    /// FIFO `next_input` items claimed for this send. Empty (omitted) when none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context: Vec<ContextItem>,
    /// Effective model for this `send`, resolved by the daemon from the
    /// command's retained configuration revision. `None` when no
    /// `configure` overlay applies; the plugin then uses its session values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_override: Option<String>,
    /// Effective effort for this `send`, resolved like `model_override`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_override: Option<String>,
    /// Configuration revision the send runs under. Present exactly when the
    /// overrides above apply, so the plugin can echo it in its response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_revision: Option<i64>,
}

impl AgentCommandParams {
    pub fn input_text(&self) -> Option<&str> {
        Some(eliot_core::CommandText::read(&self.args)?.text)
    }
}

/// Plugin-initiated system-context callback on the authenticated instance channel.
/// The connection credential binds the Agent generation; the callback carries no identity.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HookEvent {
    /// Native hook point: `before_tool` or `after_tool` (Claude Code), or
    /// `before_model` (OpenCode or Antigravity).
    pub hook: String,
    /// Exact native turn requesting context.
    pub turn_id: String,
    /// Opaque native consumer identity for this callback.
    pub consumer_id: String,
}

/// Synchronous hook response: already-claimed context for this callback only.
/// Empty means no context; a late response is discarded, never replayed.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HookResponse {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context: Vec<ContextItem>,
}

#[derive(Deserialize)]
pub struct AgentStopParams {
    pub agent_id: String,
    pub generation: i64,
    pub command_id: String,
}

#[derive(Deserialize)]
pub struct AgentSnapshotParams {
    pub agent_id: String,
    pub generation: i64,
    pub command_id: String,
    #[serde(default)]
    pub turn_id: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentModelsParams {
    pub agent_id: String,
    pub generation: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObserverAttachParams {
    pub agent_id: String,
    pub generation: i64,
    pub command_id: String,
    pub mode: String,
    pub native_scope: String,
    pub native_ref: String,
    pub profile: Value,
    pub target_environment: Value,
    #[serde(default)]
    pub source_plan: Option<Value>,
    #[serde(default)]
    pub source_state: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObserverSnapshotParams {
    pub agent_id: String,
    pub generation: i64,
    pub native_scope: String,
    pub native_ref: String,
    pub observation: eliot_core::api::ObservationQuery,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObserverDetachParams {
    pub agent_id: String,
    pub generation: i64,
    pub command_id: String,
    pub native_scope: String,
    pub native_ref: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChildParams {
    pub credential: String,
    pub registration: eliot_core::ChildRegistration,
}

/// Maximum encoded bytes of one [`McpHttpReady`] stdout frame (JSON line
/// plus its trailing newline).
pub const MAX_MCP_HTTP_READY_BYTES: usize = 256;

/// Ready frame emitted exactly once on stdout by `swarm mcp --http` after
/// its loopback listener binds. The managed parent reads one line and
/// parses it with [`McpHttpReady::decode_frame`]. Loopback-only: the
/// address must parse as a loopback socket address. This frame proves a
/// local listener, never public tunnel/auth readiness. Address-only by
/// design: the managed parent owns the child PID and already knows the route.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpHttpReady {
    /// Actual bound address, e.g. `127.0.0.1:4317`.
    pub address: String,
}

impl McpHttpReady {
    pub fn validate(&self) -> eliot_core::Result<()> {
        let address: std::net::SocketAddr = self.address.parse().map_err(|_| {
            eliot_core::Error::new(
                ErrorCode::Invalid,
                "MCP HTTP ready address is not a socket address",
            )
        })?;
        if !address.ip().is_loopback() {
            return Err(eliot_core::Error::new(
                ErrorCode::Invalid,
                "MCP HTTP ready address is not loopback",
            ));
        }
        Ok(())
    }

    /// Encode the single stdout line, trailing `\n` included.
    pub fn encode_frame(&self) -> eliot_core::Result<String> {
        self.validate()?;
        let mut line = serde_json::to_string(self).map_err(|_| {
            eliot_core::Error::new(
                ErrorCode::Internal,
                "MCP HTTP ready frame cannot be encoded",
            )
        })?;
        line.push('\n');
        if line.len() > MAX_MCP_HTTP_READY_BYTES {
            return Err(eliot_core::Error::new(
                ErrorCode::FrameTooLarge,
                "MCP HTTP ready frame exceeds its bound",
            ));
        }
        Ok(line)
    }

    /// Decode one stdout line; a trailing newline is tolerated.
    pub fn decode_frame(line: &str) -> eliot_core::Result<Self> {
        let line = line.strip_suffix('\n').unwrap_or(line);
        if line.len() > MAX_MCP_HTTP_READY_BYTES {
            return Err(eliot_core::Error::new(
                ErrorCode::FrameTooLarge,
                "MCP HTTP ready frame exceeds its bound",
            ));
        }
        let ready: Self = serde_json::from_str(line).map_err(|_| {
            eliot_core::Error::new(ErrorCode::Invalid, "MCP HTTP ready frame is malformed")
        })?;
        ready.validate()?;
        Ok(ready)
    }
}

/// Private metadata-only quota request; never logged or persisted.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuotaReadParams {
    pub profile: Value,
    #[serde(default = "empty_object")]
    pub environment: Value,
}
