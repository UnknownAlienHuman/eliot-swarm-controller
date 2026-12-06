//! Bounded discovery DTOs and redacted request decoding, shared with the Router.
use crate::{Error, Result};
use schemars::{JsonSchema, generate::SchemaSettings};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

/// A custom `nullable` deserializer requires the key while accepting JSON null.
/// Preserve both facts instead of treating Rust Option as an optional key.
pub struct RequiredNullable<T>(std::marker::PhantomData<T>);

impl<T: JsonSchema> JsonSchema for RequiredNullable<T> {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        format!("RequiredNullable_{}", T::schema_name()).into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        <Option<T>>::json_schema(generator)
    }

    fn inline_schema() -> bool {
        true
    }
}

pub const MAX_METHOD_PAGE: usize = 50;
pub const MAX_METHOD_SCHEMA_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MethodsRequest {
    /// Case-sensitive substring of the canonical name or summary (at most 128 bytes).
    #[serde(default)]
    #[schemars(length(max = 128), extend("x-maxBytes" = 128))]
    pub query: Option<String>,
    /// Continue after the last canonical name returned by this same selection.
    #[serde(default)]
    #[schemars(length(max = 128), extend("x-maxBytes" = 128))]
    pub after: Option<String>,
    /// Page size, 1..=50; default 20.
    #[serde(default)]
    #[schemars(range(min = 1, max = 50))]
    pub limit: Option<usize>,
    /// Include one-line method summaries.
    #[serde(default)]
    pub full: bool,
}

impl MethodsRequest {
    pub fn validate(&self) -> Result<()> {
        if self.query.as_ref().is_some_and(|s| s.len() > 128) {
            return Err(Error::invalid_field(
                "params.query",
                "string of at most 128 bytes",
            ));
        }
        if self.after.as_ref().is_some_and(|s| s.len() > 128) {
            return Err(Error::invalid_field(
                "params.after",
                "canonical method name of at most 128 bytes",
            ));
        }
        if !(1..=MAX_METHOD_PAGE).contains(&self.limit.unwrap_or(20)) {
            return Err(Error::invalid_field(
                "params.limit",
                "integer from 1 through 50",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MethodHelpRequest {
    /// Canonical API method, for example mail.send (CLI aliases are not methods).
    #[schemars(length(min = 1, max = 128), pattern(r"\S"), extend("x-maxBytes" = 128, "x-nonBlank" = true))]
    pub method: String,
    /// When true, include the full request/response JSON Schemas. Default
    /// compact help carries the request field list, one example and limits.
    #[serde(default)]
    pub full: Option<bool>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct IdentityRequest {}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProjectGetRequest {
    /// Nonempty project registration id.
    #[schemars(length(min = 1), pattern(r"\S"), extend("x-nonBlank" = true))]
    pub id: String,
    /// Include a marker when Git metadata is refreshing.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub include_git_state: bool,
}

/// Empty request for clients using the original list reply.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProjectListRequest {}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProjectListViewRequest {
    /// Include a marker when Git metadata is refreshing.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub include_git_state: bool,
}

impl MethodHelpRequest {
    pub fn validate(&self) -> Result<()> {
        if self.method.trim().is_empty() || self.method.len() > 128 {
            return Err(Error::invalid_field(
                "params.method",
                "canonical method name of 1..128 bytes",
            ));
        }
        Ok(())
    }
}

impl ProjectGetRequest {
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() {
            return Err(Error::invalid_field(
                "params.id",
                "nonblank project registration id",
            ));
        }
        Ok(())
    }
}

impl IdentityRequest {
    pub fn validate(&self) -> Result<()> {
        Ok(())
    }
}
impl ProjectListRequest {
    pub fn validate(&self) -> Result<()> {
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, JsonSchema)]
pub struct MethodSummary {
    pub method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

#[derive(Clone, Debug, Serialize, JsonSchema)]
pub struct MethodsResponse {
    pub methods: Vec<MethodSummary>,
    pub next: Option<String>,
}

#[derive(Clone, Debug, Serialize, JsonSchema)]
pub struct MethodHelpResponse {
    pub method: String,
    pub summary: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub cli_aliases: Vec<String>,
    /// Sorted compact request field descriptors (`name (required|optional):
    /// type [bounds] - documented constraints`), derived from the request
    /// DTO schema. Compact help carries these instead of the full JSON
    /// Schemas.
    pub fields: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_schema: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_schema: Option<Value>,
    pub example: Value,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub mutation_id: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,
    pub limits: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unsupported: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct IdentityResponse {
    pub principal: String,
    pub agent_id: Option<String>,
    pub generation: Option<i64>,
    pub allowed_scopes: Vec<String>,
    pub limits: String,
}

pub fn request_schema<T: JsonSchema>() -> Value {
    serde_json::to_value(
        SchemaSettings::draft2020_12()
            .for_deserialize()
            .into_generator()
            .into_root_schema_for::<T>(),
    )
    .unwrap_or(Value::Bool(false))
}

pub fn response_schema<T: JsonSchema>() -> Value {
    serde_json::to_value(
        SchemaSettings::draft2020_12()
            .for_serialize()
            .into_generator()
            .into_root_schema_for::<T>(),
    )
    .unwrap_or(Value::Bool(false))
}

/// Decode a daemon reply at the client's API boundary. Additive members in a
/// known object can be skipped. This does not run on requests or Store records.
pub fn decode_reply<T: DeserializeOwned>(name: &str, value: &mut Value) -> serde_json::Result<T> {
    decode_reply_with_schema(value, || method(name).map(|method| (method.output)()))
}

/// Decode a known payload inside a daemon reply or event envelope. The
/// transport leaves opaque data intact until a consumer identifies its type.
pub fn decode_reply_payload<T: DeserializeOwned + JsonSchema>(
    value: &mut Value,
) -> serde_json::Result<T> {
    decode_reply_with_schema(value, || Some(response_schema::<T>()))
}

fn decode_reply_with_schema<T: DeserializeOwned>(
    value: &mut Value,
    schema: impl FnOnce() -> Option<Value>,
) -> serde_json::Result<T> {
    match T::deserialize(&*value) {
        Ok(reply) => Ok(reply),
        Err(error) => {
            if let Some(schema) = schema()
                && discard_reply_extensions(&schema, &schema, value)
            {
                return T::deserialize(&*value);
            }
            Err(error)
        }
    }
}

/// Follow every unique union branch at this value. Nullable enum schemas
/// contain both an outer null union and the enum's own union. A flattened
/// enum shares the value with fields declared on the enclosing object.
fn reply_shape<'a>(
    root: &'a Value,
    mut schema: &'a Value,
    value: &Value,
) -> Option<(&'a Value, Vec<&'a Value>)> {
    let mut wrappers = Vec::new();
    for _ in 0..8 {
        schema = resolve(root, schema);
        let Some(variants) = schema.get("oneOf").or_else(|| schema.get("anyOf")) else {
            return Some((schema, wrappers));
        };
        wrappers.push(schema);
        let mut matches = variants
            .as_array()?
            .iter()
            .map(|variant| resolve(root, variant))
            .filter(|variant| reply_variant_matches(root, variant, value));
        schema = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
    }
    None
}

/// Walk the shapes emitted by the DTO schema generator. Keep open maps and
/// opaque payloads intact, and do not guess which enum variant was sent.
fn discard_reply_extensions(root: &Value, schema: &Value, value: &mut Value) -> bool {
    let Some((variant, wrappers)) = reply_shape(root, schema, value) else {
        return false;
    };
    let mut changed = false;
    if let Some(object) = value.as_object_mut() {
        let shape = wrappers.iter().copied().chain(std::iter::once(variant));
        let additional = shape
            .clone()
            .find_map(|schema| schema.get("additionalProperties"));
        // An omitted additionalProperties does not describe a map. Project a
        // known object onto its members even when its generated schema is open.
        // Flattened objects share members across the selected shape, and manual
        // deserializers can reject extensions that their schema allowed.
        let known_object = shape
            .clone()
            .any(|schema| schema.get("properties").is_some());
        let preserve_extensions = match additional {
            Some(Value::Bool(false)) => false,
            Some(_) => true,
            None => !known_object,
        };
        object.retain(|key, item| {
            let property = shape
                .clone()
                .find_map(|schema| schema.get("properties")?.get(key));
            if let Some(property) = property {
                changed |= discard_reply_extensions(root, property, item);
            } else if !preserve_extensions {
                changed = true;
                return false;
            } else if let Some(additional) = additional.filter(|node| node.is_object()) {
                changed |= discard_reply_extensions(root, additional, item);
            }
            true
        });
    } else if let Some(items) = value.as_array_mut() {
        let prefix = variant.get("prefixItems").and_then(Value::as_array);
        for (index, item) in items.iter_mut().enumerate() {
            if let Some(item_schema) = prefix
                .and_then(|prefix| prefix.get(index))
                .or_else(|| variant.get("items"))
            {
                changed |= discard_reply_extensions(root, item_schema, item);
            }
        }
    }
    changed
}

fn reply_variant_matches(root: &Value, schema: &Value, value: &Value) -> bool {
    let matches_literal = |schema: &Value, value: &Value| {
        schema.get("const").is_none_or(|tag| tag == value)
            && schema
                .get("enum")
                .and_then(Value::as_array)
                .is_none_or(|tags| tags.contains(value))
    };
    let matches_type = |kind: &str| match kind {
        "null" => value.is_null(),
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        "number" | "integer" => value.is_number(),
        _ => false,
    };
    let type_matches = match schema.get("type") {
        Some(Value::String(kind)) => matches_type(kind),
        Some(Value::Array(kinds)) => kinds.iter().filter_map(Value::as_str).any(matches_type),
        _ => true,
    };
    if schema == &Value::Bool(false) || !type_matches || !matches_literal(schema, value) {
        return false;
    }
    let Some(object) = value.as_object() else {
        return schema.get("properties").is_none();
    };
    if schema
        .get("required")
        .and_then(Value::as_array)
        .is_some_and(|fields| {
            fields
                .iter()
                .filter_map(Value::as_str)
                .any(|field| !object.contains_key(field))
        })
    {
        return false;
    }
    schema
        .get("properties")
        .and_then(Value::as_object)
        .is_none_or(|properties| {
            properties.iter().all(|(name, property)| {
                object
                    .get(name)
                    .is_none_or(|item| matches_literal(resolve(root, property), item))
            })
        })
}

/// Never forward serde's raw message: unknown keys/variants and invalid values
/// can contain credentials. Only schema-owned field names and numeric indices
/// enter the error, and the expectation comes from the DTO's schema.
pub fn decode_params<T: DeserializeOwned + JsonSchema>(params: Value) -> Result<T> {
    decode_params_at(params, "params")
}

/// Decode a nested DTO at its caller-owned wire path. The root must be a
/// static field path (plus bounded array indices), never rejected input.
pub fn decode_params_at<T: DeserializeOwned + JsonSchema>(params: Value, root: &str) -> Result<T> {
    serde_path_to_error::deserialize(params).map_err(|error| {
        let schema = request_schema::<T>();
        let mut node = &schema;
        let mut path = root.to_owned();
        let mut unknown_field = false;
        for segment in error.path() {
            node = resolve(&schema, node);
            match segment {
                serde_path_to_error::Segment::Map { key } => {
                    let Some(child) = node.get("properties").and_then(|p| p.get(key)) else {
                        unknown_field = true;
                        break;
                    };
                    path.push('.');
                    path.push_str(key);
                    node = child;
                }
                serde_path_to_error::Segment::Seq { index } => {
                    let Some(child) = node.get("items") else {
                        break;
                    };
                    path.push_str(&format!("[{index}]"));
                    node = child;
                }
                _ => break,
            }
        }
        // Serde reports a missing field at its parent. Accept the extracted
        // name only if it is a literal property owned by that DTO.
        let message = error.inner().to_string();
        unknown_field |= message.starts_with("unknown field `");
        if let Some(field) = message
            .strip_prefix("missing field `")
            .and_then(|s| s.strip_suffix('`'))
        {
            node = resolve(&schema, node);
            if let Some(child) = node.get("properties").and_then(|p| p.get(field)) {
                path.push('.');
                path.push_str(field);
                node = child;
            }
        }
        node = resolve(&schema, node);
        if unknown_field {
            path.push_str(".<unknown-field>");
            return Error::invalid_field_schema(path, unknown_field_expectation(node));
        }
        let mut expectation = serde_json::Map::new();
        for key in [
            "type",
            "enum",
            "minimum",
            "maximum",
            "description",
            "anyOf",
            "oneOf",
            "minItems",
            "maxItems",
            "minLength",
            "maxLength",
            "pattern",
            "x-maxBytes",
            "x-maxEncodedBytes",
        ] {
            if let Some(value) = node.get(key) {
                expectation.insert(key.to_owned(), value.clone());
            }
        }
        if expectation.is_empty() {
            expectation.insert(
                "description".to_owned(),
                json!("Use api.help for the field constraints."),
            );
        }
        Error::invalid_field_schema(path, Value::Object(expectation))
    })
}

fn unknown_field_expectation(node: &Value) -> Value {
    let mut expectation = json!({"type": "object", "additionalProperties": false});
    if let Some(properties) = node.get("properties").and_then(Value::as_object) {
        let required = node
            .get("required")
            .and_then(Value::as_array)
            .map_or(&[][..], Vec::as_slice);
        let allowed_fields = bounded_field_names(properties.keys().map(String::as_str));
        let required_fields = bounded_field_names(required.iter().filter_map(Value::as_str));
        if allowed_fields.len() < properties.len() || required_fields.len() < required.len() {
            expectation["fields_truncated"] = Value::Bool(true);
        }
        expectation["allowed_fields"] = json!(allowed_fields);
        expectation["required"] = json!(required_fields);
    }
    expectation
}

fn bounded_field_names<'a>(names: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
    // Leave room for both lists and the surrounding fragment within the 512-byte limit.
    names
        .scan(192_usize, |remaining, name| {
            *remaining = remaining.checked_sub(json!(name).to_string().len() + 1)?;
            Some(name)
        })
        .collect()
}

fn resolve<'a>(root: &'a Value, mut node: &'a Value) -> &'a Value {
    // Schemars uses local refs; cap traversal even for recursive DTOs.
    for _ in 0..8 {
        let Some(reference) = node
            .get("$ref")
            .and_then(Value::as_str)
            .and_then(|s| s.strip_prefix('#'))
        else {
            break;
        };
        let Some(target) = root.pointer(reference) else {
            break;
        };
        node = target;
    }
    node
}

/// Principal classes used for the method-level admission check. A handler
/// still checks the authenticated identity against the requested resource.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MethodPrincipal {
    Owner,
    RemoteManager,
    Swarm,
    MemoryInference,
    Agent,
    Attempt,
}

pub struct Method {
    pub name: &'static str,
    pub summary: &'static str,
    pub mutates: bool,
    pub principals: &'static [MethodPrincipal],
    pub remote: bool,
    pub deadline_s: u64,
    pub handler: MethodHandler,
    pub input: fn() -> Value,
    pub output: fn() -> Value,
    pub example: fn() -> Value,
    carries_id: std::sync::OnceLock<bool>,
}

#[doc(hidden)]
const EXAMPLE_ID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
#[doc(hidden)]
const EXAMPLE_HARNESS: &str = crate::api::harness::SUPPORTED_HARNESSES[0];
#[doc(hidden)]
const EXAMPLE_SWITCH_HARNESS: &str = crate::api::harness::SUPPORTED_HARNESSES[4];

/// The callback receives the same declarations for Core metadata and the
/// daemon's typed dispatch. Wire names belong to this registry.
#[macro_export]
macro_rules! swarm_methods {
    ($callback:ident $(, $context:tt)*) => {
        $callback! {
            $($context,)*

            AuthLogin: "auth.login", $crate::api::auth_login::AuthLoginRequest => $crate::api::auth_login::AuthLoginResponse,
                true, [Owner], false, 30, direct auth_login(request),
                "Request the vendor sign-in console from the local Owner desktop.", {"harness":$crate::api::discovery::EXAMPLE_HARNESS};
            AuthDesktopPoll: "auth.desktop.poll", $crate::api::auth_login::AuthDesktopPollRequest => $crate::api::auth_login::AuthDesktopPollResponse,
                false, [Owner], false, 30, direct auth_desktop_poll(request),
                "Read pending vendor sign-in work from the interactive desktop.", {};
            AuthDesktopClaim: "auth.desktop.claim", $crate::api::auth_login::AuthDesktopClaimRequest => $crate::api::auth_login::AuthDesktopClaimResponse,
                true, [Owner], false, 30, direct auth_desktop_claim(request),
                "Claim one exact vendor sign-in attempt from the interactive desktop.", {"harness":$crate::api::discovery::EXAMPLE_HARNESS,"revision":$crate::api::discovery::EXAMPLE_ID};
            AuthDesktopReport: "auth.desktop.report", $crate::api::auth_login::AuthDesktopReportRequest => $crate::api::auth_login::AuthDesktopReportResponse,
                true, [Owner], false, 30, direct auth_desktop_report(request),
                "Report only vendor sign-in status or exact console lifecycle from the interactive desktop.", {"harness":$crate::api::discovery::EXAMPLE_HARNESS,"revision":$crate::api::discovery::EXAMPLE_ID,"state":"signed_in"};
            OwnerInboxAged: "owner.inbox.aged", $crate::api::OwnerInboxRequest => $crate::api::OwnerInboxResponse,
                false, [Owner], false, 30, direct owner_inbox(request, principal, aged),
                "Page Owner decisions waiting more than 24 hours.", {"limit":20};
            BindingList: "binding.list", $crate::api::BindingListRequest => $crate::api::BindingListResponse,
                false, [Owner, Agent], false, 30, direct binding_list(request, principal),
                "Page retained Store task bindings for one Agent generation.", {"agent":"a1","generation":1,"limit":10};
            BindingGet: "binding.get", $crate::api::BindingGetRequest => $crate::api::BindingGetResponse,
                false, [Owner, Agent], false, 30, direct binding_get(request, principal),
                "Read one retained Agent-generation binding's task text, coverage manifest or a numbered source in a pinned revision.", {"agent":"a1","generation":1,"task_command":$crate::api::discovery::EXAMPLE_ID,"section":"manifest"};
            TaskCreate: "task.create", $crate::api::TaskCreateRequest => $crate::api::TaskMutationResponse,
                true, [Owner, RemoteManager], true, 30, direct task_create(request, principal),
                "Commit a new Task definition under a registered Project. Retain the mutation ID for exact replay.", {"id":$crate::api::discovery::EXAMPLE_ID,"definition":{"project_id":"project-1","source_request":"Update the guide.","goal":"Document setup","criteria":["C1: Setup is documented"],"scope":["docs/**"],"kind":"change"}};
            TaskAdopt: "task.adopt", $crate::api::TaskAdoptRequest => $crate::api::TaskAdoptResponse,
                true, [Owner], false, 60, direct task_adopt(request, principal),
                "Admit a released native session as the first Attempt of a direct Task. Replay this request with the same ID to recover the original start ID.", {"id":$crate::api::discovery::EXAMPLE_ID,"route_id":"local-executor","native":{"native_scope":"native:scope","native_ref":"019b070f-0000-7000-8000-000000000001"},"definition":{"project_id":"project-1","source_request":"Finish setup notes.","goal":"Report on setup","criteria":["C1: Include setup instructions"],"kind":"report"}};
            TaskEdit: "task.edit", $crate::api::TaskEditRequest => $crate::api::TaskMutationResponse,
                true, [Owner, RemoteManager], true, 30, direct task_edit(request, principal),
                "Replace a ready, claimed, running, or held Task definition at its expected revision. The definition is complete and keeps its Project.", {"id":$crate::api::discovery::EXAMPLE_ID,"task_id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":1,"definition":{"project_id":"project-1","source_request":"Update the guide.","goal":"Document setup","criteria":["C1: Setup is documented"],"scope":["docs/**"],"kind":"change"}};
            TaskCancel: "task.cancel", $crate::api::TaskCancelRequest => $crate::api::TaskMutationResponse,
                true, [Owner, RemoteManager], true, 30, direct task_cancel(request, principal),
                "Cancel a Task at its expected revision. Retain the mutation ID for exact replay.", {"id":$crate::api::discovery::EXAMPLE_ID,"task_id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":1,"reason":"No longer needed"};
            TaskStop: "task.stop", $crate::api::TaskStopRequest => $crate::api::TaskControlResponse,
                true, [Owner, RemoteManager], true, 30, direct task_stop(request, principal),
                "Pause a Task at its expected revision. Retain the mutation ID for exact replay.", {"id":$crate::api::discovery::EXAMPLE_ID,"task_id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":1,"reason":"Owner pause"};
            TaskResume: "task.resume", $crate::api::TaskResumeRequest => $crate::api::TaskControlResponse,
                true, [Owner, RemoteManager], true, 30, direct task_resume(request, principal),
                "Remove the owner pause from a Task at its expected revision. Retain the mutation ID for exact replay.", {"id":$crate::api::discovery::EXAMPLE_ID,"task_id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":1};
            TaskSteer: "task.steer", $crate::api::TaskSteerRequest => $crate::api::TaskTurnControlReceipt,
                true, [Owner, RemoteManager], true, 40, direct task_steer(request, principal),
                "Steer the exact live turn of the expected Task Attempt. Read the original operation with task.turn_control.get.", {"id":$crate::api::discovery::EXAMPLE_ID,"task_id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":1,"gen":1,"attempt_id":$crate::api::discovery::EXAMPLE_ID,"text":"Focus on the failing check."};
            TaskInterrupt: "task.interrupt", $crate::api::TaskInterruptRequest => $crate::api::TaskTurnControlReceipt,
                true, [Owner, RemoteManager], true, 40, direct task_interrupt(request, principal),
                "Interrupt the exact live turn of the expected Task Attempt. The Task remains eligible to continue.", {"id":$crate::api::discovery::EXAMPLE_ID,"task_id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":1,"gen":1,"attempt_id":$crate::api::discovery::EXAMPLE_ID};
            TaskTurnControlGet: "task.turn_control.get", $crate::api::TaskTurnControlGetRequest => $crate::api::TaskTurnControlReceipt,
                false, [Owner, RemoteManager], true, 10, direct task_turn_control_get(request),
                "Read a Task steer or interrupt by its original operation ID and captured native turn.", {"task_id":$crate::api::discovery::EXAMPLE_ID,"op_id":$crate::api::discovery::EXAMPLE_ID};
            TaskInfraFixed: "task.infra_fixed", $crate::api::TaskInfraFixedRequest => $crate::api::TaskMutationResponse,
                true, [Owner], false, 30, direct task_infra_fixed(request, principal),
                "Confirm that the recorded infrastructure hold was repaired at the expected Task revision.", {"id":$crate::api::discovery::EXAMPLE_ID,"task_id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":1};
            TaskGateGet: "task.gate.get", $crate::api::TaskGateGetRequest => $crate::api::TaskGateGetResponse,
                false, [Owner, RemoteManager], true, 30, direct task_gate_get(request),
                "Read the active owner Gate and its exact subject.", {"task_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV"};
            TaskGateDecide: "task.gate.decide", $crate::api::TaskGateDecisionRequest => $crate::api::TaskMutationResponse,
                true, [Owner, RemoteManager], true, 30, direct task_gate_decide(request, principal),
                "Approve or reject the specified current Task Gate by retained decision id.", {"task_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV","expected_rev":1,"gate_id":"01ARZ3NDEKTSV4RRFFQ69G5FAW"};
            TaskList: "task.list", $crate::api::TaskListRequest => $crate::api::TaskListResponse,
                false, [Owner, RemoteManager], true, 30, direct task_list(request, principal),
                "Page current durable Tasks and their Git export progress.", {"limit":10};
            TaskGet: "task.get", $crate::api::TaskGetRequest => $crate::api::TaskGetResponse,
                false, [Owner, RemoteManager], true, 30, direct task_get(request, principal),
                "Read a current Store Task section with revision and digest-bound paging. The Owner can read plan or plan:<proposal_id> for retained proposal and replay receipts.", {"task_id":$crate::api::discovery::EXAMPLE_ID,"section":"task.md"};
            TaskManagerStart: "task.manager.start", $crate::api::TaskManagerStartRequest => $crate::api::TaskManagerStartResponse,
                true, [Owner, Agent, RemoteManager], true, 30, direct task_manager_start(request, principal),
                "Admit the bounded manager Attempt for an aggregate Task.", {"id":$crate::api::discovery::EXAMPLE_ID,"task_id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":1};
            TaskPlan: "task.plan", $crate::api::TaskPlanRequest => $crate::api::TaskPlanResponse,
                true, [Attempt], false, 30, direct task_plan(request, principal),
                "Submit the manager's complete next-child plan for an aggregate Task.", {"id":$crate::api::discovery::EXAMPLE_ID,"task_id":$crate::api::discovery::EXAMPLE_ID,"rev":1,"gen":0,"attempt_id":$crate::api::discovery::EXAMPLE_ID,"full_next_child_set":[{"kind":"retained","task_id":"01ARZ3NDEKTSV4RRFFQ69G5GAV","expected_rev":1,"criteria":["C1"]}]};
            TaskDone: "task.done", $crate::TaskFactRequest => $crate::TaskFactReceipt,
                true, [Attempt], false, 30, direct task_fact(request, principal, name),
                "Record a completion submission for the authenticated Task Attempt.", {"id":$crate::api::discovery::EXAMPLE_ID};
            TaskNote: "task.note", $crate::TaskFactRequest => $crate::TaskFactReceipt,
                true, [Attempt], false, 30, direct task_fact(request, principal, name),
                "Record a note submission for the authenticated Task Attempt.", {"id":$crate::api::discovery::EXAMPLE_ID,"text":"Updated the setup section."};
            TaskStopCallback: "task.stop_callback", $crate::TaskStopCallbackRequest => $crate::TaskStopCallbackResponse,
                true, [Attempt], false, 5, direct task_stop_callback(request, principal),
                "Decide one native Stop execution of the authenticated executor Attempt within its deadline.", {"id":$crate::api::discovery::EXAMPLE_ID,"session_id":"thread","turn_id":"turn","deadline_ms":1,"stop_secret":"0000000000000000000000000000000000000000000000000000000000000000"};
            TaskBlocked: "task.blocked", $crate::TaskFactRequest => $crate::TaskFactReceipt,
                true, [Attempt], false, 30, direct task_fact(request, principal, name),
                "Record a blocker submission for the authenticated Task Attempt.", {"id":$crate::api::discovery::EXAMPLE_ID,"text":"Waiting for the required input."};
            TaskVerdict: "task.verdict", $crate::api::TaskVerdictRequest => $crate::api::TaskMutationResponse,
                true, [Attempt], false, 30, direct task_verdict(request, principal),
                "Record a typed verdict for the authenticated Task Attempt. Analysis split requires split_plan, using the task.plan child array.", {"id":$crate::api::discovery::EXAMPLE_ID,"kind":"review","subject":{"kind":"report","task_id":$crate::api::discovery::EXAMPLE_ID,"rev":1,"gen":1,"payload_digest":"0000000000000000000000000000000000000000000000000000000000000000"},"verdict":"accept","note":"Criteria satisfied"};
            OwnerInbox: "owner.inbox", $crate::api::OwnerInboxRequest => $crate::api::OwnerInboxResponse,
                false, [Owner], false, 30, direct owner_inbox(request, principal, current),
                "Read the Owner decision queue and offered actions.", {};
            OwnerDecide: "owner.decide", $crate::api::OwnerDecideRequest => $crate::api::OwnerDecideResponse,
                true, [Owner], false, 30, direct owner_decide(request, principal, context),
                "Execute a revision-bound choice or snooze the item until its subject changes.", {"id":$crate::api::discovery::EXAMPLE_ID,"item":{"kind":"agent","subject":"a1","revision":"example"},"choice":"snooze"};
            OwnerDecideBulk: "owner.decide.bulk", $crate::api::OwnerBulkDecideRequest => $crate::api::OwnerBulkDecideResponse,
                true, [Owner], false, 30, direct owner_decide_bulk(request, principal, context),
                "Apply recommended actions for explicit revision-bound Owner inbox refs.", {"id":$crate::api::discovery::EXAMPLE_ID,"items":[{"kind":"agent","subject":"a1","revision":"example"}]};
            LaunchEnqueue: "launch.enqueue", $crate::api::LaunchQueueRequest => $crate::api::LaunchIntentView,
                true, [Owner, Agent], false, 30, direct enqueue_launch(request, principal, context),
                "Enqueue an interactive launch intent for fair admission.", {"id":$crate::api::discovery::EXAMPLE_ID,"args":{"profile":"worker","workspace":"C:/work"}};
            LaunchIntentGet: "launch.intent.get", $crate::api::LaunchIntentGetRequest => $crate::api::LaunchIntentView,
                false, [Owner, Agent], false, 30, direct read_launch_intent(request, principal),
                "Read the current state of a queued interactive launch intent.", {"id":$crate::api::discovery::EXAMPLE_ID};
            LaunchQueue: "launch.queue", $crate::api::LaunchQueueListRequest => $crate::api::LaunchQueueView,
                false, [Owner, Agent], false, 30, direct read_launch_queue(request, principal),
                "Read scoped interactive launch intents and assignment wait reasons.", {};
            ProjectBudgetSet: "project.budget.set", $crate::api::ManagerBudgetRequest => $crate::api::ManagerBudgetView,
                true, [Owner, Agent], false, 30, direct set_manager_budget(request, principal),
                "Change free budget or priority within the current manager's Owner grant.", {"id":$crate::api::discovery::EXAMPLE_ID,"project":"project-1","expected_revision":1,"max_live":2};
            AgentArchive: "agent.archive", $crate::api::AgentArchiveRequest => $crate::api::AgentTreeResponse,
                true, [Owner], false, 30, direct rpc_agent_archive(request),
                "Archive or unarchive an idle or ended Agent tree (ended: custody resolved); never stops it.", {"id":$crate::api::discovery::EXAMPLE_ID,"agent":"a1","archived":true};
            AgentDelete: "agent.delete", $crate::api::AgentDeleteRequest => $crate::api::AgentTreeResponse,
                true, [Owner], false, 30, direct agent_delete(request, principal),
                "Delete stopped or failed Agent trees and clean up their eligible managed worktrees and native sessions.", {"id":$crate::api::discovery::EXAMPLE_ID,"agent":"a1"};
            ArtifactRegister: "artifact.register", $crate::api::ArtifactRegisterRequest => $crate::api::ArtifactView,
                true, [Agent], false, 30, direct artifact_register(request, principal),
                "Register an existing Agent-owned artifact directory with exact generation and opened identity.", {"id":$crate::api::discovery::EXAMPLE_ID,"path":"C:/scratch/build","kind":"build","purpose":"assignment build"};
            ArtifactReconcile: "artifact.reconcile", $crate::api::ArtifactReconcileRequest => $crate::api::ArtifactView,
                true, [Owner], false, 30, direct artifact_reconcile(request, principal),
                "Owner only: re-read an unknown directory or explicitly release uncertain artifact custody.", {"id":$crate::api::discovery::EXAMPLE_ID,"artifact":$crate::api::discovery::EXAMPLE_ID};
            ChatOrganization: "chat.organization", $crate::api::ChatOrganizationRequest => $crate::api::ChatOrganizationResponse,
                false, [Owner], false, 30, direct chat_organization(request, principal),
                "Grouped work projection by assignment, manager, repo and ancestry with event-watermark readback.", {};
            ChatAttach: "chat.attach", $crate::api::ChatAttachRequest => $crate::api::ChatOrganizationMutationResponse,
                true, [Owner], false, 30, direct chat_attach(request, principal),
                "Place chats under a retained project; execution scope is untouched.", {"id":$crate::api::discovery::EXAMPLE_ID,"agents":["a1"],"project":"app"};
            ChatDetach: "chat.detach", $crate::api::ChatDetachRequest => $crate::api::ChatOrganizationMutationResponse,
                true, [Owner], false, 30, direct chat_detach(request, principal),
                "Return chats to the no-project bucket; execution scope is untouched.", {"id":$crate::api::discovery::EXAMPLE_ID,"agents":["a1"]};
            ChatTag: "chat.tag", $crate::api::ChatTagRequest => $crate::api::ChatOrganizationMutationResponse,
                true, [Owner], false, 30, direct chat_tag(request, principal),
                "Replace tag groups of Agents or chats with revision readback.", {"id":$crate::api::discovery::EXAMPLE_ID,"agents":["a1"],"tags":["inbox"]};
            ChatGroup: "chat.group", $crate::api::ChatGroupRequest => $crate::api::ChatOrganizationMutationResponse,
                true, [Owner], false, 30, direct chat_group(request, principal),
                "Apply literal grouping rules to one exact retained turn and replace tags under its current link revision.", {"id":$crate::api::discovery::EXAMPLE_ID,"source":{"agent":"a1","generation":1,"turn_id":"turn-1"},"expected_revision":0,"rules":[{"tag":"release","contains":"release notes"}]};
            CleanupPlan: "cleanup.plan", $crate::api::CleanupPlanRequest => $crate::api::CleanupPlan,
                true, [Owner, Agent], false, 30, direct cleanup_plan(request, principal),
                "Retain a bounded cleanup plan: Agents own subtree; Owner project or all. No deletion.", {"scope":"self_tree"};
            CleanupApply: "cleanup.apply", $crate::api::CleanupApplyRequest => $crate::api::CleanupApplyResponse,
                true, [Owner, Agent], false, 30, direct cleanup_apply(request, principal),
                "Accept a cleanup plan for guarded daemon execution; inspect progress with cleanup.status.", {"id":$crate::api::discovery::EXAMPLE_ID,"plan_id":$crate::api::discovery::EXAMPLE_ID};
            CleanupApplyAll: "cleanup.apply_all", $crate::api::CleanupApplyAllRequest => $crate::api::CleanupJobStatus,
                true, [Owner], false, 30, direct cleanup_apply_all(request, principal),
                "Owner only: accept guarded cleanup across all pages of a project or fleet.", {"id":$crate::api::discovery::EXAMPLE_ID,"scope":"all"};
            CleanupStatus: "cleanup.status", $crate::api::CleanupStatusRequest => $crate::api::CleanupJobStatus,
                false, [Owner, Agent], false, 30, direct cleanup_status(request, principal),
                "Read the retained progress and tally of a cleanup apply by mutation id.", {"id":$crate::api::discovery::EXAMPLE_ID};
            ClientIdentity: "client.identity", $crate::api::inference::InferenceIdentityRequest => $crate::api::inference::InferenceIdentityResponse,
                false, [MemoryInference], false, 30, direct inference_identity(request, principal),
                "Read the authenticated Memory installation identity; Memory principal only.", {};
            InferenceClientInstall: "inference.client.install", $crate::api::inference::InferenceCredentialRequest => $crate::api::inference::InferenceCredentialResponse,
                true, [Owner], false, 30, direct inference_credential(name, request, principal),
                "Install one private Memory credential; Owner only; exact replay reconciles publication.", {"id":$crate::api::discovery::EXAMPLE_ID,"client_id":"memory:01ARZ3NDEKTSV4RRFFQ69G5FAV","expected_version":0};
            InferenceClientRotate: "inference.client.rotate", $crate::api::inference::InferenceCredentialRequest => $crate::api::inference::InferenceCredentialResponse,
                true, [Owner], false, 30, direct inference_credential(name, request, principal),
                "Stage one pending Memory credential; Owner only; no version allocation.", {"id":$crate::api::discovery::EXAMPLE_ID,"client_id":"memory:01ARZ3NDEKTSV4RRFFQ69G5FAV","expected_version":1};
            InferenceClientPromote: "inference.client.promote", $crate::api::inference::InferenceCredentialRequest => $crate::api::inference::InferenceCredentialResponse,
                true, [Owner], false, 30, direct inference_credential(name, request, principal),
                "Promote the pending credential; retain one previous credential.", {"id":$crate::api::discovery::EXAMPLE_ID,"client_id":"memory:01ARZ3NDEKTSV4RRFFQ69G5FAV","expected_version":1};
            InferenceClientRetire: "inference.client.retire", $crate::api::inference::InferenceCredentialRequest => $crate::api::inference::InferenceCredentialResponse,
                true, [Owner], false, 30, direct inference_credential(name, request, principal),
                "Retire the previous credential after restart and release.", {"id":$crate::api::discovery::EXAMPLE_ID,"client_id":"memory:01ARZ3NDEKTSV4RRFFQ69G5FAV","expected_version":2};
            InferenceText: "inference.text", $crate::api::inference::InferenceTextRequest => $crate::api::inference::InferenceReceipt,
                true, [MemoryInference], false, 30, direct inference_text(request, principal),
                "Admit one bounded tool-free text inference; Memory principal only.", {"id":$crate::api::discovery::EXAMPLE_ID,"profile":"memory-text-v1","origin":"episode:1","disclosure":"provider_allowed","text":"hello","input_sha256":"2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824","input_bytes":5,"response_format":"text","max_result_bytes":1024,"deadline_ms":30000};
            InferenceGet: "inference.get", $crate::api::inference::InferenceGetRequest => $crate::api::inference::InferenceCall,
                false, [MemoryInference], false, 30, direct inference_get(request, principal),
                "Read current own-call physical state; Memory principal only.", {"call_id":$crate::api::discovery::EXAMPLE_ID};
            InferenceWriteGet: "inference.write.get", $crate::api::inference::InferenceWriteGetRequest => $crate::api::inference::InferenceWriteResponse,
                false, [MemoryInference], false, 30, direct inference_write_get(request, principal),
                "Read one exact own mutation binding without admission.", {"id":$crate::api::discovery::EXAMPLE_ID};
            InferenceHighWater: "inference.high_water", $crate::api::inference::InferenceHighWaterRequest => $crate::api::inference::InferenceHighWaterResponse,
                false, [MemoryInference], false, 30, direct inference_high_water(request, principal),
                "Capture own monotonic call/write high-waters and retained membership cuts.", {};
            InferenceList: "inference.list", $crate::api::inference::InferenceListRequest => $crate::api::inference::InferenceListResponse,
                false, [MemoryInference], false, 30, direct inference_list(request, principal),
                "Page own call/write membership; pruned cuts return history_gap.", {"call_after_seq":0,"call_through_seq":1,"write_after_seq":0,"write_through_seq":1,"limit":20,"cursor":null};
            InferenceRetentionAdvance: "inference.retention.advance", $crate::api::inference::InferenceRetentionRequest => $crate::api::inference::InferenceRetentionResponse,
                true, [MemoryInference], false, 30, direct inference_retention(request, principal),
                "Advance Memory-asserted safe cuts; preserves live write replay.", {"id":$crate::api::discovery::EXAMPLE_ID,"observed_call_high_water_seq":1,"observed_write_high_water_seq":1,"safe_retain_after_seq":1,"retain_after_seq":1,"safe_write_retain_after_seq":1,"write_retain_after_seq":1,"limit":20};
            InferenceResultRead: "inference.result.read", $crate::api::inference::InferenceResultRequest => $crate::api::inference::InferenceResultResponse,
                false, [MemoryInference], false, 30, direct inference_result_read(request, principal),
                "Read one exact own-result byte range.", {"call_id":$crate::api::discovery::EXAMPLE_ID,"result_sha256":"0000000000000000000000000000000000000000000000000000000000000000","offset":0,"length":1024};
            InferenceCancel: "inference.cancel", $crate::api::inference::InferenceCancelRequest => $crate::api::inference::InferenceMutationResponse,
                true, [MemoryInference], false, 30, direct inference_cancel(request, principal),
                "Cancel an own queued call; sending calls honestly report too_late.", {"id":$crate::api::discovery::EXAMPLE_ID,"call_id":$crate::api::discovery::EXAMPLE_ID};
            InferenceRelease: "inference.release", $crate::api::inference::InferenceReleaseRequest => $crate::api::inference::InferenceMutationResponse,
                true, [MemoryInference], false, 30, direct inference_release(request, principal),
                "Fence publication and clean owned copies after backup classification.", {"id":$crate::api::discovery::EXAMPLE_ID,"call_id":$crate::api::discovery::EXAMPLE_ID,"disposition":"abandon_for_erasure","result_sha256":null,"backup_dependency":"no_backup_dependencies"};
            ApiMethods: "api.methods", $crate::api::discovery::MethodsRequest => $crate::api::discovery::MethodsResponse,
                false, [Owner, Agent, RemoteManager, Attempt], true, 30, direct methods(request, principal),
                "List/search callable canonical methods in bounded pages.", {"query":"mail", "limit":20};
            ApiHelp: "api.help", $crate::api::discovery::MethodHelpRequest => $crate::api::discovery::MethodHelpResponse,
                false, [Owner, Agent, RemoteManager, Attempt], true, 30, direct method_help(request, principal),
                "Read compact DTO fields and an example; full schemas are opt-in.", {"method":"mail.send"};
            ApiIdentity: "api.identity", $crate::api::discovery::IdentityRequest => $crate::api::discovery::IdentityResponse,
                false, [Owner, Agent, Attempt], false, 30, direct caller_identity(request, principal),
                "Read your authenticated identity and allowed scopes, without credentials.", {};
            DaemonStatus: "daemon.status", $crate::api::DaemonStatusRequest => $crate::api::DaemonStatusResponse,
                false, [Owner], false, 30, direct rpc_status(request),
                "Read daemon liveness, custody and worker health.", {};
            DaemonShutdown: "daemon.shutdown", $crate::api::DaemonShutdownRequest => $crate::api::DaemonShutdownResponse,
                true, [Owner], false, 150, direct shutdown(request, principal),
                "Request drain or force shutdown; acknowledgement is not process-exit proof.", {"id":$crate::api::discovery::EXAMPLE_ID,"mode":"drain"};
            DaemonRestartStatus: "daemon.restart_status", $crate::api::DaemonRestartStatusRequest => $crate::api::DaemonRestartStatusResponse,
                false, [Owner], false, 30, direct rpc_restart_status(request),
                "Read blockers and renew the in-memory lease for an exact restart preparation.", {"restart_id":$crate::api::discovery::EXAMPLE_ID};
            DaemonUpdateHealth: "daemon.update.health", $crate::api::UpdateHealthRequest => $crate::api::UpdateHealthResponse,
                true, [Owner], false, 30, direct update_health(request, principal),
                "Read boot continuation evidence or validate a retained managed start without dispatch.", {"action":"boot"};
            DaemonSidebar: "daemon.sidebar", $crate::api::DaemonSidebarRequest => $crate::api::DaemonSidebarResponse,
                false, [Owner], false, 30, direct rpc_sidebar(request),
                "Read Owner inbox counts and missing profile commands.", {};
            AutonomyGet: "autonomy.get", $crate::api::AutonomyRequest => $crate::api::AutonomyResponse,
                false, [Owner], false, 30, direct rpc_autonomy(request),
                "Read windowed Swarm autonomy counts and source coverage.", {};
            #[cfg(debug_assertions)]
            DaemonPanicTest: "daemon.panic_test", $crate::api::DaemonPanicTestRequest => $crate::api::DaemonPanicTestResponse,
                true, [Owner], false, 30, direct panic_test(request),
                "Debug builds only (Owner): acknowledge, capture a daemon panic, then abort.", {};
            MaintenanceRun: "maintenance.run", $crate::api::MaintenanceRunRequest => $crate::api::MaintenanceRunResponse,
                true, [Owner], false, 30, direct maintenance_run(request, principal),
                "Run the bounded retention pass now and report pruned counts.", {};
            MaintenancePurgeLegacyAttentionAdvisories: "maintenance.purge_legacy_attention_advisories", $crate::api::MaintenancePurgeLegacyAttentionRequest => $crate::api::MaintenancePurgeLegacyAttentionResponse,
                true, [Owner], false, 30, direct maintenance_purge_legacy_attention_advisories(request, principal),
                "Preview the exact count of owner-sent legacy advisory-attention mail, or purge it after an exact-count confirmation.", {};
            CommandSubmit: "command.submit", $crate::api::CommandSubmitRequest => $crate::api::CommandSubmitResponse,
                true, [Owner, Agent], false, 30, direct rpc_command_submit(request, principal, context),
                "Submit a command with launch/send/wait child verbs.", {"id":$crate::api::discovery::EXAMPLE_ID,"verb":"send","target":"a1","args":{"text":"Report current progress."}};
            TaskAdmissionGet: "task.admission.get", $crate::api::CommandSubmitRequest => Option<$crate::api::CommandSubmitResponse>,
                false, [Owner], false, 30, direct task_admission_get(request, principal),
                "Read a retained Task-backed launch or configure receipt using the exact original command.submit request. Returns null for a retained ordinary launch; use command.get for it.", {"id":$crate::api::discovery::EXAMPLE_ID,"verb":"launch","args":{"task_intake":true,"workspace":"C:/work/project"}};
            CommandGet: "command.get", $crate::api::CommandGetRequest => $crate::Command,
                false, [Owner, Agent], false, 30, direct command_get(request, principal),
                "Read a retained command in your authorized scope.", {"id":$crate::api::discovery::EXAMPLE_ID};
            InjectWait: "inject.wait", $crate::ContextWaitRequest => $crate::Command,
                false, [Owner, Agent], false, 30, direct inject_wait(request, principal),
                "Wait up to 30 seconds for an exact insertion to be delivered, moved or cancelled.", {"id":$crate::api::discovery::EXAMPLE_ID,"wait_ms":30000};
            CommandChildren: "command.children", $crate::api::CommandChildrenRequest => $crate::api::CommandChildrenResponse,
                false, [Owner, Agent], false, 30, direct command_children(request, principal),
                "Page the retained children of one command.", {"id":$crate::api::discovery::EXAMPLE_ID,"limit":20};
            CommandResolve: "command.resolve", $crate::api::CommandResolveRequest => $crate::api::CommandResolveResponse,
                true, [Owner], false, 30, direct command_resolve(request, principal),
                "Record an owner resolution of an uncertain command; never replay its effect.", {"id":$crate::api::discovery::EXAMPLE_ID,"command_id":"previous-command","as":"failed","reason":"Owner verified failure."};
            CommandSettleStopped: "command.settle_stopped", $crate::api::SettleStoppedRequest => $crate::api::SettleStoppedResponse,
                true, [Owner], false, 30, direct command_settle_stopped(request, principal),
                "Preview or settle proven historical stops, their exact linked Owner interrupt fallbacks and exact native request-reply receipts.", {"id":$crate::api::discovery::EXAMPLE_ID};
            AgentCustodyResolve: "agent.custody.resolve", $crate::api::FailedCustodyResolveRequest => $crate::api::FailedCustodyResolveResponse,
                true, [Owner], false, 30, direct failed_custody_resolve(request, principal),
                "Record the Owner's assertion that the exact failed generation's process family exited.", {"id":$crate::api::discovery::EXAMPLE_ID,"agent":"a1","generation":2,"reason":"Verified that the process family exited."};
            AgentGet: "agent.get", $crate::api::AgentGetRequest => $crate::api::AgentGetResponse,
                false, [Owner, Agent, RemoteManager], true, 30, direct agent_get(request, principal),
                "Read Agent state, native capabilities and source health.", {"id":"a1"};
            AgentDiscover: "agent.discover", $crate::api::AgentDiscoverRequest => $crate::api::DiscoverPage,
                false, [Owner], false, 45, direct agent_discover(request, principal),
                "Discover native metadata or preflight a selected session for Task adoption without creating Agents or Tasks.", {"profile":$crate::api::discovery::EXAMPLE_HARNESS,"limit":20};
            HarnessList: "harness.list", $crate::api::HarnessListRequest => $crate::api::HarnessListResponse,
                false, [Owner], false, 95, direct harness_list(request, principal),
                "List installed harness executables with versions.", {};
            HarnessModels: "harness.models", $crate::api::HarnessModelsRequest => $crate::api::HarnessModelsResponse,
                false, [Owner], false, 30, direct harness_models(request, principal),
                "Read a harness native model catalogue (read-only).", {"harness":$crate::api::discovery::EXAMPLE_HARNESS};
            HarnessQuota: "harness.quota", $crate::api::HarnessQuotaRequest => $crate::api::HarnessQuotaResponse,
                false, [Owner], false, 30, direct harness_quota(request, principal),
                "Read provider-supported account quota when supported.", {"harness":$crate::api::discovery::EXAMPLE_HARNESS};
            ModelsCatalog: "models.catalog", $crate::api::ModelsCatalogRequest => $crate::api::ModelsCatalogResponse,
                false, [Owner], false, 95, direct models_catalog(request, principal),
                "Search one unified model catalogue across every installed harness (read-only).", {"query":"luna"};
            ModelsCatalogWatch: "models.catalog.watch", $crate::api::harness::ModelsCatalogWatchRequest => $crate::api::harness::ModelsCatalogWatchResponse,
                false, [Owner], false, 30, direct models_catalog_watch(request, principal),
                "Wait for a changed catalogue revision without starting discovery.", {};
            AgentHistory: "agent.history", $crate::api::AgentHistoryRequest => $crate::api::ObservationPage,
                false, [Owner], false, 30, direct agent_history(request, principal),
                "Read a bounded native history view advertised by agent.get.", {"id":"a1","source":"native","view":"turns","limit":20};
            AgentList: "agent.list", $crate::api::AgentListRequest => $crate::api::AgentListResponse,
                false, [Owner, Agent, RemoteManager], true, 30, direct agent_list(request, principal),
                "List scoped compact Agent summaries with filters and counts.", {"limit":20,"state":"busy"};
            AgentResult: "agent.result", $crate::api::AgentResultRequest => $crate::api::AgentResultResponse,
                false, [Owner, Agent, RemoteManager], true, 30, direct agent_result(request, principal),
                "Page through one Agent's retained turns and their generation origins.", {"id":"a1","limit":20};
            AgentProcesses: "agent.processes", $crate::api::AgentProcessesRequest => $crate::api::AgentProcessesResponse,
                false, [Owner, Agent], false, 30, direct agent_processes(request, principal),
                "Read bounded process observations for one Agent.", {"id":"a1"};
            AgentStats: "agent.stats", $crate::api::AgentStatsRequest => $crate::api::AgentStatsResponse,
                false, [Owner, Agent], false, 30, direct agent_stats(request, principal),
                "Read sampled Agent statistics with freshness metadata.", {"id":"a1"};
            ObserveHeavy: "observe.heavy", $crate::api::ObserveHeavyRequest => $crate::api::ObserveHeavyResponse,
                false, [Owner, Agent], false, 30, direct observe_heavy(request, principal),
                "Read the windowed heavy-work episode rollup per Agent generation.", {};
            HarnessDoctor: "harness.doctor", $crate::api::HarnessDoctorRequest => $crate::api::HarnessDoctorResponse,
                false, [Owner], false, 30, direct harness_doctor(request, principal),
                "Read installed-vs-verified harness versions, contract markers and missing profile executables.", {};
            UsageSummary: "usage.summary", $crate::api::UsageSummaryRequest => $crate::api::UsageSummaryResponse,
                false, [Owner, Agent, RemoteManager], true, 30, direct usage_summary(request, principal),
                "Read bounded usage totals over one Agent, project or tree scope.", {"agent":"a1"};
            AgentGit: "agent.git", $crate::api::AgentGitRequest => $crate::api::AgentGitResponse,
                false, [Owner, Agent], false, 30, direct agent_git(request, principal),
                "Read Git observations for one Agent's workspace.", {"id":"a1"};
            AgentDiff: "agent.diff", $crate::api::AgentDiffRequest => $crate::api::AgentDiffResponse,
                false, [Owner, Agent], false, 30, boxed agent_diff(request, principal),
                "Read one bounded unified patch for an Agent workspace and source.", {"id":"a1","source":"uncommitted"};
            AgentPatchDigest: "agent.patch_digest", $crate::api::AgentPatchDigestRequest => $crate::api::AgentPatchDigestResponse,
                false, [Owner, Agent], false, 30, direct agent_patch_digest(request, principal),
                "Digest an Agent's patch for review: files, packages, new dependencies, public interface, checker changes and suppressions.", {"id":"a1"};
            AgentEdits: "agent.edits", $crate::api::AgentEditsRequest => $crate::api::AgentEditsResponse,
                false, [Owner, Agent], false, 30, direct agent_edits(request, principal),
                "Read a bounded page of observed workspace edits.", {"id":"a1","limit":20};
            TurnGet: "turn.get", $crate::api::TurnGetRequest => $crate::Turn,
                false, [Owner, Agent], false, 30, direct turn_get(request, principal),
                "Read one exact Agent/generation/turn binding.", {"agent":"a1","generation":1,"turn_id":"turn-1"};
            TurnPreviewWatch: "turn.preview.watch", $crate::api::TurnPreviewWatchRequest => $crate::api::TurnPreviewWatchResponse,
                false, [Owner, Agent], false, 30, direct turn_preview_watch(request, principal),
                "Long-poll an in-memory assistant preview for one exact live turn.", {"agent":"a1","generation":1,"turn_id":"turn-1"};
            TurnResolve: "turn.resolve", $crate::api::TurnResolveRequest => $crate::api::TurnResolveResponse,
                true, [Owner], false, 30, direct turn_resolve(request, principal),
                "Record an owner resolution for one uncertain exact turn.", {"id":$crate::api::discovery::EXAMPLE_ID,"agent":"a1","generation":1,"turn_id":"turn-1","status":"completed","reason":"Owner verified completion."};
            Diagnose: "diagnose", $crate::api::DiagnoseRequest => $crate::api::DiagnoseResponse,
                false, [Owner], false, 30, direct diagnose(request, principal),
                "Explain a failed command, Agent or agent:turn: origin, where, exits, stderr tail (Owner).", {"target":"a1"};
            EventsBounds: "events.bounds", $crate::api::EventsBoundsRequest => $crate::api::EventsBoundsResponse,
                false, [Owner, Agent], false, 30, direct events_bounds(request, principal),
                "Read retained event bounds in your visible scope.", {};
            EventsRead: "events.read", $crate::api::EventsReadRequest => $crate::api::EventsReadResponse,
                false, [Owner, Agent], false, 30, direct events_read(request, principal),
                "Read a bounded event page; history gaps remain explicit.", {"after":0,"limit":20};
            EventsSubscribe: "events.subscribe", $crate::api::EventsSubscribeRequest => $crate::api::EventsSubscribeResponse,
                false, [Owner, Agent], false, 65, direct events_subscribe(request, principal),
                "Long-poll a bounded event page, at most 30 seconds.", {"after":0,"limit":20,"wait_ms":1000};
            ChildRun: "child.run", $crate::api::ChildRunRequest => $crate::api::ChildRunResponse,
                true, [Agent], false, 30, direct child_run(request, principal),
                "Launch one child with its first input. A new call returns immediately by default and sends a durable completion wake when the result is pending. Set wait_ms to wait for the result now.", {"id":$crate::api::discovery::EXAMPLE_ID,"text":"Review the requested source and summarize the result."};
            AgentWake: "agent.wake", $crate::api::AgentWakeRequest => $crate::api::AgentWakeResponse,
                true, [Agent], false, 30, direct agent_wake(request, principal),
                "Arm one wake for your own active turn and return immediately. Use file_appears for a completion file in your managed worktree or process_exit for an exact owned process. After the turn settles, Swarm sends one completion fact.", {"id":$crate::api::discovery::EXAMPLE_ID,"condition":{"kind":"file_appears","path":"out/build.done"},"timeout_secs":7200};
            SwarmWait: "swarm.wait", $crate::api::SwarmWaitRequest => $crate::api::SwarmWaitResponse,
                false, [Owner, Agent], false, 30, direct swarm_wait(request, principal),
                "Wait up to 30 s for frozen child commands/turns (all/any); completed turns return final_text.", {"commands":[$crate::api::discovery::EXAMPLE_ID],"turns":[],"mode":"all","wait_ms":30000};
            SwarmDigest: "swarm.digest", $crate::api::SwarmDigestRequest => $crate::api::SwarmDigestResponse,
                true, [Owner, Agent], false, 30, direct swarm_digest(request, principal),
                "Register a durable completion digest with the standard mail wake.", {"id":$crate::api::discovery::EXAMPLE_ID,"to":"a1","mode":"all","commands":[$crate::api::discovery::EXAMPLE_ID],"turns":[]};
            SwarmReparent: "swarm.reparent", $crate::api::ReparentRequest => $crate::api::ReparentResponse,
                true, [Owner], false, 30, direct swarm_reparent(request, principal),
                "Move one Agent subtree or all children to a controlled manager; Owner only.", {"id":$crate::api::discovery::EXAMPLE_ID,"agent":"a2","expected_generation":1,"parent":"a3","parent_generation":1};
            SwarmSwitch: "swarm.switch", $crate::api::SwitchRequest => $crate::api::SwitchResponse,
                true, [Owner, Agent], false, 30, direct swarm_switch(request, principal, owner_process),
                "Move a task to a new session in its worktree; Owner anywhere, manager for a worker in scope; launch.project continues a chat in a project.", {"id":$crate::api::discovery::EXAMPLE_ID,"from":"a1","from_generation":1,"task_command":"retained-task","commands":[],"launch":{"harness":$crate::api::discovery::EXAMPLE_SWITCH_HARNESS,"model":"gemini-4-hydrogen-low"}};
            SwarmHandoff: "swarm.handoff", $crate::api::HandoffRequest => $crate::api::HandoffResponse,
                true, [Owner, Agent], false, 30, direct swarm_handoff(request, principal, owner_process),
                "Transfer caller-issued inputs only; Owner with children, manager in scope never moves them.", {"id":$crate::api::discovery::EXAMPLE_ID,"from":"a1","from_generation":1,"to":"a2","to_generation":1,"task_command":"retained-task","commands":[]};
            CommandCancel: "command.cancel", $crate::api::CommandCancelRequest => $crate::api::CommandCancelResponse,
                true, [Owner, Agent], false, 30, direct command_cancel(request, principal),
                "Withdraw one undispatched SEND; Owner for handoff, issuer-manager in scope incl. selector child.", {"id":$crate::api::discovery::EXAMPLE_ID,"command_id":"retained-handoff/send-0"};
            ProjectTransfer: "project.transfer", $crate::api::ProjectTransferRequest => $crate::api::ProjectTransferResult,
                true, [Owner], false, 30, direct project_transfer(request, principal, owner_process),
                "Drain, transfer or cancel a registered project manager assignment. Owner only.", {"id":$crate::api::discovery::EXAMPLE_ID,"project":"project-1","expected_revision":1,"action":{"kind":"begin"}};
            ProjectAssignmentGet: "project.assignment.get", $crate::api::ProjectAssignmentGetRequest => $crate::api::ProjectAssignment,
                false, [Owner, Agent], false, 30, direct project_assignment_get(request, principal),
                "Read a registered project's current manager and epoch.", {"project":"project-1"};
            ProjectAssignmentUsage: "project.assignment.usage", $crate::api::ProjectAssignmentUsageRequest => $crate::api::ProjectAssignmentUsageResponse,
                false, [Owner], false, 30, direct project_assignment_usage(request, principal),
                "Read retained turn usage for an assignment epoch or the project's unattributed turns. Owner only.", {"project":"project-1","epoch":1};
            ProjectAssignmentClaim: "project.assignment.claim", $crate::api::ProjectAssignmentClaimRequest => $crate::api::ProjectAssignmentResult,
                true, [Owner, Agent], false, 30, direct project_assignment_claim(request, principal),
                "Bind an eligible local manager to a vacant project. Explicit Owner claims require the current assignment revision.", {"id":$crate::api::discovery::EXAMPLE_ID,"project":"project-1","manager":{"kind":"local","agent":"a1","generation":1},"expected_revision":0};
            ProjectAssignmentLaunch: "project.assignment.launch", $crate::api::ProjectAssignmentLaunchRequest => $crate::api::ProjectAssignmentResult,
                true, [Owner], false, 30, direct project_assignment_launch(request, principal, owner_process),
                "Reserve a free project and admit a manager launch in one transaction.", {"id":$crate::api::discovery::EXAMPLE_ID,"project":"project-1","profile":"chk-codex"};
            ProjectAssignmentRelease: "project.assignment.release", $crate::api::ProjectAssignmentReleaseRequest => $crate::api::ProjectAssignmentResult,
                true, [Owner, Agent], false, 30, direct project_assignment_release(request, principal),
                "Release the current manager by expected epoch.", {"id":$crate::api::discovery::EXAMPLE_ID,"project":"project-1","expected_epoch":1};
            ProjectBroadcast: "project.broadcast", $crate::api::ProjectBroadcastRequest => $crate::api::ProjectBroadcastResponse,
                true, [Owner, Agent], false, 30, direct project_broadcast(request, principal, owner_process),
                "Queue soonest context for each visible working Agent in a project; Owner or current manager.", {"id":$crate::api::discovery::EXAMPLE_ID,"project":"project-1","text":"Please report progress."};
            ProjectGet: "project.get", $crate::api::discovery::ProjectGetRequest => $crate::api::ProjectRegistrationView,
                false, [Owner], false, 30, direct project_get(request, principal),
                "Read one approved project registration.", {"id":"project-1"};
            ProjectOverview: "project.overview", $crate::api::ProjectOverviewRequest => $crate::api::ProjectOverviewResponse,
                false, [Owner, Agent, RemoteManager], true, 30, direct project_overview(request, principal),
                "Read project teams, authorized workspace Git status, token usage and capacity. Remote managers receive totals for the requested Project.", {"project":"project-1"};
            WorkspaceList: "workspace.list", $crate::api::WorkspaceListRequest => $crate::api::WorkspaceListResponse,
                false, [Owner], false, 30, direct workspace_list(request, principal),
                "Page the managed worktrees Swarm created, with total and cursor.", {"limit":100};
            ProjectList: "project.list", $crate::api::discovery::ProjectListViewRequest => Vec<$crate::api::ProjectRegistrationView>,
                false, [Owner], false, 30, direct project_list(request, principal),
                "Read approved project registrations, bounded by the daemon page limit.", {};
            ProjectDiscover: "project.discover", $crate::api::ProjectDiscoverRequest => $crate::api::ProjectDiscoverResponse,
                true, [Owner], false, 30, direct project_discover(request, principal),
                "Register an Owner-opened Git checkout; non-Git paths are a no-op.", {"workspace":"C:/work/repo"};
            ProfileList: "profile.list", $crate::api::ProfileListRequest => $crate::api::ProfileListResponse,
                false, [Owner], false, 30, direct profile_list(request, principal),
                "List configured profiles as sanitized summaries with resolvability.", {};
            SettingsRead: "settings.read", $crate::api::SettingsReadRequest => $crate::api::SettingsReadResponse,
                false, [Owner], false, 30, direct settings_read(request, principal),
                "Read typed settings sections, revision, restart classification and bounded metadata history.", {};
            SettingsSave: "settings.save", $crate::api::SettingsSaveRequest => $crate::api::SettingsSaveResponse,
                true, [Owner], false, 30, direct settings_save(request, principal),
                "Validate (dry_run) or save complete typed settings sections.", {"expected_revision":null,"sections":{"routing":{"default":[$crate::api::discovery::EXAMPLE_HARNESS]}},"dry_run":true,"client":"cli"};
            RoutesGet: "routes.get", $crate::api::RoutesGetRequest => $crate::api::RoutesGetResponse,
                false, [Owner], false, 30, direct routes_get(request, principal),
                "Read the accepted routes definition and revision.", {};
            RoutesEdit: "routes.edit", $crate::api::RoutesEditRequest => $crate::api::RoutesEditResponse,
                true, [Owner], false, 30, direct routes_edit(request, principal),
                "Validate and accept a complete routes definition guarded by revision.", {"id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":0,"definition":{"account":{"primary":{"max_live":2,"reserve":1}},"route":[{"id":"default","harness":$crate::api::discovery::EXAMPLE_HARNESS,"model":"model-a","family":"family-a","account":"primary","priority":1,"price":"unknown","verified_version":"0.172.0"}]}};
            RoutesQualification: "routes.qualification", $crate::api::RoutesQualificationRequest => $crate::api::RoutesQualificationResponse,
                false, [Owner], false, 30, direct routes_qualification(request, principal),
                "Read qualification and refusal reasons for accepted routes.", {};
            RouteQualify: "routes.qualify", $crate::api::RouteQualifyRequest => $crate::api::RouteQualification,
                true, [Owner], false, 30, direct routes_qualify(request, principal),
                "Qualify one selected local route for Task launch.", {"id":$crate::api::discovery::EXAMPLE_ID,"route_id":"default"};
            WorkflowGet: "workflow.get", $crate::api::WorkflowGetRequest => $crate::api::WorkflowGetResponse,
                false, [Owner], false, 30, direct workflow_get(request, principal),
                "Read the accepted workflow definition and revision.", {};
            WorkflowEdit: "workflow.edit", $crate::api::WorkflowEditRequest => $crate::api::WorkflowEditResponse,
                true, [Owner], false, 30, direct workflow_edit(request, principal),
                "Validate and accept a complete workflow definition guarded by revision.", {"id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":0,"definition":{}};
            TriggersGet: "triggers.get", $crate::api::TriggersGetRequest => $crate::api::TriggersGetResponse,
                false, [Owner], false, 30, direct triggers_get(request, principal),
                "Read the accepted trigger definitions and bounded firing checkpoints.", {};
            TriggersEdit: "triggers.edit", $crate::api::TriggersEditRequest => $crate::api::TriggersEditResponse,
                true, [Owner], false, 30, direct triggers_edit(request, principal),
                "Validate and accept complete trigger definitions guarded by revision.", {"id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":0,"definition":{"trigger":[]}};
            TriggerFolderIntake: "triggers.folder_intake", $crate::api::TriggerFolderIntakeRequest => $crate::api::TaskMutationResponse,
                true, [Owner], false, 30, direct triggers_folder_intake(request, principal),
                "Admit one folder brief from the selected accepted cron trigger.", {"id":$crate::api::discovery::EXAMPLE_ID,"trigger_id":"briefs","expected_rev":1};
            RoutingPreview: "routing.preview", $crate::api::RoutingPreviewRequest => $crate::api::RoutingPreviewResponse,
                false, [Owner], false, 30, direct routing_preview(request, principal),
                "Preview the routing decision for a role; advisory only.", {"role":"worker"};
            ProviderHolds: "provider.holds", $crate::api::ProviderHoldsRequest => $crate::api::ProviderHoldsResponse,
                false, [Owner], false, 30, direct provider_holds(request, principal),
                "Page provider holds without credential values.", {"limit":20};
            ProviderClearHold: "provider.clear_hold", $crate::api::ProviderClearHoldRequest => $crate::api::ProviderClearHoldResponse,
                true, [Owner], false, 30, direct provider_clear_hold(request, principal),
                "Record corrective evidence and clear a provider hold.", {"id":$crate::api::discovery::EXAMPLE_ID,"scope":"profile:codex","corrective_evidence":"owner_verified","expected_probe_command":null};
            GoalSet: "goal.set", $crate::api::GoalSetRequest => $crate::api::GoalView,
                true, [Owner], false, 30, direct goal_set(request, principal),
                "Replay an accepted Agent Goal set with its original ID and definition. Use task.create or task.edit for managed work.", {"id":$crate::api::discovery::EXAMPLE_ID,"agent":"a1","definition":{"text":"Complete the assigned task.","check":["git","diff","--exit-code"],"max_rounds":1}};
            GoalGet: "goal.get", $crate::api::GoalGetRequest => Option<$crate::api::GoalView>,
                false, [Owner], false, 30, direct goal_get(request, principal),
                "Read the Eliot Goal for one Agent; null when it has none.", {"agent":"a1"};
            GoalPause: "goal.pause", $crate::api::GoalPauseRequest => $crate::api::GoalView,
                true, [Owner], false, 30, direct goal_pause(request, principal),
                "Pause an Eliot Goal without replaying an uncertain round.", {"id":$crate::api::discovery::EXAMPLE_ID,"agent":"a1","reason":"Owner pause."};
            GoalClear: "goal.clear", $crate::api::GoalClearRequest => $crate::api::GoalView,
                true, [Owner], false, 30, direct goal_clear(request, principal),
                "Clear one Eliot Goal.", {"id":$crate::api::discovery::EXAMPLE_ID,"agent":"a1"};
            GoalResume: "goal.resume", $crate::api::GoalResumeRequest => $crate::api::GoalView,
                true, [Owner], false, 30, direct goal_resume(request, principal),
                "Resume a paused Eliot Goal.", {"id":$crate::api::discovery::EXAMPLE_ID,"agent":"a1"};
            GoalRound: "goal.round", $crate::api::GoalRoundRequest => $crate::api::GoalRoundResponse,
                true, [Owner], false, 30, direct goal_round(request, principal),
                "Request one exact idle-event or cadence-slot Goal round.", {"id":$crate::api::discovery::EXAMPLE_ID,"agent":"a1","idle_seq":1};
            GoalRoundClose: "goal.round.close", $crate::api::GoalRoundCloseRequest => $crate::api::GoalRoundCloseResponse,
                true, [Owner], false, 30, direct goal_round_close(request, principal),
                "Assert that the checker for a burned historical Eliot Goal round has no remaining process custody.", {"id":$crate::api::discovery::EXAMPLE_ID,"agent":"a1","round":"idle:1"};
            MailSend: "mail.send", $crate::api::MailSendRequest => $crate::api::MailSendResponse,
                true, [Owner, Agent, RemoteManager], true, 30, direct mail_send(request, principal),
                "Queue addressed mail to 1..100 concrete Agents; acknowledgement is separate.", {"id":$crate::api::discovery::EXAMPLE_ID,"to":["a1"],"mode":"queue","text":"Please report your progress."};
            MailInbox: "mail.inbox", $crate::api::MailInboxRequest => $crate::api::MailInboxResponse,
                false, [Owner, Agent, RemoteManager], true, 30, direct mail_inbox(request, principal),
                "Page unread mail, long-polling up to 30 s with wait_ms; reading does not acknowledge.", {"limit":20,"wait_ms":30000};
            MailRead: "mail.read", $crate::api::MailReadRequest => $crate::api::MailDelivery,
                false, [Owner, Agent], false, 30, direct mail_read(request, principal),
                "Read one exact delivery id without acknowledging it.", {"delivery_id":"01ARZ3NDEKTSV4RRFFQ69G5FAV/a1"};
            MailAck: "mail.ack", $crate::api::MailAckRequest => $crate::api::MailAckResponse,
                true, [Owner, Agent], false, 30, direct mail_ack(request, principal),
                "Acknowledge 1..100 exact delivery ids in your mailbox.", {"id":$crate::api::discovery::EXAMPLE_ID,"deliveries":["previous-write/a1"]};
            VarSet: "var.set", $crate::api::VarSetRequest => $crate::api::VarSetResponse,
                true, [Owner, Agent], false, 30, direct var_set(request, principal, owner_process),
                "Set a shared variable, optionally using compare-and-swap.", {"id":$crate::api::discovery::EXAMPLE_ID,"key":"progress","value":"working","expect_version":0};
            VarGet: "var.get", $crate::api::VarGetRequest => $crate::api::VarGetResponse,
                false, [Owner, Agent], false, 30, direct var_get(request, principal),
                "Read a shared variable or wait for a version after after_version; absent keys are version 0.", {"key":"progress"};
            VarList: "var.list", $crate::api::VarListRequest => $crate::api::VarListResponse,
                false, [Owner, Agent], false, 30, direct var_list(request, principal),
                "Page shared-variable keys and versions in one readable scope.", {"scope":"global","limit":10};
            Who: "who", $crate::api::WhoRequest => $crate::api::WhoResponse,
                false, [Owner, Agent], false, 30, direct who(request, principal),
                "Read advisory Git/workspace attribution and work claims.", {};
            ClaimSet: "claim.set", $crate::api::ClaimSetRequest => $crate::api::ClaimSetResponse,
                true, [Owner, Agent], false, 30, direct claim_set(request, principal),
                "Set an expiring advisory work claim for an Agent.", {"id":$crate::api::discovery::EXAMPLE_ID,"glob":"src/**"};
            ClaimList: "claim.list", $crate::api::ClaimListRequest => $crate::api::ClaimListResponse,
                false, [Owner, Agent], false, 30, direct claim_list(request, principal),
                "List bounded current work claims.", {};
            ClaimRelease: "claim.release", $crate::api::ClaimReleaseRequest => $crate::api::ClaimReleaseResponse,
                true, [Owner, Agent], false, 30, direct claim_release(request, principal),
                "Release one advisory work claim.", {"id":$crate::api::discovery::EXAMPLE_ID,"glob":"src/**"};
            ConfigGet: "config.get", $crate::api::ConfigGetRequest => $crate::api::ConfigGetResponse,
                false, [Owner], false, 30, direct config_get(request, principal),
                "Read the accepted extension configuration and revision.", {};
            ConfigEdit: "config.edit", $crate::api::ConfigEditRequest => $crate::api::ConfigGetResponse,
                true, [Owner], false, 30, direct config_edit(request, principal),
                "Accept extension and process profile settings at the expected revision.", {"id":$crate::api::discovery::EXAMPLE_ID,"expected_rev":0,"definition":{}};
            ConfigExtension: "config.extension", $crate::api::ConfigExtensionRequest => $crate::api::ConfigExtensionResponse,
                false, [Owner], false, 30, direct config_extension(request, principal),
                "Resolve one foreground extension at the expected accepted revision.", {"name":"example","expected_rev":1};
        }
    };
}

macro_rules! define_methods {
    ($($(#[$attr:meta])* $variant:ident: $name:literal, $request:ty => $response:ty,
        $mutates:literal, [$($principal:ident),+], $remote:literal, $deadline:literal,
        $style:ident $handler:ident($($argument:ident),*),
        $summary:literal, $example:tt;)*) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[repr(usize)]
        pub enum MethodHandler {
            $($(#[$attr])* $variant,)*
        }

        impl MethodHandler {
            const fn name(self) -> &'static str {
                match self {
                    $($(#[$attr])* Self::$variant => $name,)*
                }
            }
        }

        pub static METHODS: [Method; [$($(#[$attr])* stringify!($variant),)*].len()] = [
            $($(#[$attr])* Method {
                name: $name,
                summary: $summary,
                mutates: $mutates,
                principals: &[$(MethodPrincipal::$principal),+],
                remote: $remote,
                deadline_s: $deadline,
                handler: MethodHandler::$variant,
                input: request_schema::<$request>,
                output: response_schema::<$response>,
                example: || json!($example),
                carries_id: std::sync::OnceLock::new(),
            },)*
        ];

        pub fn method(name: &str) -> Option<&'static Method> {
            let handler = match name {
                $($(#[$attr])* $name => MethodHandler::$variant,)*
                _ => return None,
            };
            Some(&METHODS[handler as usize])
        }
    };
}

swarm_methods!(define_methods);

/// A shared RPC request with pure request and request-relative reply checks.
pub trait Checked: Serialize {
    type Reply: DeserializeOwned;
    const METHOD: &'static str;
    fn check(&self) -> Result<()>;
    fn check_reply(&self, reply: &Self::Reply) -> Result<()>;
}

macro_rules! checked_requests {
    ($($request:ty => $reply:ty, $method:ident;)*) => {$(
        impl Checked for $request {
            type Reply = $reply;
            const METHOD: &'static str = MethodHandler::$method.name();

            fn check(&self) -> Result<()> {
                self.validate()
            }

            fn check_reply(&self, reply: &Self::Reply) -> Result<()> {
                self.validate_response(reply)
            }
        }
    )*};
}

checked_requests! {
    super::AgentListRequest => super::AgentListResponse, AgentList;
    super::AgentGetRequest => super::AgentGetResponse, AgentGet;
    super::AgentDiscoverRequest => super::DiscoverPage, AgentDiscover;
    super::TurnPreviewWatchRequest => super::TurnPreviewWatchResponse, TurnPreviewWatch;
    super::AgentResultRequest => super::AgentResultResponse, AgentResult;
    super::DiagnoseRequest => super::DiagnoseResponse, Diagnose;
    super::DaemonStatusRequest => super::DaemonStatusResponse, DaemonStatus;
    super::ProjectDiscoverRequest => super::ProjectDiscoverResponse, ProjectDiscover;
    super::MailReadRequest => super::MailDelivery, MailRead;
    super::CommandSubmitRequest => super::CommandSubmitResponse, CommandSubmit;
    super::CommandGetRequest => crate::Command, CommandGet;
    super::CommandChildrenRequest => super::CommandChildrenResponse, CommandChildren;
    super::CommandResolveRequest => super::CommandResolveResponse, CommandResolve;
    super::ChatOrganizationRequest => super::ChatOrganizationResponse, ChatOrganization;
    super::ChatAttachRequest => super::ChatOrganizationMutationResponse, ChatAttach;
    super::ChatDetachRequest => super::ChatOrganizationMutationResponse, ChatDetach;
    super::ChatTagRequest => super::ChatOrganizationMutationResponse, ChatTag;
    super::HandoffRequest => super::HandoffResponse, SwarmHandoff;
    super::SwitchRequest => super::SwitchResponse, SwarmSwitch;
    super::HarnessModelsRequest => super::HarnessModelsResponse, HarnessModels;
    super::UsageSummaryRequest => super::UsageSummaryResponse, UsageSummary;
    super::GoalGetRequest => Option<super::GoalView>, GoalGet;
    super::WorkspaceListRequest => super::WorkspaceListResponse, WorkspaceList;
    super::RoutingPreviewRequest => super::RoutingPreviewResponse, RoutingPreview;
    super::harness::ModelsCatalogWatchRequest => super::harness::ModelsCatalogWatchResponse, ModelsCatalogWatch;
    super::ModelsCatalogRequest => super::ModelsCatalogResponse, ModelsCatalog;
    super::HarnessQuotaRequest => super::HarnessQuotaResponse, HarnessQuota;
    super::ProviderHoldsRequest => super::ProviderHoldsResponse, ProviderHolds;
    super::ProviderClearHoldRequest => super::ProviderClearHoldResponse, ProviderClearHold;
    super::ProfileListRequest => super::ProfileListResponse, ProfileList;
    super::WhoRequest => super::WhoResponse, Who;
    super::SettingsReadRequest => super::SettingsReadResponse, SettingsRead;
    super::SettingsSaveRequest => super::SettingsSaveResponse, SettingsSave;
    super::AgentGitRequest => super::AgentGitResponse, AgentGit;
    super::AgentPatchDigestRequest => super::AgentPatchDigestResponse, AgentPatchDigest;
    super::AgentDiffRequest => super::AgentDiffResponse, AgentDiff;
    super::AgentProcessesRequest => super::AgentProcessesResponse, AgentProcesses;
    super::AgentStatsRequest => super::AgentStatsResponse, AgentStats;
    super::BindingListRequest => super::BindingListResponse, BindingList;
    super::BindingGetRequest => super::BindingGetResponse, BindingGet;
    super::TaskCreateRequest => super::TaskMutationResponse, TaskCreate;
    super::TaskAdoptRequest => super::TaskAdoptResponse, TaskAdopt;
    super::TaskEditRequest => super::TaskMutationResponse, TaskEdit;
    super::TaskCancelRequest => super::TaskMutationResponse, TaskCancel;
    super::TaskStopRequest => super::TaskControlResponse, TaskStop;
    super::TaskResumeRequest => super::TaskControlResponse, TaskResume;
    super::TaskSteerRequest => super::TaskTurnControlReceipt, TaskSteer;
    super::TaskInterruptRequest => super::TaskTurnControlReceipt, TaskInterrupt;
    super::TaskTurnControlGetRequest => super::TaskTurnControlReceipt, TaskTurnControlGet;
    super::TaskInfraFixedRequest => super::TaskMutationResponse, TaskInfraFixed;
    super::TaskGateGetRequest => super::TaskGateGetResponse, TaskGateGet;
    super::TaskGateDecisionRequest => super::TaskMutationResponse, TaskGateDecide;
    super::TaskListRequest => super::TaskListResponse, TaskList;
    super::TaskGetRequest => super::TaskGetResponse, TaskGet;
    super::TaskManagerStartRequest => super::TaskManagerStartResponse, TaskManagerStart;
    super::TaskPlanRequest => super::TaskPlanResponse, TaskPlan;
    super::ClaimListRequest => super::ClaimListResponse, ClaimList;
    super::MailInboxRequest => super::MailInboxResponse, MailInbox;
    super::GoalSetRequest => super::GoalView, GoalSet;
    super::GoalPauseRequest => super::GoalView, GoalPause;
    super::GoalResumeRequest => super::GoalView, GoalResume;
    super::GoalClearRequest => super::GoalView, GoalClear;
    super::ProjectBroadcastRequest => super::ProjectBroadcastResponse, ProjectBroadcast;
}

/// The event reads check their reply against the cursor they read after.
impl Checked for super::EventsBoundsRequest {
    type Reply = super::EventsBoundsResponse;
    const METHOD: &'static str = MethodHandler::EventsBounds.name();
    fn check(&self) -> Result<()> {
        self.validate()
    }
    fn check_reply(&self, reply: &super::EventsBoundsResponse) -> Result<()> {
        reply.validate()
    }
}

impl Checked for super::EventsReadRequest {
    type Reply = super::EventsReadResponse;
    const METHOD: &'static str = MethodHandler::EventsRead.name();
    fn check(&self) -> Result<()> {
        self.validate()
    }
    fn check_reply(&self, reply: &super::EventsReadResponse) -> Result<()> {
        reply.validate(self.after)
    }
}

impl Checked for super::EventsSubscribeRequest {
    type Reply = super::EventsSubscribeResponse;
    const METHOD: &'static str = MethodHandler::EventsSubscribe.name();
    fn check(&self) -> Result<()> {
        self.validate()
    }
    fn check_reply(&self, reply: &super::EventsSubscribeResponse) -> Result<()> {
        reply.validate(self.after)
    }
}

/// Unknown methods are classified conservatively by the transport.
pub fn is_read_only(name: &str) -> bool {
    method(name).is_some_and(|method| !method.mutates)
}

/// Whether the method mutates and its request schema declares a caller id.
pub fn is_mutation_id_method(name: &str) -> bool {
    method(name).is_some_and(|method| {
        method.mutates
            && *method.carries_id.get_or_init(|| {
                (method.input)()
                    .get("properties")
                    .and_then(|properties| properties.get("id"))
                    .is_some()
            })
    })
}
