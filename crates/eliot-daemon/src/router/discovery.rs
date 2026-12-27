//! Authenticated discovery over the Core operation registry.
use super::{Principal, Router};
use super::{RpcParams, RpcReply};
use eliot_core::ErrorCode;
use eliot_core::{
    Error, Result,
    api::{
        CURRENT_PROJECT_DECISIONS, PROJECT_MANAGER_TASK_METHODS, ProfileCommandIssue, discovery::*,
    },
};
use serde_json::{Value, json};
use std::borrow::Cow;

fn method_suggestions(requested: &str, principal: &Principal) -> Vec<&'static str> {
    if requested.len() > 128 {
        return Vec::new();
    }
    let normalized = requested.strip_prefix("swarm.").unwrap_or(requested);
    let mut candidates = METHODS
        .iter()
        .filter(|method| visible(method, principal))
        .filter_map(|method| {
            let distance =
                edit_distance(normalized, method.name).min(edit_distance(requested, method.name));
            (distance <= 3).then_some((distance, method.name))
        })
        .collect::<Vec<_>>();
    candidates.sort_by_key(|(distance, name)| (*distance, *name));
    candidates
        .into_iter()
        .take(3)
        .map(|(_, name)| name)
        .collect()
}

pub(super) fn unavailable_method(requested: &str, principal: &Principal) -> Error {
    if matches!(principal, Principal::RemoteAccess(..)) {
        return Error::new(
            ErrorCode::NotAllowed,
            "requested method is unknown or outside the remote Grant",
        );
    }
    let suggestions = method_suggestions(requested, principal);
    let message = if suggestions.is_empty() {
        "Method unavailable. Use api.methods for callable names.".to_owned()
    } else {
        format!(
            "Method unavailable. Did you mean {}?",
            suggestions.join(", ")
        )
    };
    Error::new(ErrorCode::Unsupported, message)
}

fn edit_distance(left: &str, right: &str) -> usize {
    let left = left.chars().collect::<Vec<_>>();
    let right = right.chars().collect::<Vec<_>>();
    let mut previous = (0..=right.len()).collect::<Vec<_>>();
    for (row, left_char) in left.iter().enumerate() {
        let mut current = Vec::with_capacity(right.len() + 1);
        current.push(row + 1);
        for (column, right_char) in right.iter().enumerate() {
            let substitution = previous[column] + if left_char == right_char { 0 } else { 1 };
            current.push(
                (current[column] + 1)
                    .min(previous[column + 1] + 1)
                    .min(substitution),
            );
        }
        previous = current;
    }
    previous[right.len()]
}

fn visible(method: &Method, principal: &Principal) -> bool {
    matches!(
        principal,
        Principal::Owner
            | Principal::Agent { .. }
            | Principal::Attempt(..)
            | Principal::RemoteAccess(..)
    ) && super::auth::authorize_rpc_method(principal, method.name, Some(method)).is_ok()
}

fn grant_documentation<'a>(text: &'a str, principal: &Principal) -> Cow<'a, str> {
    if !matches!(principal, Principal::RemoteAccess(..)) {
        return Cow::Borrowed(text);
    }
    // Registry prose, examples and schema descriptions share the same method
    // vocabulary. Drop references the caller cannot resolve through discovery.
    let permitted = |sentence: &str| {
        sentence
            .split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '.'))
            .filter_map(|word| {
                let name = word.trim_matches('.');
                method(name).or_else(|| method(name.strip_prefix("swarm.")?))
            })
            .all(|operation| visible(operation, principal))
    };
    if permitted(text) {
        Cow::Borrowed(text)
    } else {
        let retained = text.split_inclusive(". ").filter(|part| permitted(part));
        Cow::Owned(retained.collect::<String>().trim_end().to_owned())
    }
}

fn grant_help_values(value: &mut Value, principal: &Principal) {
    match value {
        Value::String(text) => {
            if let Cow::Owned(filtered) = grant_documentation(text, principal) {
                *text = filtered;
            }
        }
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|value| grant_help_values(value, principal)),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|value| grant_help_values(value, principal)),
        _ => {}
    }
}

impl Router {
    fn local_manager_methods(&self, principal: &Principal) -> Result<(bool, bool)> {
        if !matches!(principal, Principal::Agent { .. }) {
            return Ok((true, true));
        }
        let manager = self
            .inner
            .store
            .read(|snapshot| snapshot.local_project_manager(&super::principal_name(principal)))?;
        Ok((
            manager.is_some(),
            manager.is_some_and(|a| a.decision_registration_revision.is_some()),
        ))
    }

    fn discovery_principal<'a>(
        &self,
        principal: &'a Principal,
        method: &str,
    ) -> Result<Cow<'a, Principal>> {
        match principal {
            Principal::RemoteAccess(_, context) => Ok(Cow::Owned(Principal::RemoteAccess(
                self.current_remote_grant(context, method)?,
                context.clone(),
            ))),
            _ => Ok(Cow::Borrowed(principal)),
        }
    }

    pub(super) fn profile_command_issues(
        &self,
        missing: Vec<(String, String, String)>,
        installations: &[(&str, Value)],
    ) -> Vec<ProfileCommandIssue> {
        use eliot_core::api::harness::HarnessCandidate;

        let policy = self.secret_policy_snapshot();
        missing
            .into_iter()
            .filter_map(|(profile, harness, configured_cmd)| {
                let replacement = installations
                    .iter()
                    .find(|(name, _)| *name == harness)
                    .and_then(|(_, installation)| {
                        let cmd = installation.get("cmd")?.as_str()?.to_owned();
                        let version = installation
                            .get("version")
                            .and_then(Value::as_str)
                            .map(str::to_owned);
                        Some(HarnessCandidate { cmd, version })
                    })
                    .filter(|candidate| !policy.contains_value(&json!(candidate)));
                let issue = ProfileCommandIssue {
                    profile,
                    harness,
                    configured_cmd,
                    replacement,
                };
                let data = serde_json::to_value(&issue).ok()?;
                (issue.validate().is_ok() && !policy.contains_value(&data)).then_some(issue)
            })
            .take(eliot_core::api::MAX_LISTED_PROFILES)
            .collect()
    }

    pub(super) async fn methods(
        &self,
        params: RpcParams<'_, eliot_core::api::discovery::MethodsRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::discovery::MethodsResponse>> {
        let request: MethodsRequest = params.decode()?;
        request.validate()?;
        let current = self.discovery_principal(principal, "api.methods")?;
        let principal = current.as_ref();
        if request.include_schemas {
            super::auth::authorize_rpc_method(principal, "api.help", method("api.help"))?;
        }
        let query = request.query.as_deref().unwrap_or("");
        let (manager_tasks, decisions) = self.local_manager_methods(principal)?;
        let mut selected: Vec<_> = METHODS
            .iter()
            .filter(|m| visible(m, principal))
            .filter(|m| manager_tasks || !PROJECT_MANAGER_TASK_METHODS.contains(&m.name))
            .filter(|m| decisions || m.name != CURRENT_PROJECT_DECISIONS)
            .filter(|m| request.after.as_deref().is_none_or(|after| m.name > after))
            .map(|m| (m, grant_documentation(m.summary, principal)))
            .filter(|(m, summary)| m.name.contains(query) || summary.contains(query))
            .collect();
        selected.sort_by_key(|(m, _)| m.name);
        let limit = request.limit.unwrap_or(20);
        let count = selected.len();
        let mut methods = Vec::with_capacity(count.min(limit));
        let mut page_bytes = r#"{"methods":[],"next":null}"#.len();
        for (index, (entry, summary)) in selected.into_iter().take(limit).enumerate() {
            let mut row = MethodSummary {
                method: entry.name.to_owned(),
                summary: request.full.then(|| summary.into_owned()),
                request_schema: request
                    .include_schemas
                    .then(|| entry.request_schema().clone()),
                response_schema: request
                    .include_schemas
                    .then(|| entry.response_schema().clone()),
            };
            if request.include_schemas {
                if matches!(principal, Principal::RemoteAccess(..)) {
                    for schema in row
                        .request_schema
                        .iter_mut()
                        .chain(&mut row.response_schema)
                    {
                        grant_help_values(schema, principal);
                    }
                }
                page_bytes += json_size(&row)? + usize::from(index != 0);
                // Each non-final row must fit with its name as the cursor, since
                // the following row may exceed the remaining byte budget.
                let cursor_bytes = if index + 1 < count {
                    json_size(entry.name)?
                } else {
                    "null".len()
                };
                if page_bytes - "null".len() + cursor_bytes > MAX_METHOD_SCHEMA_BYTES {
                    if methods.is_empty() {
                        return Err(discovery_too_large());
                    }
                    break;
                }
            }
            methods.push(row);
        }
        let next = methods
            .last()
            .filter(|_| methods.len() < count)
            .map(|last| last.method.clone());
        encode(MethodsResponse { methods, next })
    }

    async fn identity(&self, principal: &Principal) -> Result<IdentityResponse> {
        match principal {
            Principal::Owner => Ok(IdentityResponse {
                principal:"owner".to_owned(), agent_id:None, generation:None,
                allowed_scopes:vec!["global".to_owned(), "project:<name>".to_owned(), "mailbox:<agent>".to_owned()],
                limits:"Owner authority; native actions still require the target generation's advertised capabilities.".to_owned(),
            }),
            Principal::Agent { id, generation } => {
                let agent = self.inner.store.read(|snapshot| snapshot.get_agent(id))?
                    .ok_or_else(|| Error::new(ErrorCode::NotFound, "authenticated Agent no longer exists"))?;
                Ok(IdentityResponse {
                    principal:"agent".to_owned(), agent_id:Some(id.clone()), generation:Some(*generation),
                    allowed_scopes:vec!["global".to_owned(), format!("project:{}", agent.project_scope()), format!("mailbox:{id}")],
                    limits:"Variables default to your project. Global variables are read-only for Agents; other-project variables reject. agent.list follows your frozen control scope (self, subtree, or project); event visibility is self-scoped. Mail send addresses concrete Agents; mailbox reads/acks are self-only. Agent control/read visibility and approved child profiles remain checked at the existing authority boundaries.".to_owned(),
                })
            }
            Principal::Attempt(scope, _) => Ok(IdentityResponse {
                principal: "attempt".to_owned(),
                agent_id: None,
                generation: None,
                allowed_scopes: vec![format!("task:{}", scope.task)],
                limits: "Use who for this project. Exchange queued mail with task:<id> on contract:<name> threads. Task submissions and mail require the active Attempt and revision.".to_owned(),
            }),
            _ => Err(Error::new(ErrorCode::NotAllowed, "principal has no discovery authority")),
        }
    }

    pub(super) async fn caller_identity(
        &self,
        params: RpcParams<'_, eliot_core::api::discovery::IdentityRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::discovery::IdentityResponse>> {
        let _: IdentityRequest = params.decode()?;
        encode(self.identity(principal).await?)
    }

    pub(super) async fn method_help(
        &self,
        params: RpcParams<'_, eliot_core::api::discovery::MethodHelpRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::discovery::MethodHelpResponse>> {
        let request: MethodHelpRequest = params.decode()?;
        request.validate()?;
        let current = self.discovery_principal(principal, "api.help")?;
        let principal = current.as_ref();
        let allowed = if request.method == CURRENT_PROJECT_DECISIONS {
            self.local_manager_methods(principal)?.1
        } else {
            !PROJECT_MANAGER_TASK_METHODS.contains(&request.method.as_str())
                || self.local_manager_methods(principal)?.0
        };
        let Some(method) = METHODS
            .iter()
            .find(|m| m.name == request.method && allowed && visible(m, principal))
        else {
            return Err(unavailable_method(&request.method, principal));
        };
        let full = request.full.unwrap_or(false);
        // The registry has already authorized this method. Remote help has no
        // local Agent identity or coordination scopes to fill into its metadata.
        let identity = match principal {
            Principal::RemoteAccess(..) => None,
            _ => Some(self.identity(principal).await?),
        };
        let aliases: &[&str] = match method.name {
            "api.identity" => &["swarm identity"],
            "project.transfer" => &["swarm project transfer"],
            CURRENT_PROJECT_DECISIONS => &["swarm project decision current"],
            "project.assignment.get" => &["swarm project assignment get"],
            "project.assignment.usage" => &["swarm project assignment usage"],
            "project.assignment.claim" => &["swarm project assignment claim"],
            "project.assignment.launch" => &["swarm project assignment launch"],
            "project.assignment.release" => &["swarm project assignment release"],
            "project.broadcast" => &["swarm project broadcast"],
            "who" => &["swarm who"],
            "claim.set" => &["swarm claim set"],
            "claim.list" => &["swarm claim list"],
            "claim.release" => &["swarm claim release"],
            "mail.send" => &["swarm msg send"],
            "mail.inbox" => &["swarm msg inbox", "swarm inbox (Agent)"],
            "owner.inbox" => &["swarm inbox"],
            "owner.inbox.aged" => &["swarm inbox --aged"],
            "auth.login" => &["swarm auth login"],
            "binding.list" => &["swarm binding list"],
            "binding.get" => &["swarm binding get"],
            "task.done" => &["swarm task done"],
            "task.note" => &["swarm task note"],
            "task.blocked" => &["swarm task blocked"],
            "owner.decide.bulk" => &["swarm inbox apply"],
            "mail.read" => &["swarm msg show"],
            "mail.ack" => &["swarm msg ack"],
            "var.set" => &["swarm var set"],
            "var.get" => &["swarm var get"],
            "var.list" => &["swarm var list"],
            "swarm.wait" => &["swarm wait"],
            "swarm.reparent" => &["swarm reparent"],
            "swarm.handoff" => &["swarm handoff"],
            "swarm.switch" => &["swarm switch"],
            "chat.organization" => &["swarm chat organization"],
            "chat.attach" => &["swarm chat attach"],
            "chat.detach" => &["swarm chat detach"],
            "chat.tag" => &["swarm chat tag"],
            "chat.group" => &["swarm chat group"],
            "command.cancel" => &["swarm cmd cancel"],
            _ => &[],
        };
        let mut unsupported = vec!["A method listing grants no additional authority. Unsupported native verbs reject; inspect agent.get for the exact target generation's capabilities.".to_owned()];
        if method.name.starts_with("mail.") {
            unsupported.push(
                "mail.send modes send, steer and inject are unsupported; only queue is connected."
                    .to_owned(),
            );
        }
        if method.name.starts_with("var.") {
            unsupported.push("tree variable scopes are unsupported.".to_owned());
        }
        if method.name == "goal.get" {
            unsupported.push("native Goal mode is unsupported.".to_owned());
        }
        let mut example = (method.example)();
        if matches!(principal, Principal::RemoteAccess(..)) && method.name == "api.help" {
            example["method"] = json!(method.name);
        }
        // Examples use the caller's actual Agent where a concrete self target
        // is useful. IDs for retained resources must be replaced by a real id.
        if let Some(id) = identity
            .as_ref()
            .and_then(|identity| identity.agent_id.as_deref())
            && method.name == "mail.send"
        {
            example["to"] = json!([id]);
        }
        if matches!(principal, Principal::Owner) && method.name.starts_with("var.") {
            example["scope"] = json!("global");
        }
        if matches!(principal, Principal::Owner)
            && matches!(
                method.name,
                "mail.inbox" | "mail.read" | "mail.ack" | "claim.set" | "claim.release"
            )
        {
            example["agent"] = json!("a1");
        }
        let scopes = identity
            .as_ref()
            .filter(|_| full)
            .map_or_else(Vec::new, |identity| {
                method_scopes(method.name, principal, identity)
            });
        // Compact by default: compact field descriptors (requiredness,
        // types, enums, nested shapes and documented constraints) stand in
        // for the full JSON Schemas (fields, one example, limits).
        // `full: true` restores both schemas for callers that need exact
        // shapes.
        let input = method.request_schema();
        let fields: Vec<String> = compact_field_descriptors(input);
        let (request_schema, response_schema) = if full {
            (Some(input.clone()), Some(method.response_schema().clone()))
        } else {
            (None, None)
        };
        let help = MethodHelpResponse {
            method: method.name.to_owned(),
            summary: method.summary.to_owned(),
            cli_aliases: if full {
                aliases.iter().map(|s| (*s).to_owned()).collect()
            } else {
                Vec::new()
            },
            fields,
            request_schema,
            response_schema,
            example: json!({"method":method.name,"params":example}),
            mutation_id: if matches!(principal, Principal::RemoteAccess(..))
                && is_mutation_id_method(method.name)
            {
                "Supply and retain a fresh ULID in id before sending. To recover a lost reply, resend the identical payload with that same id.".to_owned()
            } else if full || method.name.starts_with("inference.") {
                mutation_id_help(method).to_owned()
            } else if is_mutation_id_method(method.name) {
                "Direct callers supply a fresh ULID in id. MCP can mint one. Reuse the same id for exact retries.".to_owned()
            } else {
                String::new()
            },
            scopes,
            limits: method_limits(method.name).to_owned(),
            unsupported: if full { unsupported } else { Vec::new() },
        };
        encode_for_caller(help, Some(principal))
    }
}

fn mutation_id_help(method: &Method) -> &'static str {
    if is_read_only(method.name) {
        "Read-only operation."
    } else if !is_mutation_id_method(method.name) {
        let properties = &method.request_schema()["properties"];
        if properties.get("expected_revision").is_some() || properties.get("expected_rev").is_some()
        {
            "The expected revision guards this edit. Read back the file after an uncertain result."
        } else {
            "Verify the operation's outcome before retrying."
        }
    } else if method.name.starts_with("inference.") {
        "Supply a caller-retained literal ULID before send; do not omit it. After a lost reply retry with that same id and identical semantic payload, or read inference.write.get. Never allocate another id to recover an uncertain mutation."
    } else {
        "id is optional on MCP: omit it and the server mints a ULID and returns it in the reply; retry with that same id. Otherwise supply a fresh caller-retained ULID in id before the first write. Retry only with that same id, principal, method and identical semantic payload. Never mint another id after an uncertain outcome; read back the retained result. The example id is illustrative; replace it for a new write."
    }
}

/// Compact field descriptors for a request DTO schema: one entry per
/// top-level property, sorted by name, each carrying the field name,
/// requiredness, type, enum values, nested shape and documented
/// constraints, derived from the schemars DTO schema (draft 2020-12).
/// Compact help carries these instead of the full JSON Schemas; `full:
/// true` restores both schemas for callers that need exact shapes.
fn compact_field_descriptors(schema: &Value) -> Vec<String> {
    let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
        return Vec::new();
    };
    let mut names: Vec<&String> = properties.keys().collect();
    names.sort();
    names
        .iter()
        .map(|name| describe_field(schema, properties, name))
        .collect()
}

/// One `name (required|optional): type [bounds] - documented constraints`
/// descriptor. Descriptions collapse to one line; nested objects render
/// their property names with requiredness marks one level deep.
fn describe_field(root: &Value, properties: &serde_json::Map<String, Value>, name: &str) -> String {
    let required = root
        .get("required")
        .and_then(Value::as_array)
        .is_some_and(|required| required.iter().any(|entry| entry.as_str() == Some(name)));
    let property = properties.get(name);
    // Types resolve through `$ref`, but documented constraints live on the
    // property beside the reference (schemars emits `description` there),
    // so descriptions and bounds prefer the property and fall back to the
    // resolved target.
    let node = property.map(|node| resolve_ref(root, node));
    let mut descriptor = format!(
        "{name} ({}): {}",
        if required { "required" } else { "optional" },
        node.map(|node| describe_type(root, node, 0))
            .unwrap_or_else(|| "any".to_owned())
    );
    let bounds = property
        .and_then(describe_bounds)
        .or_else(|| node.and_then(describe_bounds));
    if let Some(bounds) = bounds {
        descriptor.push_str(&format!(" [{bounds}]"));
    }
    let description = property
        .and_then(|node| node.get("description"))
        .and_then(Value::as_str)
        .or_else(|| {
            node.and_then(|node| node.get("description"))
                .and_then(Value::as_str)
        })
        .map(single_line)
        .filter(|description| !description.is_empty());
    if let Some(description) = description {
        descriptor.push_str(&format!(" - {description}"));
    }
    descriptor
}

/// Follow a local `$ref` (JSON pointer under `#`) to its target, up to a
/// small depth. An unresolvable reference returns the node itself.
fn resolve_ref<'a>(root: &'a Value, node: &'a Value) -> &'a Value {
    let mut current = node;
    for _ in 0..8 {
        let Some(target) = current.get("$ref").and_then(Value::as_str) else {
            return current;
        };
        let Some(path) = target.strip_prefix('#') else {
            return current;
        };
        let mut resolved = root;
        let mut ok = true;
        for segment in path.split('/').filter(|segment| !segment.is_empty()) {
            let segment = segment.replace("~1", "/").replace("~0", "~");
            match resolved.get(&segment) {
                Some(next) => resolved = next,
                None => {
                    ok = false;
                    break;
                }
            }
        }
        if !ok {
            return current;
        }
        current = resolved;
    }
    current
}

/// A readable type for one schema node: enums render their closed value
/// set, unions join their branches (explicit null branches are dropped:
/// the required marker already says whether the field may be omitted),
/// arrays name their item type and objects name their nested properties.
fn describe_type(root: &Value, node: &Value, depth: usize) -> String {
    let node = resolve_ref(root, node);
    if let Some(values) = node.get("enum").and_then(Value::as_array) {
        let mut rendered: Vec<String> = values.iter().map(render_enum_value).collect();
        rendered.sort();
        rendered.dedup();
        return format!("enum({})", rendered.join("|"));
    }
    if node.get("const").is_some() {
        return format!("const({})", node.get("const").expect("const value"));
    }
    for key in ["anyOf", "oneOf"] {
        if let Some(branches) = node.get(key).and_then(Value::as_array) {
            let mut parts = Vec::new();
            for branch in branches {
                let branch = resolve_ref(root, branch);
                if branch.get("type").and_then(Value::as_str) == Some("null")
                    || branch == &Value::Bool(false)
                {
                    continue;
                }
                if branch == &Value::Bool(true) {
                    parts.push("any".to_owned());
                    continue;
                }
                parts.push(describe_type(root, branch, depth + 1));
            }
            parts.sort();
            parts.dedup();
            if parts.is_empty() {
                return "null".to_owned();
            }
            if parts.len() == 1 {
                return parts.pop().expect("single branch");
            }
            return parts.join("|");
        }
    }
    let mut names = Vec::new();
    match node.get("type") {
        Some(Value::String(name)) if name != "null" => names.push(name.clone()),
        Some(Value::Array(list)) => {
            for name in list.iter().filter_map(Value::as_str) {
                if name != "null" {
                    names.push(name.to_owned());
                }
            }
        }
        _ => {}
    }
    if names.is_empty() {
        if node.get("properties").and_then(Value::as_object).is_some() {
            names.push("object".to_owned());
        } else if node.get("items").is_some() || node.get("prefixItems").is_some() {
            names.push("array".to_owned());
        } else {
            return "any".to_owned();
        }
    }
    let mut parts = Vec::new();
    for name in names {
        parts.push(match name.as_str() {
            "array" => format!("array<{}>", describe_items(root, node, depth)),
            "object" => describe_object_shape(root, node),
            other => other.to_owned(),
        });
    }
    parts.sort();
    parts.dedup();
    parts.join("|")
}

/// Item type for one array node: `prefixItems` renders as a tuple, a
/// missing items schema renders as `any`.
fn describe_items(root: &Value, node: &Value, depth: usize) -> String {
    if depth > 3 {
        return "any".to_owned();
    }
    if let Some(prefix) = node.get("prefixItems").and_then(Value::as_array) {
        let mut parts: Vec<String> = prefix
            .iter()
            .map(|item| describe_type(root, item, depth + 1))
            .collect();
        parts.sort();
        return format!("tuple({})", parts.join(", "));
    }
    match node.get("items") {
        None | Some(Value::Bool(false)) => "any".to_owned(),
        Some(Value::Bool(true)) => "any".to_owned(),
        Some(items) => describe_type(root, items, depth + 1),
    }
}

/// Nested shape for one object node: `{a, b*}` property names with
/// requiredness marks, one level deep.
fn describe_object_shape(root: &Value, node: &Value) -> String {
    let node = resolve_ref(root, node);
    let Some(properties) = node.get("properties").and_then(Value::as_object) else {
        return "object".to_owned();
    };
    let mut names: Vec<String> = properties.keys().cloned().collect();
    names.sort();
    for name in names.iter_mut() {
        let nested = node
            .get("required")
            .and_then(Value::as_array)
            .is_some_and(|required| required.iter().any(|entry| entry.as_str() == Some(name)));
        if nested {
            *name = format!("{name}*");
        }
    }
    format!("object{{{}}}", names.join(", "))
}

/// Structured bounds carried by one schema node: string/array/numeric
/// ranges, Eliot byte budgets, uniqueness, format and pattern. Present
/// keys render verbatim; absent keys stay absent.
fn describe_bounds(node: &Value) -> Option<String> {
    let integer = |key: &str| node.get(key).and_then(Value::as_i64);
    let mut bounds = Vec::new();
    match (integer("minLength"), integer("maxLength")) {
        (Some(min), Some(max)) => bounds.push(format!("len {min}..{max}")),
        (Some(min), None) => bounds.push(format!("len {min}..")),
        (None, Some(max)) => bounds.push(format!("len ..{max}")),
        (None, None) => {}
    }
    match (integer("minItems"), integer("maxItems")) {
        (Some(min), Some(max)) => bounds.push(format!("{min}..{max} items")),
        (Some(min), None) => bounds.push(format!("{min}.. items")),
        (None, Some(max)) => bounds.push(format!("..{max} items")),
        (None, None) => {}
    }
    match (node.get("minimum"), node.get("maximum")) {
        (Some(min), Some(max)) => bounds.push(format!("{min}..{max}")),
        (Some(min), None) => bounds.push(format!("{min}..")),
        (None, Some(max)) => bounds.push(format!("..{max}")),
        (None, None) => {}
    }
    if let Some(max) = integer("x-maxBytes") {
        bounds.push(format!("<={max}B"));
    }
    if let Some(min) = integer("x-minBytes") {
        bounds.push(format!(">={min}B"));
    }
    if node.get("uniqueItems") == Some(&Value::Bool(true)) {
        bounds.push("unique".to_owned());
    }
    if let Some(format) = node.get("format").and_then(Value::as_str) {
        bounds.push(format!("fmt={format}"));
    }
    if let Some(pattern) = node.get("pattern").and_then(Value::as_str) {
        bounds.push(format!("re={pattern}"));
    }
    if bounds.is_empty() {
        None
    } else {
        Some(bounds.join(", "))
    }
}

/// One enum value as compact JSON.
fn render_enum_value(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Collapse a documented constraint to one line for the descriptor.
fn single_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}
fn method_scopes(name: &str, principal: &Principal, identity: &IdentityResponse) -> Vec<String> {
    identity
        .allowed_scopes
        .iter()
        .filter(|scope| match name {
            "var.get" | "var.list" => scope.as_str() == "global" || scope.starts_with("project:"),
            "var.set" => {
                scope.starts_with("project:")
                    || (scope.as_str() == "global" && matches!(principal, Principal::Owner))
            }
            "mail.inbox" | "mail.read" | "mail.ack" => scope.starts_with("mailbox:"),
            // Native/process/provider selectors are described by their DTO fields;
            // they do not select one of the caller's coordination authority scopes.
            _ => false,
        })
        .cloned()
        .collect()
}

fn method_limits(name: &str) -> &'static str {
    match name {
        "owner.inbox" | "owner.inbox.aged" => {
            "Owner only. Page at most 100 current items. Continue with next, when present."
        }
        "owner.decide" => {
            "Owner only. Use the displayed kind, subject and revision with an offered choice, recommended, or snooze. Arguments fill only the chosen action's input fields."
        }
        "owner.decide.bulk" => {
            "Owner only. Bind 1 to 100 ordered decisions or recommended item refs. The daemon resumes interrupted batches with the original IDs and revisions. Read back by batch ID to see results, including skipped items."
        }
        "chat.attach" | "chat.detach" | "chat.tag" => {
            "Owner only. Placement and tags only; execution scope is untouched. At most 16 Agents per call. Retry the same id for the retained readback."
        }
        "chat.group" => {
            "Owner only. Match up to 16 case-sensitive literals on one completed retained turn. Supply the current organization link revision. Existing manual tags require replace_manual_tags. No match leaves the link as read. Retry the same id for retained readback."
        }
        "chat.organization" => {
            "Owner only. Ready grouped projection with event-watermark readback; no client-side Git discovery."
        }
        "swarm.switch" => {
            "Owner anywhere, or a manager for a worker in its controlled scope, choosing a profile or role in the worker's worktree with authority equal or narrower. Exact source generation; at most 64 selected plain SENDs. Reserve child IDs before launch preparation. Choose profile, role or ad-hoc harness/model/effort/auth/cmd. No launch prompt. launch.project continues a chat in a registered project: B runs in the target standard worktree while retaining A's authorization scope, and B's organization link records continued_from. Exact session readiness precedes atomic H2 handoff. Failure retains created B; stop separately. Same-ID replay never launches again. Finish an untransferred ready B with ordinary swarm.handoff."
        }
        "swarm.handoff" => {
            "Owner anywhere, or a manager between two workers (never itself) in its own controlled scope for caller-issued inputs only. Distinct existing Agents in the same project; exact generations and retained task SEND required. At most 64 selected plain accepted/queued SENDs and configured selector bound. A quiescent, B cleanly idle. Owner transfers live claims and children atomically. Agent handoffs leave both in place. Historical Goals remain with the source Agent. Brief first; failed/unknown brief holds successors queued until resolution or cancellation. No native resend on retry."
        }
        "command.cancel" => {
            "Owner withdraws accepted/queued SEND children of swarm.handoff; a manager cancels a SEND it issued itself while accepted/queued in its controlled scope (handoff child, ordinary SEND or own selector SEND child). Dispatched or unknown inputs cannot be cancelled. Retry the same id and command_id."
        }
        "swarm.reparent" => {
            "Owner only. Name exactly one of agent or children_of; source and parent generations are required. Same project, controlled nonterminal destination, no observe-only moved rows or cycles. Frozen profiles stay unchanged. Configured hierarchy and encoded retained-result bounds apply atomically. Retry the identical payload with the same id."
        }
        "mail.send" => {
            "Queue only. At most 100 distinct recipients, 32768 body bytes. Recipient generation is frozen at admission; configured unread mailbox limits may reject the entire fanout. Sender identity is inherited."
        }
        "mail.inbox" => {
            "At most 100 deliveries per page; Owner must supply agent, Agents may omit for self. Reading never acknowledges."
        }
        "mail.read" | "mail.ack" => {
            "Owner must supply agent, Agents may omit for self. Acknowledge at most 100 distinct exact delivery ids."
        }
        "var.set" | "var.get" => {
            "Scopes: global or project:<name>; Owner must specify scope, Agent omission selects its actual project. Only Owner writes global; Agents can read global. Key: 256 bytes; value: 16384 encoded JSON bytes; note: 1024 bytes. CAS uses expect_version; an absent key has version zero."
        }
        "var.list" => {
            "One readable global or project scope. Page up to 100 keys with versions and writers, without values. Restart pagination after a scope revision change."
        }
        "agent.discover" | "agent.history" => {
            "Metadata/history only; native support and view availability are capability-dependent. History views are subject, turns or items. No Agent is created; hook callbacks are private plugin traffic."
        }
        "command.submit" => {
            "args is the verb-specific DTO object. Inspect agent.get for the exact target generation's native capabilities; unsupported operations reject. Turn/request-sensitive operations require exact bindings. CLI wait is client-side, not an agent.wait method. Agent child launch (verb launch with parent): omit profile_snapshot (the daemon freezes it from the named profile); omit profile to reuse the parent snapshot verbatim or name an approved child_profiles entry (same harness allows its own model and effort with inherited native authority); workspace identifies the parent source checkout (a different workspace rejects); launch creates a separate managed worktree in the same repository, with an optional branch name; explicit base requires worktree and is limited to the parent branch history; parent defaults to self; project/control inherited, capacity charged to the child's Account. The Owner may override project Goal defaults individually. Other callers may only tighten an inherited policy. Executable check overrides and escalation require the Owner. args.no_policy records a reason and skips inherited project policy. Explicit Goals still use Task admission."
        }
        "events.read" | "events.subscribe" => {
            "At most 1000 events per page and the encoded event-page byte budget; subscribe waits at most 30000 ms. Agent events remain self-scoped. History gaps do not authorize replay."
        }
        "goal.get" => "Read historical Agent Goals in Eliot mode. Managed work uses Tasks.",
        "claim.set" | "claim.list" | "claim.release" | "who" => {
            "Advisory attribution only; claims grant no write authority. Owner must select the subject Agent for claim writes; Agents act as self. Results retain configured claim/attribution bounds."
        }
        _ => {
            "Live generation, visibility, retained-resource existence and native capability checks remain at the existing transaction/effect boundaries."
        }
    }
}

fn encode<T: serde::Serialize>(value: T) -> Result<RpcReply<T>> {
    encode_for_caller(value, None)
}

fn encode_for_caller<T: serde::Serialize>(
    value: T,
    principal: Option<&Principal>,
) -> Result<RpcReply<T>> {
    let mut value = RpcReply::encode(value).map_err(|_| discovery_encoding_error())?;
    if let Some(principal @ Principal::RemoteAccess(..)) = principal {
        grant_help_values(value.as_value_mut(), principal);
    }
    if json_size(value.as_value())? > MAX_METHOD_SCHEMA_BYTES {
        return Err(discovery_too_large());
    }
    Ok(value)
}

fn json_size(value: &(impl serde::Serialize + ?Sized)) -> Result<usize> {
    serde_json::to_vec(value)
        .map(|encoded| encoded.len())
        .map_err(|_| discovery_encoding_error())
}

fn discovery_encoding_error() -> Error {
    Error::new(
        ErrorCode::Internal,
        "discovery response could not be encoded",
    )
}

fn discovery_too_large() -> Error {
    Error::new(
        ErrorCode::FrameTooLarge,
        "discovery response exceeds its 256 KiB bound",
    )
}
