//! Pure edits of the unified settings sections the Settings page drafts.
//!
//! Each draft is the JSON value `settings.read` returned for one section
//! (`routing`, `projects`, `automation`, `cloud_mcp`), changed in place and
//! sent back whole by `settings.save`, which is a complete replacement of the
//! named section. Fields the page does not show (a project's Git remotes or
//! interpreters, the automation backlog limit and Run grant) ride along
//! unchanged. Nothing here decides validity: the daemon validates every save,
//! dry run first when asked. Wire shapes: [`eliot_core::api::config_views`];
//! a project's `policy` block is the canonical `[projects.ID.policy]` shape
//! of `docs/spec/configuration.md`.

use eliot_core::ErrorCode;
use eliot_core::api::{SettingsHistoryEntry, SettingsHistoryStatus, SettingsSaveResponse};
use eliot_core::{RouteQuotaStatus, RouteSkipReason, RoutingDecision};
use serde_json::{Map, Value, json};

/// The routing roles every launch path knows, shown even when unset.
pub const ROLES: [&str; 4] = ["default", "manager", "worker", "audit"];

/// `[routing]` keys that are settings rather than candidate roles.
const ROUTING_SETTINGS: [&str; 3] = ["on_provider_failure", "auto_handoff", "handoff_fallback"];

/// The Cloud MCP fields, in form order, with their labels.
pub const CLOUD_FIELDS: [(&str, &str); 6] = [
    ("cloudflared_executable", "cloudflared executable"),
    ("tunnel_id", "Tunnel id"),
    ("credentials_file", "Tunnel credentials file"),
    ("hostname", "Public hostname"),
    ("access_team_name", "Access team name"),
    ("access_audience_tag", "Access audience tag"),
];

/// The editable fields of one assignment, besides its role and capacity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AssignmentField {
    Folder,
    Workspace,
    Interval,
}

impl AssignmentField {
    fn key(self) -> &'static str {
        match self {
            Self::Folder => "folder",
            Self::Workspace => "workspace",
            Self::Interval => "interval",
        }
    }
}

fn object(value: &mut Value) -> &mut Map<String, Value> {
    if !value.is_object() {
        *value = Value::Object(Map::new());
    }
    value.as_object_mut().expect("just made an object")
}

fn strings(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

/// A name the daemon accepts for a role, project or assignment key.
pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
}

/// The roles to show: the four standard roles, then any others the draft has.
pub fn routing_roles(draft: &Value) -> Vec<String> {
    let mut roles: Vec<String> = ROLES.iter().map(|role| (*role).to_owned()).collect();
    if let Some(map) = draft.as_object() {
        roles.extend(
            map.keys()
                .filter(|key| {
                    !ROUTING_SETTINGS.contains(&key.as_str()) && !ROLES.contains(&key.as_str())
                })
                .cloned(),
        );
    }
    roles
}

/// The ordered candidate profiles of `role`.
pub fn candidates(draft: &Value, role: &str) -> Vec<String> {
    strings(draft.get(role))
}

fn set_candidates(draft: &mut Value, role: &str, list: Vec<String>) {
    let map = object(draft);
    if list.is_empty() && role != "default" {
        // An unset role is a routing miss, like an empty one; leave it out.
        map.remove(role);
    } else {
        map.insert(role.to_owned(), json!(list));
    }
}

/// Append `profile` to `role` (no duplicates).
pub fn routing_add(draft: &mut Value, role: &str, profile: &str) {
    let mut list = candidates(draft, role);
    if !list.iter().any(|name| name == profile) {
        list.push(profile.to_owned());
        set_candidates(draft, role, list);
    }
}

/// Remove the candidate at `index` of `role`.
pub fn routing_remove(draft: &mut Value, role: &str, index: usize) {
    let mut list = candidates(draft, role);
    if index < list.len() {
        list.remove(index);
        set_candidates(draft, role, list);
    }
}

/// Move the candidate at `index` one place earlier (`up`) or later.
pub fn routing_move(draft: &mut Value, role: &str, index: usize, up: bool) {
    let mut list = candidates(draft, role);
    let other = if up {
        index.checked_sub(1)
    } else {
        Some(index + 1)
    };
    if let Some(other) = other.filter(|other| *other < list.len() && index < list.len()) {
        list.swap(index, other);
        set_candidates(draft, role, list);
    }
}

/// Add an empty extra role; it is saved once it has a candidate.
pub fn routing_add_role(draft: &mut Value, role: &str) -> Result<(), String> {
    if !valid_name(role) {
        return Err("Role names use letters, digits, - and _.".to_owned());
    }
    if routing_roles(draft).iter().any(|known| known == role) {
        return Err(format!("{role} is already listed."));
    }
    if ROUTING_SETTINGS.contains(&role) {
        return Err("That name is reserved for a routing setting.".to_owned());
    }
    object(draft).insert(role.to_owned(), json!([]));
    Ok(())
}

/// Roles with no candidates are left out of a save (except `default`).
pub fn routing_for_save(draft: &Value) -> Value {
    let mut clean = draft.clone();
    let map = object(&mut clean);
    map.retain(|role, list| role == "default" || list.as_array().is_none_or(|l| !l.is_empty()));
    map.entry("default").or_insert_with(|| json!([]));
    clean
}

/// Project ids in draft order.
pub fn project_ids(draft: &Value) -> Vec<String> {
    draft
        .as_object()
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default()
}

/// The checkout path of a project.
pub fn project_path(draft: &Value, id: &str) -> String {
    draft
        .get(id)
        .and_then(|project| project.get("path"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// The profile allowlist of a project.
pub fn project_profiles(draft: &Value, id: &str) -> Vec<String> {
    strings(draft.get(id).and_then(|project| project.get("profiles")))
}

/// The approved actions of a project, comma separated.
pub fn project_actions(draft: &Value, id: &str) -> String {
    strings(draft.get(id).and_then(|project| project.get("actions"))).join(", ")
}

fn project_mut<'a>(draft: &'a mut Value, id: &str) -> Option<&'a mut Map<String, Value>> {
    draft.get_mut(id).and_then(Value::as_object_mut)
}

pub fn set_project_path(draft: &mut Value, id: &str, path: &str) {
    if let Some(project) = project_mut(draft, id) {
        project.insert("path".to_owned(), json!(path.trim()));
    }
}

/// Allow (or stop allowing) `profile` in a project; the order of the
/// remaining entries is kept.
pub fn set_project_profile(draft: &mut Value, id: &str, profile: &str, allowed: bool) {
    let mut list = project_profiles(draft, id);
    list.retain(|name| name != profile);
    if allowed {
        list.push(profile.to_owned());
    }
    if let Some(project) = project_mut(draft, id) {
        project.insert("profiles".to_owned(), json!(list));
    }
}

/// Set the actions from comma- or space-separated text.
pub fn set_project_actions(draft: &mut Value, id: &str, text: &str) {
    let actions: Vec<&str> = text
        .split([',', ' ', '\n'])
        .map(str::trim)
        .filter(|action| !action.is_empty())
        .collect();
    if let Some(project) = project_mut(draft, id) {
        project.insert("actions".to_owned(), json!(actions));
    }
}

/// One project's launch policy as the editor shows it: text the owner
/// types, turned into the settings shape only on Validate or Save. Which
/// combinations are valid is the settings store's decision.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PolicyFields {
    /// The check's explicit argv, one argument per entry (never a shell
    /// line: the daemon runs it without a shell).
    pub argv: Vec<String>,
    /// The check deadline in seconds (`check.deadline_ms` / 1000); empty
    /// uses the Goal check default.
    pub deadline_s: String,
    pub at_turn_end: bool,
    /// `check.check_timeout_retry_safe`: the check is safe to repeat after
    /// a timeout.
    pub retry_safe: bool,
    pub max_rounds: String,
    /// `budget.max_cost`: an amount in the native unit and that unit.
    pub cost_amount: String,
    pub cost_unit: String,
    /// Project-relative globs, one per entry.
    pub scope: Vec<String>,
    pub check_inputs: Vec<String>,
}

/// `policy.budget.max_rounds` when omitted: the Goal default of
/// `docs/spec/configuration.md` (`[projects.ID.policy]`).
pub const DEFAULT_POLICY_ROUNDS: i64 = 3;

/// `policy.budget.max_audits` when omitted: the documented default of
/// audit and continuation cycles for a blocked Goal.
pub const DEFAULT_POLICY_AUDITS: i64 = 2;

/// A project's audit cycles per blocked Goal (`policy.budget.max_audits`,
/// else the default), as the projects section reads.
pub fn policy_max_audits(draft: &Value, id: &str) -> i64 {
    draft
        .get(id)
        .and_then(|project| project.pointer("/policy/budget/max_audits"))
        .and_then(Value::as_i64)
        .unwrap_or(DEFAULT_POLICY_AUDITS)
}

/// The lists of a policy that the editor shows one entry per field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolicyList {
    Argv,
    Scope,
    CheckInputs,
}

impl PolicyFields {
    /// Whether nothing is set: saving removes the policy block.
    pub fn is_empty(&self) -> bool {
        Self {
            argv: entries(&self.argv),
            scope: entries(&self.scope),
            check_inputs: entries(&self.check_inputs),
            deadline_s: self.deadline_s.trim().to_owned(),
            max_rounds: self.max_rounds.trim().to_owned(),
            cost_amount: self.cost_amount.trim().to_owned(),
            cost_unit: self.cost_unit.trim().to_owned(),
            ..self.clone()
        } == Self::default()
    }

    /// Whether launches in the project install the policy Goal: the
    /// policy has a check (a budget, scope or check inputs require one).
    pub fn installs_goal(&self) -> bool {
        !entries(&self.argv).is_empty()
    }

    /// The check argv as saved.
    pub fn check_argv(&self) -> Vec<String> {
        entries(&self.argv)
    }

    /// The rounds the policy Goal allows: `budget.max_rounds`, else the
    /// documented default.
    pub fn rounds(&self) -> i64 {
        self.max_rounds
            .trim()
            .parse()
            .unwrap_or(DEFAULT_POLICY_ROUNDS)
    }

    pub fn list(&self, list: PolicyList) -> &[String] {
        match list {
            PolicyList::Argv => &self.argv,
            PolicyList::Scope => &self.scope,
            PolicyList::CheckInputs => &self.check_inputs,
        }
    }

    pub fn list_mut(&mut self, list: PolicyList) -> &mut Vec<String> {
        match list {
            PolicyList::Argv => &mut self.argv,
            PolicyList::Scope => &mut self.scope,
            PolicyList::CheckInputs => &mut self.check_inputs,
        }
    }
}

/// `amount` with `scale` implied decimals, exactly ("1.5", 3 → 1500).
fn parse_fixed(text: &str, scale: u32, what: &str) -> Result<i64, String> {
    let text = text.trim();
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let digits = |part: &str| part.chars().all(|ch| ch.is_ascii_digit());
    if whole.is_empty() && fraction.is_empty()
        || !digits(whole)
        || !digits(fraction)
        || fraction.len() > scale as usize
    {
        return Err(format!(
            "{what} must be a number with at most {scale} decimals."
        ));
    }
    let fraction = format!("{fraction:0<width$}", width = scale as usize);
    format!("{whole}{fraction}")
        .trim_start_matches('0')
        .parse::<i64>()
        .or_else(|error| match error.kind() {
            std::num::IntErrorKind::Empty => Ok(0),
            _ => Err(format!("{what} is too large.")),
        })
}

/// `value` with `scale` implied decimals as text, trailing zeros dropped.
fn format_fixed(value: i64, scale: u32) -> String {
    if value < 0 {
        return format!("-{}", format_fixed(value.saturating_neg(), scale));
    }
    let divisor = 10_i64.pow(scale);
    let fraction = format!(
        "{:0width$}",
        value.rem_euclid(divisor),
        width = scale as usize
    );
    let fraction = fraction.trim_end_matches('0');
    if fraction.is_empty() {
        value.div_euclid(divisor).to_string()
    } else {
        format!("{}.{fraction}", value.div_euclid(divisor))
    }
}

/// A list's entries as saved: each trimmed, blank entries dropped; nothing
/// is split, so every entry round-trips as typed.
fn entries(list: &[String]) -> Vec<String> {
    list.iter()
        .map(|entry| entry.trim())
        .filter(|entry| !entry.is_empty())
        .map(str::to_owned)
        .collect()
}

/// A project's policy as read (`policy` of its settings entry).
pub fn policy_fields(draft: &Value, id: &str) -> PolicyFields {
    let Some(policy) = draft.get(id).and_then(|project| project.get("policy")) else {
        return PolicyFields::default();
    };
    let check = policy.get("check");
    let cost = policy
        .get("budget")
        .and_then(|budget| budget.get("max_cost"));
    PolicyFields {
        argv: strings(check.and_then(|check| check.get("argv"))),
        deadline_s: check
            .and_then(|check| check.get("deadline_ms"))
            .and_then(Value::as_i64)
            .map(|ms| format_fixed(ms, 3))
            .unwrap_or_default(),
        at_turn_end: check
            .and_then(|check| check.get("at_turn_end"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
        retry_safe: check
            .and_then(|check| check.get("check_timeout_retry_safe"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
        max_rounds: policy
            .get("budget")
            .and_then(|budget| budget.get("max_rounds"))
            .and_then(Value::as_i64)
            .map(|rounds| rounds.to_string())
            .unwrap_or_default(),
        cost_amount: cost
            .and_then(|cost| cost.get("amount_micros"))
            .and_then(Value::as_i64)
            .map(|micros| format_fixed(micros, 6))
            .unwrap_or_default(),
        cost_unit: cost
            .and_then(|cost| cost.get("unit"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        scope: strings(policy.get("scope")),
        check_inputs: strings(policy.get("check_inputs")),
    }
}

/// Write the editor's fields as the project's `policy` block (removed when
/// every field is empty). Only text that has no settings shape at all (a
/// deadline that is not a number) is refused here; the store judges the rest.
pub fn set_policy(draft: &mut Value, id: &str, fields: &PolicyFields) -> Result<(), String> {
    let Some(project) = project_mut(draft, id) else {
        return Err("The project is no longer in the settings.".to_owned());
    };
    if fields.is_empty() {
        project.remove("policy");
        return Ok(());
    }
    // Edit the stored block in place: keys this editor does not show stay.
    let mut policy = match project.get("policy") {
        Some(Value::Object(policy)) => policy.clone(),
        _ => Map::new(),
    };
    let argv = entries(&fields.argv);
    if argv.is_empty()
        && fields.deadline_s.trim().is_empty()
        && !fields.at_turn_end
        && !fields.retry_safe
    {
        policy.remove("check");
    } else {
        let mut check = match policy.get("check") {
            Some(Value::Object(check)) => check.clone(),
            _ => Map::new(),
        };
        check.insert("argv".to_owned(), json!(argv));
        if fields.deadline_s.trim().is_empty() {
            check.remove("deadline_ms");
        } else {
            check.insert(
                "deadline_ms".to_owned(),
                json!(parse_fixed(&fields.deadline_s, 3, "The deadline")?),
            );
        }
        for (key, on) in [
            ("at_turn_end", fields.at_turn_end),
            ("check_timeout_retry_safe", fields.retry_safe),
        ] {
            if on {
                check.insert(key.to_owned(), json!(true));
            } else {
                check.remove(key);
            }
        }
        policy.insert("check".to_owned(), Value::Object(check));
    }
    let mut budget = match policy.get("budget") {
        Some(Value::Object(budget)) => budget.clone(),
        _ => Map::new(),
    };
    if fields.max_rounds.trim().is_empty() {
        budget.remove("max_rounds");
    } else {
        let rounds = fields
            .max_rounds
            .trim()
            .parse::<i64>()
            .map_err(|_| "Rounds must be a whole number.".to_owned())?;
        budget.insert("max_rounds".to_owned(), json!(rounds));
    }
    match (fields.cost_amount.trim(), fields.cost_unit.trim()) {
        ("", "") => {
            budget.remove("max_cost");
        }
        ("", _) => return Err("Give the cost limit's amount.".to_owned()),
        (_, "") => return Err("Give the cost limit's unit.".to_owned()),
        (amount, unit) => {
            budget.insert(
                "max_cost".to_owned(),
                json!({"unit": unit, "amount_micros": parse_fixed(amount, 6, "The cost limit")?}),
            );
        }
    }
    policy.insert("budget".to_owned(), Value::Object(budget));
    policy.insert("scope".to_owned(), json!(entries(&fields.scope)));
    policy.insert(
        "check_inputs".to_owned(),
        json!(entries(&fields.check_inputs)),
    );
    project.insert("policy".to_owned(), Value::Object(policy));
    Ok(())
}

/// Derive a bounded valid ID from a checkout name, avoiding saved IDs.
pub fn project_id_for_folder(draft: &Value, path: &str) -> String {
    let leaf = path
        .trim_end_matches(['/', '\\'])
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("");
    let slug: String = leaf
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                ch.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    let slug = slug.trim_matches('-');
    let slug = &slug[..slug.len().min(112)];
    let base = if slug.is_empty() { "project" } else { slug };
    let mut id = base.to_owned();
    let mut suffix = 2;
    while draft.get(&id).is_some() {
        id = format!("{base}-{suffix}");
        suffix += 1;
    }
    id
}

/// Add a project allowing the listed profiles; the daemon resolves its Git
/// identity when the draft is validated or saved.
pub fn add_project(
    draft: &mut Value,
    id: &str,
    path: &str,
    profiles: &[String],
) -> Result<(), String> {
    if !valid_name(id) {
        return Err("Project ids use letters, digits, - and _.".to_owned());
    }
    if path.trim().is_empty() {
        return Err("Give the project's checkout folder.".to_owned());
    }
    if draft.get(id).is_some() {
        return Err(format!("{id} already exists."));
    }
    object(draft).insert(
        id.to_owned(),
        json!({"path": path.trim(), "profiles": profiles, "actions": []}),
    );
    Ok(())
}

pub fn remove_entry(draft: &mut Value, key: &str) {
    object(draft).remove(key);
}

/// Assignment keys of the automation draft, in order.
pub fn assignment_keys(automation: &Value) -> Vec<String> {
    automation
        .get("assignments")
        .and_then(Value::as_object)
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default()
}

fn assignment<'a>(automation: &'a Value, key: &str) -> Option<&'a Value> {
    automation.get("assignments")?.get(key)
}

fn assignment_mut<'a>(automation: &'a mut Value, key: &str) -> Option<&'a mut Map<String, Value>> {
    automation
        .get_mut("assignments")?
        .get_mut(key)?
        .as_object_mut()
}

/// A text field of an assignment.
pub fn assignment_text(automation: &Value, key: &str, field: AssignmentField) -> String {
    assignment(automation, key)
        .and_then(|entry| entry.get(field.key()))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// The role an assignment launches with (the daemon's default is `worker`).
pub fn assignment_role(automation: &Value, key: &str) -> String {
    assignment(automation, key)
        .and_then(|entry| entry.get("role"))
        .and_then(Value::as_str)
        .unwrap_or("worker")
        .to_owned()
}

/// How many Agents an assignment keeps busy.
pub fn assignment_busy(automation: &Value, key: &str) -> Option<u64> {
    assignment(automation, key)?.get("max_busy")?.as_u64()
}

/// Whether an assignment starts briefs (`enabled`, default on); off is
/// paused.
pub fn assignment_enabled(automation: &Value, key: &str) -> bool {
    assignment(automation, key)
        .and_then(|entry| entry.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(true)
}

/// Pause (false) or resume an assignment. On is the default, so resuming
/// drops the key instead of writing it.
pub fn set_assignment_enabled(automation: &mut Value, key: &str, on: bool) {
    if let Some(entry) = assignment_mut(automation, key) {
        if on {
            entry.remove("enabled");
        } else {
            entry.insert("enabled".to_owned(), json!(false));
        }
    }
}

/// What the Automations form writes for one assignment.
#[derive(Clone, Debug, PartialEq)]
pub struct AssignmentDraft {
    pub folder: String,
    pub workspace: String,
    pub role: String,
    pub max_busy: u64,
    pub interval: String,
}

/// Create an assignment or replace its form fields; its other keys
/// (`enabled`, `cleanup_on_retire`) stay. A new name must be valid and
/// unused.
pub fn put_assignment(
    automation: &mut Value,
    key: &str,
    draft: &AssignmentDraft,
    new: bool,
) -> Result<(), String> {
    if new {
        if !valid_name(key) {
            return Err("A name uses only letters, digits, - and _.".to_owned());
        }
        if assignment(automation, key).is_some() {
            return Err(format!("An automation named {key} already exists."));
        }
    }
    let assignments = object(automation)
        .entry("assignments")
        .or_insert_with(|| Value::Object(Map::new()));
    let entry = object(
        object(assignments)
            .entry(key.to_owned())
            .or_insert(json!({})),
    );
    entry.insert("folder".to_owned(), json!(draft.folder.trim()));
    entry.insert("workspace".to_owned(), json!(draft.workspace.trim()));
    entry.insert("role".to_owned(), json!(draft.role));
    entry.insert("max_busy".to_owned(), json!(draft.max_busy));
    entry.insert("interval".to_owned(), json!(draft.interval.trim()));
    Ok(())
}

pub fn remove_assignment(automation: &mut Value, key: &str) {
    if let Some(assignments) = automation
        .get_mut("assignments")
        .and_then(Value::as_object_mut)
    {
        assignments.remove(key);
    }
}

/// A Cloud MCP field's text.
pub fn cloud_field(draft: &Value, key: &str) -> String {
    draft
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

pub fn set_cloud_field(draft: &mut Value, key: &str, text: &str) {
    object(draft).insert(key.to_owned(), json!(text.trim()));
}

/// Cloud MCP is configured (an empty section removes it).
pub fn cloud_enabled(draft: &Value) -> bool {
    draft.as_object().is_some_and(|map| !map.is_empty())
}

/// Required Cloud MCP fields still blank, in form order: `None` when the
/// draft is complete. An empty section (Cloud MCP off) is complete by
/// definition; the caller decides whether an enabled-but-incomplete draft
/// may be sent (#678).
pub fn cloud_missing(cloud: &Value) -> Option<String> {
    if !cloud_enabled(cloud) {
        return None;
    }
    let missing: Vec<&str> = CLOUD_FIELDS
        .iter()
        .filter(|(key, _)| {
            cloud
                .get(*key)
                .and_then(Value::as_str)
                .is_none_or(|value| value.trim().is_empty())
        })
        .map(|(_, label)| *label)
        .collect();
    (!missing.is_empty()).then(|| missing.join(", "))
}

/// An empty form for every Cloud MCP field.
pub fn cloud_template() -> Value {
    Value::Object(
        CLOUD_FIELDS
            .iter()
            .map(|(key, _)| ((*key).to_owned(), json!("")))
            .collect(),
    )
}

/// The `[desktop]` section with the given preferences; other fields kept
/// (`window` changes only in the close write).
pub fn desktop_section(
    current: Option<&Value>,
    preferences: &crate::settings::Preferences,
) -> Value {
    use crate::settings::{MAX_COLLAPSED, MAX_COLLAPSED_KEY, MAX_FAVORITES, MAX_RECENTS};
    let mut desktop = current.cloned().unwrap_or_else(|| json!({}));
    let map = object(&mut desktop);
    map.insert("theme".to_owned(), json!(preferences.theme));
    map.insert("startup".to_owned(), json!(preferences.startup));
    let bounded = |models: &[crate::settings::ModelRef], limit: usize| {
        json!(models.iter().take(limit).collect::<Vec<_>>())
    };
    map.insert(
        "favorite_models".to_owned(),
        bounded(&preferences.favorites, MAX_FAVORITES),
    );
    map.insert(
        "recent_models".to_owned(),
        bounded(&preferences.recents, MAX_RECENTS),
    );
    // A key `[desktop]` would refuse (too long) is not remembered.
    map.insert(
        "collapsed_projects".to_owned(),
        json!(
            preferences
                .collapsed
                .iter()
                .filter(|key| !key.trim().is_empty() && key.len() <= MAX_COLLAPSED_KEY)
                .take(MAX_COLLAPSED)
                .collect::<Vec<_>>()
        ),
    );
    map.insert("last_access".to_owned(), json!(preferences.last_access));
    map.insert(
        "model_visibility".to_owned(),
        json!(
            preferences
                .visibility
                .iter()
                .take(crate::settings::MAX_VISIBILITY)
                .collect::<Vec<_>>()
        ),
    );
    map.insert(
        "collapsed_model_groups".to_owned(),
        json!(
            preferences
                .collapsed_groups
                .iter()
                .filter(|key| !key.trim().is_empty() && key.len() <= MAX_COLLAPSED_KEY)
                .take(MAX_COLLAPSED)
                .collect::<Vec<_>>()
        ),
    );
    map.insert(
        "display_names".to_owned(),
        json!(
            preferences
                .names
                .iter()
                .take(crate::settings::MAX_DISPLAY_NAMES)
                .collect::<Vec<_>>()
        ),
    );
    match preferences.panels {
        Some(panels) => {
            map.insert("panels".to_owned(), json!(panels));
        }
        None => {
            map.remove("panels");
        }
    }
    desktop
}

/// The `[profiles.*]` tables of the `profiles` section as TOML text, for the
/// form and source editor.
pub fn profiles_toml(section: &Value) -> Result<String, String> {
    if section.as_object().is_none_or(Map::is_empty) {
        return Ok(String::new());
    }
    let table = toml::Value::try_from(json!({ "profiles": section }))
        .map_err(|_| "the profiles section cannot be shown as TOML".to_owned())?;
    toml::to_string(&table).map_err(|_| "the profiles section cannot be shown as TOML".to_owned())
}

/// The `profiles` section from the editor's TOML text: only `[profiles.*]`
/// tables belong there.
pub fn profiles_from_toml(text: &str) -> Result<Value, String> {
    let table: toml::Table =
        toml::from_str(text).map_err(|error| format!("Not valid TOML: {}", error.message()))?;
    if let Some(other) = table.keys().find(|key| key.as_str() != "profiles") {
        return Err(format!(
            "Only [profiles.*] tables belong here; [{other}] has its own section."
        ));
    }
    match table.get("profiles") {
        None => Ok(json!({})),
        Some(profiles) if profiles.is_table() => serde_json::to_value(profiles)
            .map_err(|_| "the profiles cannot be read as settings".to_owned()),
        Some(_) => Err("profiles must be tables ([profiles.NAME]).".to_owned()),
    }
}

fn short(revision: &str) -> &str {
    &revision[..revision.len().min(12)]
}

/// What one Validate or Save reported, in one line.
pub fn save_note(
    dry_run: bool,
    result: &Result<SettingsSaveResponse, eliot_core::Error>,
) -> String {
    let restart = |sections: &[eliot_core::api::SettingsSection]| {
        if sections.is_empty() {
            String::new()
        } else {
            format!(
                " Restart Swarm to apply {}.",
                sections
                    .iter()
                    .map(|section| section_label(*section))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
    };
    match result {
        Ok(reply) if dry_run => format!(
            "Valid; nothing saved.{}",
            restart(&reply.restart_required)
        ),
        // Revisions and history numbers stay in Advanced (no hashes in the
        // main pages).
        Ok(reply) if reply.saved => format!("Saved.{}", restart(&reply.restart_required)),
        Ok(_) => "No change to save.".to_owned(),
        // The next read decides: the change goes again on the new revision
        // only if the sections it edits are unchanged there (see
        // `SettingsState::take`).
        Err(error) if error.code == ErrorCode::Conflict => {
            "Not saved yet: the settings changed elsewhere. Your change is kept and checked against them.".to_owned()
        }
        // Never "Saved": the read that follows shows whether it landed.
        Err(error) if crate::state::uncertain(error) => format!(
            "The save couldn't be confirmed ({}). The page shows the saved values once they are read again.",
            error.user_message()
        ),
        Err(error) if dry_run => format!("Invalid: {}", error.user_message()),
        Err(error) => format!("Not saved: {}", error.user_message()),
    }
}

/// A settings section's name in the page's words.
pub fn section_label(section: eliot_core::api::SettingsSection) -> &'static str {
    use eliot_core::api::SettingsSection as S;
    match section {
        S::Profiles => "profiles",
        S::Routing => "routing",
        S::Projects => "projects",
        S::Daemon => "daemon",
        S::Automation => "automation",
        S::Mail => "mail",
        S::CloudMcp => "Cloud MCP",
        S::Desktop => "desktop",
        S::Accounts => "accounts",
        S::Proxies => "proxies",
        S::OwnerRules => "owner rules",
    }
}

/// Who made a settings change, in words.
pub fn author_label(author: &str) -> String {
    match author {
        "owner:desktop" => "You, in the desktop".to_owned(),
        "owner:cli" => "You, with the CLI".to_owned(),
        "bootstrap" => "Swarm, at first start".to_owned(),
        "project_discovery" => "Swarm, registering an opened project".to_owned(),
        "project_cleanup" => "You, removing stale project registrations".to_owned(),
        other => other.to_owned(),
    }
}

/// One history entry as a headline and a supporting line.
pub fn history_lines(entry: &SettingsHistoryEntry) -> (String, String) {
    let sections = entry
        .changed_sections
        .iter()
        .map(|section| section_label(*section))
        .collect::<Vec<_>>()
        .join(", ");
    let status = match entry.status {
        SettingsHistoryStatus::Applied => "applied",
        SettingsHistoryStatus::Pending => "pending",
        SettingsHistoryStatus::NotApplied => "not applied",
        SettingsHistoryStatus::Unknown => "outcome unknown",
    };
    (
        format!("{} · {sections}", author_label(&entry.author)),
        format!(
            "{} · #{} · revision {} · {status}",
            utc_minute(entry.created_at),
            entry.revision,
            short(&entry.current_revision)
        ),
    )
}

/// `YYYY-MM-DD HH:MM UTC` of epoch milliseconds.
pub fn utc_minute(ms: i64) -> String {
    let days = ms.div_euclid(86_400_000);
    let minutes = ms.rem_euclid(86_400_000) / 60_000;
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02} UTC",
        minutes / 60,
        minutes % 60
    )
}

/// Why routing passed over a candidate, in words.
pub fn skip_reason(reason: RouteSkipReason) -> &'static str {
    reason.user_message()
}

/// A routing decision as a headline and one line per skipped candidate.
pub fn decision_lines(decision: &RoutingDecision) -> (String, Vec<String>) {
    let role = if decision.role == "default" {
        String::new()
    } else {
        format!(" for the {} role", decision.role)
    };
    let headline = match &decision.profile {
        Some(profile) => {
            let quota = match decision.quota_status {
                RouteQuotaStatus::Supported => "",
                RouteQuotaStatus::Unsupported => "; quota not reported",
                RouteQuotaStatus::Unknown => "; quota unknown",
            };
            format!("Routing picks {profile}{role}: {}{quota}", decision.reason)
        }
        None if decision.skipped.is_empty() => {
            format!("No model is set{role}; add one in Settings › Routing")
        }
        None => format!("No model can take this task now{role}"),
    };
    let skipped = decision
        .skipped
        .iter()
        .map(|skip| format!("Skipped {}: {}", skip.profile, skip_reason(skip.reason)))
        .collect();
    (headline, skipped)
}

/// A refused launch in words: a routing miss lists its skipped candidates
/// and says what the Owner can do.
pub fn launch_error(error: &eliot_core::Error) -> String {
    let decision = error
        .routing
        .as_deref()
        .cloned()
        .or_else(|| serde_json::from_str::<RoutingDecision>(&error.message).ok());
    match decision {
        Some(decision) if error.code == ErrorCode::RoutingUnavailable => {
            let (headline, skipped) = decision_lines(&decision);
            let mut text = headline;
            if !skipped.is_empty() {
                text.push_str(&format!(" ({})", skipped.join("; ")));
            }
            // "No model is set" already names Settings › Routing.
            if decision.profile.is_some() || !decision.skipped.is_empty() {
                text.push_str(". Pick a model or change Settings › Routing");
            }
            text.push('.');
            text
        }
        _ => error.to_string(),
    }
}

/// One edit of the `[daemon]` section at a JSON pointer ("/attention/
/// no_progress/enabled"): a switch or dropdown saves at once, a typed
/// number or text when typing rests.
#[derive(Clone, Debug, PartialEq)]
pub enum DaemonEdit {
    Switch(&'static str, bool),
    /// A whole number; `None` (an empty box) removes the key, which the
    /// daemon reads as its default or as "off" for a retention window.
    Number(&'static str, Option<f64>),
    Choice(&'static str, &'static str),
    /// Text; empty removes the key.
    Text(&'static str, String),
    /// A control reported nothing to change (no selection).
    Unchanged,
}

/// The value at `pointer` in the `[daemon]` draft.
pub fn daemon_value<'a>(daemon: &'a Value, pointer: &str) -> Option<&'a Value> {
    daemon.pointer(pointer)
}

/// A switch's state, `default` when the key is absent.
pub fn daemon_bool(daemon: &Value, pointer: &str, default: bool) -> bool {
    daemon_value(daemon, pointer)
        .and_then(Value::as_bool)
        .unwrap_or(default)
}

/// A number's value, if set.
pub fn daemon_number(daemon: &Value, pointer: &str) -> Option<f64> {
    daemon_value(daemon, pointer).and_then(Value::as_f64)
}

/// A text value, empty when absent.
pub fn daemon_text(daemon: &Value, pointer: &str) -> String {
    daemon_value(daemon, pointer)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// Apply `edit` to the `[daemon]` draft; false when it changes nothing.
pub fn apply_daemon_edit(daemon: &mut Value, edit: DaemonEdit) -> bool {
    let (pointer, value) = match edit {
        DaemonEdit::Switch(pointer, on) => (pointer, Some(Value::Bool(on))),
        DaemonEdit::Number(pointer, number) => (
            pointer,
            number
                .filter(|number| number.is_finite())
                .map(|number| json!(number.round() as i64)),
        ),
        DaemonEdit::Choice(pointer, choice) => (pointer, Some(json!(choice))),
        DaemonEdit::Text(pointer, text) => {
            let text = text.trim().to_owned();
            (pointer, (!text.is_empty()).then(|| json!(text)))
        }
        DaemonEdit::Unchanged => return false,
    };
    if daemon.pointer(pointer) == value.as_ref() {
        return false;
    }
    if !daemon.is_object() {
        *daemon = json!({});
    }
    let keys: Vec<&str> = pointer.trim_start_matches('/').split('/').collect();
    let Some((last, parents)) = keys.split_last() else {
        return false;
    };
    let mut node = daemon;
    for key in parents {
        let Some(object) = node.as_object_mut() else {
            return false;
        };
        let child = object.entry((*key).to_owned()).or_insert_with(|| json!({}));
        if !child.is_object() {
            *child = json!({});
        }
        node = child;
    }
    let Some(object) = node.as_object_mut() else {
        return false;
    };
    match value {
        Some(value) => {
            object.insert((*last).to_owned(), value);
        }
        None => {
            object.remove(*last);
        }
    }
    true
}

/// The owner rules text (`[owner_rules] text`).
pub fn owner_rules_text(section: &Value) -> String {
    section
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// Set the owner rules text in its section draft.
pub fn set_owner_rules(section: &mut Value, text: &str) {
    if !section.is_object() {
        *section = json!({});
    }
    if let Some(object) = section.as_object_mut() {
        object.insert("text".to_owned(), json!(text));
    }
}
