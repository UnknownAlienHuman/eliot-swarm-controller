//! Unified typed settings over the one bounded `config.toml` source.

mod first_run;
pub(crate) use first_run::ensure_hot_start;

use super::*;
use eliot_core::ErrorCode;
use eliot_core::SecretPolicy;
use eliot_core::api::harness::profile_blocks::{Block, split_blocks};
use eliot_core::api::local_settings::{CliSettings, invalid, overlay};
use eliot_core::api::{
    DEFAULT_CHATS_ROOT, OWNER_RULES_WARNING_BYTES, SettingsClientSource, SettingsHistoryStatus,
    SettingsReadIssue, SettingsReadResponse, SettingsReadWarning, SettingsSaveRequest,
    SettingsSaveResponse, SettingsSection, section_name, section_source, section_value,
};
use eliot_store::{SettingsRouteUpdate, Store};
use serde_json::{Map as JsonMap, Value as JsonValue};
use std::{
    borrow::Cow,
    cell::LazyCell,
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
use toml::de::{DeTable, Deserializer};

const HISTORY_LIMIT: usize = 100;

pub(crate) enum SettingsAuthor {
    Owner(SettingsClientSource),
    Agent(String),
    Bootstrap,
    ProjectDiscovery,
    ProjectCleanup,
}

impl SettingsAuthor {
    fn as_str(&self) -> &str {
        match self {
            Self::Agent(name) => name,
            Self::Owner(SettingsClientSource::Cli) => "owner:cli",
            Self::Owner(SettingsClientSource::Desktop) => "owner:desktop",
            Self::Bootstrap => "bootstrap",
            Self::ProjectDiscovery => "project_discovery",
            Self::ProjectCleanup => "project_cleanup",
        }
    }
}

fn restart_required(sections: impl IntoIterator<Item = SettingsSection>) -> Vec<SettingsSection> {
    let mut result: Vec<_> = sections
        .into_iter()
        .filter(|section| {
            matches!(
                section,
                SettingsSection::Daemon | SettingsSection::Mail | SettingsSection::CloudMcp
            )
        })
        .collect();
    result.sort();
    result.dedup();
    result
}

fn carries_redaction(value: &JsonValue) -> bool {
    match value {
        JsonValue::String(text) => text.contains(eliot_core::api::REDACTION_MARKER),
        JsonValue::Array(items) => items.iter().any(carries_redaction),
        JsonValue::Object(items) => items.iter().any(|(key, value)| {
            key.contains(eliot_core::api::REDACTION_MARKER) || carries_redaction(value)
        }),
        _ => false,
    }
}

fn section_json(source: &str, name: &str) -> core::Result<JsonValue> {
    match toml::from_str::<toml::Table>(source) {
        Ok(parsed) => section_value(&parsed, name),
        Err(_) => {
            let (parsed, invalid) = recovered_sections(&split_blocks(source));
            if invalid.contains_key(name) {
                return Err(core::Error::new(
                    ErrorCode::ProfileError,
                    format!("config.toml: [{name}] is not valid TOML"),
                ));
            }
            section_value(&parsed, name)
        }
    }
}

fn setting_section(name: &str) -> Option<SettingsSection> {
    SettingsSection::ALL
        .into_iter()
        .find(|section| section_name(*section) == name)
}

/// These sections are not daemon startup configuration. Resolve only the
/// requested sections, using the same defaults and checks as their readers.
fn local_defaults(section: SettingsSection) -> core::Result<JsonValue> {
    match section {
        SettingsSection::Harness => eliot_plugin::harness_settings::defaults(),
        SettingsSection::Cli => Ok(serde_json::json!(CliSettings::default())),
        SettingsSection::Client => {
            let defaults = eliot_client::settings::ClientSettings::default();
            Ok(serde_json::json!({
                "call_timeout_secs": defaults.call_timeout().as_secs(),
                "startup_wait_secs": defaults.startup_wait().as_secs(),
                "startup_rpc_timeout_secs": defaults.startup_rpc_timeout().as_secs(),
                "acl_repair_wait_secs": defaults.acl_repair_wait().as_secs(),
                "ipc_probe_secs": defaults.ipc_probe().as_secs(),
            }))
        }
        _ => unreachable!(),
    }
}

fn validate_local(
    root: &Path,
    section: SettingsSection,
    effective: &JsonValue,
    saving: bool,
) -> core::Result<()> {
    match section {
        SettingsSection::Harness => eliot_plugin::harness_settings::validate(effective),
        SettingsSection::Cli => CliSettings::parse(effective).map(drop),
        SettingsSection::Client => {
            for (key, seconds) in effective.as_object().unwrap() {
                if seconds.as_i64().is_none_or(|n| n < 0) {
                    return Err(invalid(&format!("client.{key}"), "expected whole seconds"));
                }
            }
            if saving {
                // The client exports a directory reader, not a draft parser.
                // Stage only the numeric client table, never the whole config.
                let dir = root.join(format!(".client-{}", ulid::Ulid::generate()));
                let source = toml::to_string(&serde_json::json!({"client": effective}))
                    .map_err(|_| invalid("client", "invalid settings"))?;
                std::fs::create_dir(&dir)
                    .map_err(|e| core::Error::new(ErrorCode::PlatformIo, e.to_string()))?;
                let check = crate::platform::data_dir::replace_private_file(
                    &dir,
                    "config.toml",
                    source.as_bytes(),
                )
                .and_then(|()| eliot_client::settings::load_client_settings(&dir));
                let _ = std::fs::remove_file(dir.join("config.toml"));
                let _ = std::fs::remove_dir(dir);
                check?;
            } else {
                eliot_client::settings::load_client_settings(root)?;
            }
            Ok(())
        }
        _ => unreachable!(),
    }
}

/// Patch only the submitted leaves. Returning a leaf to its build value
/// removes the override, including now-empty parent tables.
fn patch_overrides(
    path: &str,
    stored: &mut JsonValue,
    patch: &JsonValue,
    defaults: &JsonValue,
) -> core::Result<()> {
    if !defaults.is_object() {
        // Arrays are atomic. An unchanged array may include newer table fields.
        if defaults.is_array() && patch != stored {
            overlay(path, &mut defaults.clone(), patch, &mut |field| {
                Err(invalid(field, "unknown setting"))
            })?;
        }
        *stored = patch.clone();
        return Ok(());
    }
    let fields = patch
        .as_object()
        .ok_or_else(|| invalid(path, "expected a table"))?;
    if !stored.is_object() {
        *stored = serde_json::json!({});
    }
    let table = stored.as_object_mut().unwrap();
    for (key, value) in fields {
        let field = format!("{path}.{key}");
        let default = defaults
            .get(key)
            .ok_or_else(|| invalid(&field, "unknown setting"))?;
        let entry = table.entry(key).or_insert(JsonValue::Null);
        patch_overrides(&field, entry, value, default)?;
        if entry == default
            || (default.is_object() && entry.as_object().is_some_and(JsonMap::is_empty))
        {
            table.remove(key);
        }
    }
    Ok(())
}

fn source_offset_from_message(source: &str, message: &str) -> Option<usize> {
    let location = message.strip_prefix("config.toml:")?;
    let (line, rest) = location.split_once(':')?;
    let line = line.parse::<usize>().ok()?;
    let (column, _) = rest.split_once(':')?;
    let column = column.parse::<usize>().ok()?;
    if line == 0 || column == 0 {
        return None;
    }
    let mut offset = 0;
    for (index, text) in source.split_inclusive('\n').enumerate() {
        if index + 1 == line {
            let content = text.strip_suffix('\n').unwrap_or(text);
            let content = content.strip_suffix('\r').unwrap_or(content);
            let byte_column = content
                .char_indices()
                .nth(column - 1)
                .map_or(content.len(), |(byte, _)| byte);
            return Some(offset + byte_column);
        }
        offset += text.len();
    }
    None
}

fn section_for_error(source: &str, error: &core::Error) -> Option<SettingsSection> {
    if let Some(offset) = source_offset_from_message(source, &error.message)
        && let Some(section) = profiles_edit::section_at_offset(&split_blocks(source), offset)
            .and_then(setting_section)
    {
        return Some(section);
    }

    let message = error
        .message
        .strip_prefix("config.toml: ")
        .unwrap_or(&error.message);
    let key = message.split([':', '.', ' ']).next()?;
    setting_section(key.trim_matches(['[', ']']))
}

fn issue_from_error(source: &str, error: &core::Error, policy: &SecretPolicy) -> SettingsReadIssue {
    let message = policy.redact_bounded(&error.message, 4096);
    SettingsReadIssue {
        section: section_for_error(source, error),
        code: error.code.as_str().to_owned(),
        message,
        removable: false,
    }
}

fn add_issue(issues: &mut Vec<SettingsReadIssue>, issue: SettingsReadIssue) {
    if let Some(section) = issue.section {
        if issues
            .iter()
            .any(|existing| existing.section == Some(section))
        {
            return;
        }
    } else if issues.iter().any(|existing| existing.section.is_none()) {
        return;
    }
    issues.push(issue);
}

fn add_error_issue(
    issues: &mut Vec<SettingsReadIssue>,
    source: &str,
    error: &core::Error,
    requested: &BTreeSet<SettingsSection>,
    policy: &SecretPolicy,
) {
    let issue = issue_from_error(source, error, policy);
    if issue
        .section
        .is_none_or(|section| requested.contains(&section))
    {
        add_issue(issues, issue);
    }
}

fn add_section_error_issue(
    issues: &mut Vec<SettingsReadIssue>,
    error: &core::Error,
    section: SettingsSection,
    requested: &BTreeSet<SettingsSection>,
    policy: &SecretPolicy,
) {
    if requested.contains(&section) {
        let message = error.message.as_str();
        let message = message
            .strip_prefix("config.toml:")
            .and_then(|location| location.split_once(':'))
            .and_then(|(line, rest)| {
                line.parse::<usize>().ok()?;
                let (column, rest) = rest.split_once(':')?;
                column.parse::<usize>().ok()?;
                Some(rest.trim_start())
            })
            .unwrap_or(message);
        let message = policy.redact_bounded(message, 4096);
        add_issue(
            issues,
            SettingsReadIssue {
                section: Some(section),
                code: error.code.as_str().to_owned(),
                message,
                removable: false,
            },
        );
    }
}

fn recovered_sections(blocks: &[Block<'_>]) -> (toml::Table, BTreeMap<String, String>) {
    let mut table = toml::Table::new();
    let mut invalid = BTreeMap::new();
    for section in SettingsSection::ALL {
        let name = section_name(section);
        let Some(section_source) = profiles_edit::section_from_blocks(blocks, name) else {
            continue;
        };
        match toml::from_str::<toml::Table>(&section_source) {
            Ok(parsed) => {
                if let Some(value) = parsed.get(name) {
                    table.insert(name.to_owned(), value.clone());
                }
            }
            Err(error) => {
                invalid.insert(name.to_owned(), error.message().trim().to_owned());
            }
        }
    }
    (table, invalid)
}

pub(super) fn project_source_sections(source: &str, sections: &[&str]) -> String {
    project_source_blocks(&split_blocks(source), sections)
}

/// The live caller holds settings publication. Startup owns the daemon lock.
pub(crate) fn export_extension_config(
    data_root: &Path,
    definition: &core::api::ExtensionConfig,
) -> core::Result<()> {
    use eliot_core::api::EXTENSION_CONFIG_SECTIONS;
    let original = read_config_source(data_root)?;
    let source = original.as_deref().unwrap_or_default();
    let blocks = split_blocks(source);
    let exported = definition.to_toml()?;
    let replacements = EXTENSION_CONFIG_SECTIONS
        .iter()
        .map(|section| {
            (
                (*section).to_owned(),
                project_source_sections(&exported, &[*section]),
            )
        })
        .collect();
    let candidate = splice_sections(source, &blocks, &replacements);
    if candidate == source {
        return Ok(());
    }
    if candidate.len() > MAX_CONFIG_BYTES {
        return Err(core::Error::new(
            ErrorCode::Invalid,
            "config.toml export would exceed 128 KiB",
        ));
    }
    if source.parse::<toml::Table>().is_ok() && candidate.parse::<toml::Table>().is_err() {
        return Err(core::Error::new(
            ErrorCode::Invalid,
            "config.toml extension export requires table headers for the managed sections",
        ));
    }
    if read_config_source(data_root)? != original {
        return Err(core::Error::new(
            ErrorCode::Conflict,
            "config.toml changed during extension export",
        ));
    }
    crate::platform::data_dir::replace_private_file(data_root, "config.toml", candidate.as_bytes())
}

fn project_source_blocks(blocks: &[Block<'_>], sections: &[&str]) -> String {
    let mut projected = String::new();
    for block in blocks {
        if block
            .section
            .as_deref()
            .is_some_and(|section| sections.contains(&section))
        {
            if !projected.is_empty() && !projected.ends_with('\n') {
                projected.push('\n');
            }
            projected.push_str(block.text);
        }
    }
    projected
}

fn decode_settings_config(
    source: &str,
    document: toml::Spanned<DeTable<'_>>,
) -> core::Result<FileConfig> {
    super::decode_config(source, document)
}

/// Keep source spans when checking a subset of a syntactically valid file.
/// A broken document still uses independently recoverable source blocks.
fn read_projection<'a>(
    source: &'a str,
    document: Option<&toml::Spanned<DeTable<'a>>>,
    recovery_blocks: &[Block<'_>],
    sections: &[&str],
) -> (Cow<'a, str>, core::Result<FileConfig>) {
    if let Some(document) = document {
        let selected = document
            .get_ref()
            .iter()
            .filter(|(key, _)| {
                let key = key.get_ref().as_ref();
                key == "config_version" || sections.contains(&key)
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        return (
            Cow::Borrowed(source),
            decode_settings_config(source, toml::Spanned::new(document.span(), selected)),
        );
    }
    let projected = project_source_blocks(recovery_blocks, sections);
    let config = DeTable::parse(&projected)
        .map_err(|error| super::map_toml_error(&projected, error))
        .and_then(|document| decode_settings_config(&projected, document));
    (Cow::Owned(projected), config)
}

/// One-time daemon-startup settlement of crash-left pending settings history
/// rows against the current file revision. Reads never reconcile, so this
/// plus the save path settle every pending row exactly once.
pub(crate) fn reconcile_at_startup(
    data_root: &Path,
    store: &mut Store,
    readers: &eliot_store::ProjectionReaders,
) -> core::Result<()> {
    let current = read_config_source(data_root)?;
    let current_revision = current.as_deref().map(profiles_edit::revision_of);
    store.reconcile_settings_history(current_revision.as_deref())?;
    readers.bind_task_routing(store, task_routing(current.as_deref()))
}

fn task_routing(source: Option<&str>) -> core::Result<RoutingConfig> {
    source
        .map(RoutingConfig::from_settings)
        .transpose()
        .map(Option::unwrap_or_default)
}

/// The file half of `settings.read`: one bounded read of `config.toml`, strict
/// daemon validation, and safe per-section recovery when the whole document
/// is broken. Diagnostics and values share the same bytes and revision. It
/// needs no Store, so a caller holding the Store lock can run it first.
pub(crate) struct SettingsSnapshot {
    revision: Option<String>,
    sections: Vec<SettingsSection>,
    values: BTreeMap<SettingsSection, JsonValue>,
    issues: Vec<SettingsReadIssue>,
    warnings: Vec<SettingsReadWarning>,
}

impl SettingsSnapshot {
    /// The full `settings.read` reply: these values plus the Store's
    /// bounded author history.
    pub(crate) fn into_response(self, store: &Store) -> core::Result<SettingsReadResponse> {
        Ok(SettingsReadResponse {
            revision: self.revision,
            restart_required: restart_required(self.sections),
            sections: self.values,
            issues: self.issues,
            warnings: self.warnings,
            history: store.list_settings_history(HISTORY_LIMIT)?,
        })
    }
}

pub(crate) fn read_internal(
    data_root: &Path,
    store: &Store,
    requested: Option<&[SettingsSection]>,
    policy: &SecretPolicy,
) -> core::Result<SettingsReadResponse> {
    read_snapshot(data_root, requested, policy)?.into_response(store)
}

pub(crate) fn read_snapshot(
    data_root: &Path,
    requested: Option<&[SettingsSection]>,
    policy: &SecretPolicy,
) -> core::Result<SettingsSnapshot> {
    let original = read_config_source(data_root)?;
    let source = original.as_deref().unwrap_or_default();
    let revision = original.as_deref().map(profiles_edit::revision_of);
    let sections = requested.map_or_else(|| SettingsSection::ALL.to_vec(), ToOwned::to_owned);
    let requested: BTreeSet<_> = sections.iter().copied().collect();
    let mut issues = Vec::new();
    let mut unreadable_sections = BTreeSet::new();
    let blocks = LazyCell::new(|| split_blocks(source));
    let (parsed, syntax_errors) = DeTable::parse_recoverable(source);
    let table = match syntax_errors.first() {
        Some(error) => Err(error.clone()),
        None => toml::Table::deserialize(Deserializer::from(parsed.clone())),
    };
    let (document, mut table, invalid_sections) = match table {
        Ok(table) => (Some(&parsed), table, BTreeMap::new()),
        Err(error) => {
            let offset = error.span().map(|span| span.start);
            let section = offset
                .and_then(|offset| profiles_edit::section_at_offset(&blocks, offset))
                .and_then(setting_section);
            if let Some(section) = section {
                unreadable_sections.insert(section_name(section).to_owned());
            }
            let mapped = super::map_toml_error(source, error);
            let mut issue = issue_from_error(source, &mapped, policy);
            issue.section = section.or(issue.section);
            if issue
                .section
                .is_none_or(|section| requested.contains(&section))
            {
                add_issue(&mut issues, issue);
            }
            let (table, invalid_sections) = recovered_sections(&blocks);
            unreadable_sections.extend(invalid_sections.keys().cloned());
            for (name, reason) in &invalid_sections {
                let Some(section) = setting_section(name) else {
                    continue;
                };
                if requested.contains(&section) {
                    let reason: String = policy.redact_text(reason).chars().take(3500).collect();
                    add_issue(
                        &mut issues,
                        SettingsReadIssue {
                            section: Some(section),
                            code: "profile_error".to_owned(),
                            message: format!("config.toml: [{name}]: {reason}"),
                            removable: true,
                        },
                    );
                }
            }
            (None, table, invalid_sections)
        }
    };
    // Retired daemon keys are not read: drop them before the settings
    // projection so a stale `attention_suspicion_secs` value cannot
    // synthesize attention thresholds and a retired
    // `attention.repeated_command_failure` toggle cannot surface in the read.
    if let Some(daemon) = table.get_mut("daemon").and_then(toml::Value::as_table_mut) {
        daemon.remove("attention_suspicion_secs");
        if let Some(attention) = daemon
            .get_mut("attention")
            .and_then(toml::Value::as_table_mut)
        {
            attention.remove("repeated_command_failure");
        }
    }
    let recovery_blocks = if document.is_none() {
        blocks.as_slice()
    } else {
        &[]
    };

    let mut strict_config = None;
    let mut full_invalid = document.is_none();
    if let Some(document) = document {
        match decode_settings_config(source, document.clone()) {
            Ok(config) => {
                if let Err(error) = validate_config_shape(&config) {
                    add_error_issue(&mut issues, source, &error, &requested, policy);
                    full_invalid = true;
                } else {
                    if let Err(error) = validate_parsed(&config, source) {
                        add_error_issue(&mut issues, source, &error, &requested, policy);
                        full_invalid = true;
                    }
                    strict_config = Some(config);
                }
            }
            Err(error) => {
                if let Some(section) = section_for_error(source, &error) {
                    unreadable_sections.insert(section_name(section).to_owned());
                }
                add_error_issue(&mut issues, source, &error, &requested, policy);
                full_invalid = true;
            }
        }
    }

    if full_invalid {
        for section in &sections {
            let name = section_name(*section);
            if invalid_sections.contains_key(name) {
                continue;
            }
            let dependencies = validation_dependencies(*section);
            let (projected, config) =
                read_projection(source, document, recovery_blocks, dependencies);
            let unreadable = config.is_err();
            if let Err(error) = config.and_then(|config| {
                validate_config_shape(&config)?;
                validate_parsed(&config, &projected)
            }) {
                let responsible_section = section_for_error(&projected, &error);
                if responsible_section == Some(*section)
                    || (responsible_section.is_none() && dependencies.len() == 1)
                {
                    if unreadable {
                        unreadable_sections.insert(section_name(*section).to_owned());
                    }
                    add_section_error_issue(&mut issues, &error, *section, &requested, policy);
                }
            }
        }
    }

    let profile_config = strict_config.or_else(|| {
        let (_, config) = read_projection(
            source,
            document,
            recovery_blocks,
            &["profiles", "accounts", "proxies"],
        );
        config
            .ok()
            .filter(|config| validate_config_shape(config).is_ok())
    });
    let profile_reason =
        profiles_edit::profile_source_problem(source, parsed.get_ref(), document.is_none(), || {
            if invalid_sections.contains_key("profiles")
                || unreadable_sections.contains("profiles")
                || profiles_edit::profile_syntax_fault(&blocks, &syntax_errors)
            {
                return Err(());
            }
            Ok(table.get("profiles").cloned())
        })
        .or_else(|| {
            let has_text_secret = |text: &str| {
                text.contains(eliot_core::api::REDACTION_MARKER) || policy.contains_text(text)
            };
            let raw_secret = has_text_secret(source)
                && profiles_edit::section_from_blocks(&blocks, "profiles")
                    .is_some_and(|text| has_text_secret(&text));
            profiles_edit::editability(raw_secret, &table, profile_config.as_ref(), policy)
        });
    let profiles_withheld = profile_reason.is_some();
    if let Some(reason) = profile_reason
        && requested.contains(&SettingsSection::Profiles)
    {
        issues.retain(|issue| issue.section != Some(SettingsSection::Profiles));
        add_issue(
            &mut issues,
            SettingsReadIssue {
                section: Some(SettingsSection::Profiles),
                code: "not_allowed".to_owned(),
                message: reason.to_owned(),
                removable: false,
            },
        );
    }

    let mut values = BTreeMap::new();
    let mut warnings = Vec::new();
    for section in &sections {
        let name = section_name(*section);
        let section_has_issue = issues.iter().any(|issue| issue.section == Some(*section));
        let section_withheld = unreadable_sections.contains(name)
            || (*section == SettingsSection::Accounts && section_has_issue)
            || (*section == SettingsSection::Proxies && section_has_issue)
            || (*section == SettingsSection::Profiles && profiles_withheld);
        if invalid_sections.contains_key(name) || section_withheld {
            continue;
        }
        let mut value = match section_value(&table, name) {
            Ok(value) => value,
            Err(error) => {
                add_error_issue(&mut issues, source, &error, &requested, policy);
                continue;
            }
        };
        if !value.is_object() {
            add_issue(
                &mut issues,
                SettingsReadIssue {
                    section: Some(*section),
                    code: "profile_error".to_owned(),
                    message: format!("config.toml: [{name}] must be a table"),
                    removable: true,
                },
            );
            continue;
        }
        if matches!(
            section,
            SettingsSection::Profiles | SettingsSection::Accounts | SettingsSection::Proxies
        ) {
            strip_retired_capacity(&mut value);
        }
        if *section == SettingsSection::Daemon {
            // Retired keys the daemon parser no longer reads must not
            // round-trip through settings save.
            if let Some(daemon) = value.as_object_mut() {
                strip_retired_daemon_keys(daemon);
            }
            // Explicit and default roots resolve through the same
            // launch-time validator, so a stored root inside the owner
            // chat tree is refused at readback too.
            let configured = match value.get("chats_root") {
                None => None,
                Some(JsonValue::String(root)) => Some(root.as_str()),
                Some(_) => {
                    add_issue(
                        &mut issues,
                        SettingsReadIssue {
                            section: Some(SettingsSection::Daemon),
                            code: "profile_error".to_owned(),
                            message: "daemon.chats_root must be a string".to_owned(),
                            removable: true,
                        },
                    );
                    values.insert(*section, value);
                    continue;
                }
            };
            match super::validate_chats_location(data_root, configured) {
                Ok(root) if configured.is_none() => {
                    let root = serde_json::json!(root.to_string_lossy());
                    value["chats_root"] = root.clone();
                    value[DEFAULT_CHATS_ROOT] = root;
                }
                Ok(_) => {}
                Err(error) => {
                    add_section_error_issue(
                        &mut issues,
                        &error,
                        SettingsSection::Daemon,
                        &requested,
                        policy,
                    );
                    continue;
                }
            }
        }
        if policy.contains_value(&value)
            || (section.is_local_reader()
                && (policy.contains_native_key(&value) || policy.redact_values(&mut value)))
        {
            add_issue(
                &mut issues,
                SettingsReadIssue {
                    section: Some(*section),
                    code: "not_allowed".to_owned(),
                    message: format!(
                        "the {} section contains a value withheld by the current secret policy",
                        name
                    ),
                    removable: false,
                },
            );
            continue;
        }
        if section.is_local_reader() {
            let mut effective = local_defaults(*section)?;
            let mut unknown = None;
            let result = overlay(name, &mut effective, &value, &mut |field| {
                unknown.get_or_insert_with(|| field.to_owned());
                Ok(())
            })
            .and_then(|()| {
                // Keep the editable view even when a stored value fails its decoder.
                value = effective;
                validate_local(data_root, *section, &value, false)
            });
            if let Some(field) = unknown {
                warnings.push(SettingsReadWarning {
                    section: *section,
                    code: "unknown_setting".into(),
                    message: policy.redact_bounded(
                        &format!("Unknown settings such as {field} are ignored and preserved."),
                        4096,
                    ),
                });
            }
            if let Err(error) = result {
                add_section_error_issue(&mut issues, &error, *section, &requested, policy);
            }
        }
        values.insert(*section, value);
    }
    for issue in &mut issues {
        let Some(section) = issue.section else {
            continue;
        };
        if issue.removable || issue.code == "not_allowed" {
            continue;
        }
        let name = section_name(section);
        let (source_section, config) = read_projection(source, document, recovery_blocks, &[name]);
        issue.removable = invalid_sections.contains_key(name)
            || table.get(name).is_some_and(|value| !value.is_table())
            || config.is_err()
            || (validation_dependencies(section) == [name]
                && config
                    .and_then(|config| {
                        validate_config_shape(&config)?;
                        validate_parsed(&config, &source_section)
                    })
                    .is_err());
    }
    if let Some(bytes) = values
        .get(&SettingsSection::OwnerRules)
        .and_then(|value| value.get("text"))
        .and_then(JsonValue::as_str)
        .map(|text| text.len())
        .filter(|bytes| *bytes > OWNER_RULES_WARNING_BYTES)
    {
        warnings.push(SettingsReadWarning {
                section: SettingsSection::OwnerRules,
                code: "owner_rules_over_budget".to_owned(),
                message: format!(
                    "owner rules use {bytes} UTF-8 bytes; the recommended shared budget is {OWNER_RULES_WARNING_BYTES} bytes"
                ),
            });
    }
    Ok(SettingsSnapshot {
        revision,
        sections,
        values,
        issues,
        warnings,
    })
}

pub(crate) async fn save(
    data_root: &Path,
    store: &crate::store_lock::StoreLock,
    request: &SettingsSaveRequest,
    policy: &SecretPolicy,
    projects: Option<&[eliot_store::ProjectRegistrationInput]>,
    agent: Option<String>,
) -> core::Result<(SettingsSaveResponse, bool)> {
    if !request.dry_run
        && let Some(projects) = projects
    {
        let reader = store.readers().snapshot()?;
        for row in reader.list_project_registrations("owner", None, 1_000)? {
            if !projects.iter().any(|project| project.id == row.id) {
                require_project_unused(&reader, &row.id, &row.checkout)?;
            }
        }
    }
    let reply = save_internal(
        data_root,
        store,
        request.expected_revision.as_deref(),
        &request.sections,
        agent.map_or(SettingsAuthor::Owner(request.client), SettingsAuthor::Agent),
        request.dry_run,
        policy,
    )
    .await?;
    let rearmed = if reply.saved
        && reply.changed_sections.contains(&SettingsSection::Projects)
        && let Some(inputs) = projects
    {
        store
            .write(|s, now| s.reconcile_project_registrations("owner", inputs, now))
            .map_err(|_| {
                core::Error::new(
                    ErrorCode::Unknown,
                    "Project settings saved; refresh projects to check registration.",
                )
            })?
    } else {
        false
    };
    Ok((reply, rearmed))
}

/// Reuse the complete Store usage fence for both settings removal and cleanup.
/// Callers hold the settings publication gate through removal.
pub(crate) fn require_project_unused(store: &Store, id: &str, path: &str) -> core::Result<()> {
    let registration = store.get_project_registration("owner", id)?;
    let checkout = registration
        .as_ref()
        .map_or(path, |row| row.checkout.as_str());
    if store.project_in_use(id, checkout)? {
        return Err(core::Error::new(
            ErrorCode::ProjectInUse,
            "an Agent or unsettled command still uses the registration",
        ));
    }
    Ok(())
}

/// Publish an Owner cleanup through the same settings writer and revoke
/// exactly the removed registrations. Unselected paths may also be missing.
pub(crate) async fn remove_stale_projects(
    data_root: &Path,
    store: &crate::store_lock::StoreLock,
    revision: &str,
    projects: JsonMap<String, JsonValue>,
    removed: &[String],
    policy: &SecretPolicy,
) -> core::Result<()> {
    let reply = save_internal(
        data_root,
        store,
        Some(revision),
        &BTreeMap::from([(SettingsSection::Projects, JsonValue::Object(projects))]),
        SettingsAuthor::ProjectCleanup,
        false,
        policy,
    )
    .await?;
    if !reply.saved
        || current_revision(data_root).map_err(|_| {
            core::Error::new(
                ErrorCode::Unknown,
                "project cleanup revision could not be verified",
            )
        })? != reply.revision
    {
        return Err(core::Error::new(
            ErrorCode::Unknown,
            "project cleanup publication could not be confirmed",
        ));
    }
    store
        .write(|s, _| s.remove_project_registrations(removed))
        .map_err(|_| {
            core::Error::new(
                ErrorCode::Unknown,
                "project settings were saved but Store reconciliation is uncertain",
            )
        })
}

pub(crate) async fn save_internal(
    data_root: &Path,
    store: &crate::store_lock::StoreLock,
    expected_revision: Option<&str>,
    sections: &BTreeMap<SettingsSection, JsonValue>,
    author: SettingsAuthor,
    dry_run: bool,
    policy: &SecretPolicy,
) -> core::Result<SettingsSaveResponse> {
    let (original_file, candidate) =
        prepare_candidate(data_root, expected_revision, sections, policy)?;
    let original = original_file.as_deref().unwrap_or_default();
    let current_revision = original_file.as_deref().map(profiles_edit::revision_of);
    let shown =
        |source: &str, section: SettingsSection| section_json(source, section_name(section)).ok();
    let changed_sections = sections
        .keys()
        .copied()
        .filter(|section| {
            shown(original, *section) != shown(&candidate, *section)
                || (*section == SettingsSection::Desktop
                    && has_desktop_section(original) != has_desktop_section(&candidate))
        })
        .collect::<Vec<_>>();
    let restart = restart_required_for_change(original, &candidate, &changed_sections);
    if !dry_run && !changed_sections.is_empty() {
        // Settle any earlier exact file publication before planning from the
        // current accepted routes revision.
        store.write(|s, _| s.reconcile_settings_history(current_revision.as_deref()))?;
    }
    let routes = if changed_sections.contains(&SettingsSection::Profiles) {
        store.read(|reader| plan_profile_routes(reader, original, &candidate, policy))?
    } else {
        None
    };
    if dry_run || candidate == original || changed_sections.is_empty() {
        return Ok(SettingsSaveResponse {
            saved: false,
            revision: current_revision,
            changed_sections,
            restart_required: restart,
            history_revision: None,
        });
    }
    commit_candidate_locked(
        data_root,
        store,
        original_file.as_deref(),
        SettingsPublication {
            source: &candidate,
            routes,
        },
        changed_sections,
        restart,
        author,
    )
    .await
}

fn plan_profile_routes(
    store: &Store,
    original: &str,
    candidate: &str,
    policy: &SecretPolicy,
) -> core::Result<Option<SettingsRouteUpdate>> {
    let accepted = store.routes_definition()?;
    let Some(mut definition) = accepted.definition else {
        // Offline repair can precede the first boot of the migrated Store.
        return Ok(None);
    };
    let mut previous = section_json(original, "profiles").unwrap_or(JsonValue::Null);
    strip_retired_capacity(&mut previous);
    let next = section_json(candidate, "profiles").unwrap_or(JsonValue::Null);
    let config = parse_config(&project_source_sections(
        candidate,
        &["profiles", "accounts"],
    ))?;
    let mut changed: Vec<_> = config
        .profiles
        .iter()
        .filter(|(name, _)| previous.get(name.as_str()) != next.get(name.as_str()))
        .collect();
    if changed.is_empty() {
        return Ok(None);
    }
    let before = definition.route.len();
    changed.sort_unstable_by_key(|(name, _)| name.as_str());
    for (name, profile) in changed {
        seed_configured_profile(&mut definition, name, profile.get_ref());
    }
    if definition.route.len() == before {
        return Ok(None);
    }
    definition.validate()?;
    require_definition_safe(&definition, policy)?;
    Ok(Some(SettingsRouteUpdate {
        expected_rev: accepted.routes_rev,
        definition,
    }))
}

/// Daemon keys the parser no longer reads. Settings reads and saves drop
/// them so a stale value never round-trips back into the file.
const RETIRED_DAEMON_KEYS: [&str; 3] = [
    "attention_suspicion_secs",
    "checkpoint_max_file_bytes",
    "checkpoint_max_total_bytes",
];

fn strip_retired_daemon_keys(daemon: &mut JsonMap<String, JsonValue>) {
    for key in RETIRED_DAEMON_KEYS {
        daemon.remove(key);
    }
    if let Some(attention) = daemon
        .get_mut("attention")
        .and_then(JsonValue::as_object_mut)
    {
        attention.remove("repeated_command_failure");
    }
}

fn strip_retired_capacity(section: &mut JsonValue) {
    if let Some(entries) = section.as_object_mut() {
        for entry in entries.values_mut().filter_map(JsonValue::as_object_mut) {
            for field in ["max_live", "quota_unknown"] {
                entry.remove(field);
            }
        }
    }
}

/// Read-only preparation also used before asynchronous Git identity resolution.
/// The writer repeats this validation and source CAS before publication.
pub(crate) fn prepare_candidate(
    data_root: &Path,
    expected_revision: Option<&str>,
    sections: &BTreeMap<SettingsSection, JsonValue>,
    policy: &SecretPolicy,
) -> core::Result<(Option<String>, String)> {
    let original_file = read_config_source(data_root)?;
    let current_revision = original_file.as_deref().map(profiles_edit::revision_of);
    if expected_revision != current_revision.as_deref() {
        return Err(core::Error::new(
            ErrorCode::Conflict,
            "config.toml changed since settings were read; reload and reapply the edit",
        ));
    }
    if sections.is_empty() || sections.len() > 16 {
        return Err(core::Error::new(
            ErrorCode::Invalid,
            "settings save section count is invalid",
        ));
    }
    let original = original_file.as_deref().unwrap_or_default();
    if let Ok(document) = DeTable::parse(original) {
        super::check_config_version(document.get_ref())?;
    }
    let blocks = split_blocks(original);
    if sections.contains_key(&SettingsSection::Profiles) {
        let (parsed, errors) = DeTable::parse_recoverable(original);
        if let Some(reason) = profiles_edit::profile_source_problem(
            original,
            parsed.get_ref(),
            !errors.is_empty(),
            || {
                if profiles_edit::profile_syntax_fault(&blocks, &errors) {
                    return Err(());
                }
                profiles_edit::section_from_blocks(&blocks, "profiles")
                    .map(|source| {
                        let mut table: toml::Table = toml::from_str(&source).map_err(|_| ())?;
                        Ok(table.remove("profiles"))
                    })
                    .transpose()
                    .map(Option::flatten)
            },
        ) {
            return Err(core::Error::new(ErrorCode::NotAllowed, reason));
        }
    }
    let candidate = splice_sections(
        original,
        &blocks,
        &replacements(data_root, sections, policy, original)?,
    );
    if candidate.len() > MAX_CONFIG_BYTES {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "config.toml: file would exceed the 128 KiB bound",
        ));
    }
    validate_unselected_sections(original, &candidate, sections.keys().copied())?;
    validate_candidate_for_sections(original, &candidate, sections)?;
    if sections.contains_key(&SettingsSection::Daemon) {
        let daemon_source = project_source_sections(&candidate, &["daemon"]);
        let daemon = parse_config(&daemon_source)?;
        super::validate_chats_location(data_root, daemon.daemon.chats_root.as_deref())?;
    }
    Ok((original_file, candidate))
}

pub(crate) fn project_configs(source: &str) -> core::Result<Vec<ProjectRegistrationConfig>> {
    project_registrations_in(&parse_config(source)?, source)
}

/// Project settings replacement validation can proceed while another
/// section is awaiting repair. The project, profile and route credential
/// checks still use the daemon's strict parser and validators.
pub(crate) fn project_configs_for_settings(
    source: &str,
) -> core::Result<Vec<ProjectRegistrationConfig>> {
    let projected =
        project_source_sections(source, &["projects", "profiles", "proxies", "accounts"]);
    let mut config = parse_config(&projected)?;
    validate_parsed(&config, &projected)?;
    if let Ok(desktop) = parse_config(&project_source_sections(source, &["desktop"])) {
        config.desktop = desktop.desktop;
    }
    project_registrations_in(&config, &projected)
}

pub(crate) fn automation_config_snapshot_for_settings(
    data_root: &Path,
) -> core::Result<(Option<String>, super::AutomationConfig)> {
    let source = read_config_source(data_root)?;
    let revision = source.as_deref().map(profiles_edit::revision_of);
    let source = source.as_deref().unwrap_or_default();
    let projected = project_source_sections(source, &["automation", "proxies"]);
    let config = parse_config(&projected)?;
    validate_parsed(&config, &projected)?;
    let automation = config.automation.clone().validate()?;
    Ok((revision, automation))
}

/// Read a single settings source for Git resolution and its later CAS.
pub(crate) fn project_configs_snapshot(
    data_root: &Path,
) -> core::Result<(Option<String>, Vec<ProjectRegistrationConfig>)> {
    match read_config_source(data_root)? {
        Some(source) => Ok((
            Some(profiles_edit::revision_of(&source)),
            project_configs(&source)?,
        )),
        None => Ok((None, Vec::new())),
    }
}

pub(crate) fn current_revision(data_root: &Path) -> core::Result<Option<String>> {
    Ok(read_config_source(data_root)?
        .as_deref()
        .map(profiles_edit::revision_of))
}

// Keep the bytes available for Agents that froze this rule on launch. Custom
// Owner text replaces the default without changing existing custom digests.
const DEFAULT_COMMIT_ONLY_RULE: &str = "Commit locally for delivery. Push branches, open pull requests, or merge only when the Owner explicitly authorizes that action for this task.";

fn read_owner_rules_config(data_root: &Path) -> core::Result<(String, OwnerRulesConfig)> {
    let source = read_config_source(data_root)?.unwrap_or_default();
    let revision = profiles_edit::revision_of(&source);
    Ok((revision, super::parse_config(&source)?.owner_rules))
}

/// Compare only text the Owner configured with their native user files.
pub(crate) fn configured_owner_rules_text(data_root: &Path) -> core::Result<Option<String>> {
    let (_, rules) = read_owner_rules_config(data_root)?;
    Ok((!rules.text.trim().is_empty()).then_some(rules.text))
}

/// Read the effective instruction and its unified-settings revision.
pub(crate) fn owner_rules_snapshot(data_root: &Path) -> core::Result<Option<(String, String)>> {
    let (revision, rules) = read_owner_rules_config(data_root)?;
    if !rules.text.trim().is_empty() {
        return Ok(Some((revision, rules.text)));
    }
    Ok(rules
        .default_commit_only
        .unwrap_or(true)
        .then(|| (revision, DEFAULT_COMMIT_ONLY_RULE.to_owned())))
}

pub(crate) fn validate_owner_rules_text(text: &str, policy: &SecretPolicy) -> core::Result<()> {
    if policy.contains_native_secret(text) {
        return Err(core::Error::new(
            ErrorCode::NotAllowed,
            "owner_rules.text contains secret-like content. Keep credentials out of owner rules.",
        ));
    }
    Ok(())
}

/// Resolve admitted FirstInput bytes, checking current secret policy even for
/// a frozen copy. Legacy receipts can still prove their exact settings digest.
pub(crate) fn first_input_owner_rules<'a>(
    data_root: &Path,
    digest: &str,
    frozen: Option<&'a str>,
    policy: &SecretPolicy,
) -> core::Result<std::borrow::Cow<'a, str>> {
    if let Some(text) = frozen {
        validate_owner_rules_text(text, policy)?;
        return Ok(std::borrow::Cow::Borrowed(text));
    }
    owner_rules_for_delivery(data_root, digest, policy)
        .map(std::borrow::Cow::Owned)
        .map_err(|error| {
            if error.code == ErrorCode::ProfileError {
                error
                    .with_code(ErrorCode::OwnerRulesUnavailable)
                    .with_message("the settings source for retained owner rules is unavailable")
            } else {
                error
            }
        })
}

/// Resolve a retained digest from the sole settings source without retaining another copy.
pub(crate) fn owner_rules_for_delivery(
    data_root: &Path,
    digest: &str,
    policy: &SecretPolicy,
) -> core::Result<String> {
    if eliot_core::api::sha256_hex(DEFAULT_COMMIT_ONLY_RULE.as_bytes()) == digest {
        validate_owner_rules_text(DEFAULT_COMMIT_ONLY_RULE, policy)?;
        return Ok(DEFAULT_COMMIT_ONLY_RULE.to_owned());
    }
    if let Some((_, text)) = owner_rules_snapshot(data_root)?
        && eliot_core::api::sha256_hex(text.as_bytes()) == digest
    {
        validate_owner_rules_text(&text, policy)?;
        return Ok(text);
    }
    Err(core::Error::new(
        ErrorCode::OwnerRulesUnavailable,
        "the retained owner rules digest no longer matches the settings source",
    ))
}

/// The caller holds the settings publication gate across both history writes.
struct SettingsPublication<'a> {
    source: &'a str,
    routes: Option<SettingsRouteUpdate>,
}

async fn commit_candidate_locked(
    data_root: &Path,
    store: &crate::store_lock::StoreLock,
    original: Option<&str>,
    publication: SettingsPublication<'_>,
    changed_sections: Vec<SettingsSection>,
    restart_required: Vec<SettingsSection>,
    author: SettingsAuthor,
) -> core::Result<SettingsSaveResponse> {
    let SettingsPublication {
        source: candidate,
        routes,
    } = publication;
    let previous_revision = original.map(profiles_edit::revision_of);
    if read_config_source(data_root)?.as_deref() != original {
        return Err(core::Error::new(
            ErrorCode::Conflict,
            "config.toml changed while settings were validated; reload and reapply the edit",
        ));
    }
    let new_revision = profiles_edit::revision_of(candidate);
    let history_revision = store.write(|s, now| {
        s.prepare_settings_history(
            previous_revision.as_deref(),
            &new_revision,
            &changed_sections,
            author.as_str(),
            now,
            routes,
        )
    })?;
    if let Err(error) = crate::platform::data_dir::replace_private_file(
        data_root,
        "config.toml",
        candidate.as_bytes(),
    ) {
        let observed = read_config_source(data_root)
            .map(|source| source.as_deref().map(profiles_edit::revision_of));
        let status = match observed {
            Ok(revision) if revision.as_deref() == Some(new_revision.as_str()) => {
                SettingsHistoryStatus::Applied
            }
            Ok(revision) if revision == previous_revision => SettingsHistoryStatus::NotApplied,
            _ => SettingsHistoryStatus::Unknown,
        };
        store.readers().publish_task_routing(
            history_revision,
            match status {
                SettingsHistoryStatus::Applied => task_routing(Some(candidate)),
                SettingsHistoryStatus::NotApplied => task_routing(original),
                _ => Err(core::Error::new(
                    ErrorCode::Unknown,
                    "Uncertain settings publication",
                )),
            },
        );
        if store
            .write(|s, _| s.settle_settings_history(history_revision, status))
            .is_err()
            || status != SettingsHistoryStatus::NotApplied
        {
            return Err(core::Error::new(
                ErrorCode::Unknown,
                "settings replacement outcome is uncertain; read settings and history before retrying",
            ));
        }
        return Err(error);
    }
    // Pending history excludes admission until the matching SQL settlement.
    store
        .readers()
        .publish_task_routing(history_revision, task_routing(Some(candidate)));
    if store
        .write(|s, _| s.settle_settings_history(history_revision, SettingsHistoryStatus::Applied))
        .is_err()
    {
        return Err(core::Error::new(
            ErrorCode::Unknown,
            "settings were replaced but history settlement is uncertain; read settings and history before retrying",
        ));
    }
    Ok(SettingsSaveResponse {
        saved: true,
        revision: Some(new_revision),
        changed_sections,
        restart_required,
        history_revision: Some(history_revision),
    })
}

fn replacements(
    data_root: &Path,
    sections: &BTreeMap<SettingsSection, JsonValue>,
    policy: &SecretPolicy,
    original: &str,
) -> core::Result<BTreeMap<String, String>> {
    let desktop_present = has_desktop_section(original);
    let mut result = BTreeMap::new();
    for (section, value) in sections {
        let merged_rules = if *section == SettingsSection::OwnerRules
            && let Some(patch) = value.as_object()
        {
            let previous = section_json(original, "owner_rules").unwrap_or_default();
            // The repair action still clears a malformed section with an empty object.
            let mut rules = if patch.is_empty()
                && serde_json::from_value::<OwnerRulesConfig>(previous.clone()).is_err()
            {
                JsonMap::new()
            } else {
                previous.as_object().cloned().unwrap_or_default()
            };
            rules.extend(patch.clone());
            Some(JsonValue::Object(rules))
        } else {
            None
        };
        let value = merged_rules.as_ref().unwrap_or(value);
        if matches!(
            section,
            SettingsSection::Profiles | SettingsSection::Accounts | SettingsSection::Proxies
        ) && value.as_object().is_some_and(|entries| {
            entries.values().any(|entry| {
                entry.get("max_live").is_some()
                    || (*section != SettingsSection::Profiles
                        && entry.get("quota_reserve_percent").is_some())
                    || entry.get("quota_unknown").is_some()
            })
        }) {
            return Err(core::Error::new(
                ErrorCode::Invalid,
                "account capacity is configured by routes.edit; remove retired limits from settings",
            ));
        }
        if *section == SettingsSection::OwnerRules
            && let Some(text) = value.get("text").and_then(JsonValue::as_str)
        {
            validate_owner_rules_text(text, policy)?;
        }
        if policy.contains_value(value)
            || (section.is_local_reader()
                && (policy.contains_native_key(value) || policy.contains_payload_secret(value)))
        {
            return Err(core::Error::new(
                ErrorCode::NotAllowed,
                "settings draft contains a value withheld by the current secret policy",
            ));
        }
        if carries_redaction(value) {
            return Err(core::Error::new(
                ErrorCode::NotAllowed,
                "settings draft contains a redaction marker",
            ));
        }
        let normalized;
        let value = if section.is_local_reader() {
            let name = section_name(*section);
            let defaults = local_defaults(*section)?;
            let mut stored = section_json(original, name)?;
            patch_overrides(name, &mut stored, value, &defaults)?;
            let mut effective = defaults;
            overlay(name, &mut effective, &stored, &mut |_| Ok(()))?;
            validate_local(data_root, *section, &effective, true)?;
            normalized = stored;
            &normalized
        } else if *section == SettingsSection::Daemon && value.is_object() {
            // Do not write retired daemon keys back from a stale draft.
            let mut owned = value.clone();
            if let Some(daemon) = owned.as_object_mut() {
                strip_retired_daemon_keys(daemon);
            }
            normalized = owned;
            &normalized
        } else {
            value
        };
        result.insert(
            section_name(*section).to_owned(),
            section_source(
                *section,
                value,
                desktop_present,
                eliot_client::data_dir::equivalent_chat_roots,
            )?,
        );
    }
    Ok(result)
}

fn validate_unselected_sections(
    before: &str,
    after: &str,
    selected: impl IntoIterator<Item = SettingsSection>,
) -> core::Result<()> {
    let selected: BTreeSet<&str> = selected.into_iter().map(section_name).collect();
    let mut before: toml::Table = match toml::from_str(before) {
        Ok(before) => before,
        Err(_) => {
            let retained = |source: &str| {
                split_blocks(source)
                    .into_iter()
                    .filter(|block| {
                        block
                            .section
                            .as_deref()
                            .is_none_or(|name| !selected.contains(name))
                    })
                    .map(|block| block.text)
                    .collect::<String>()
            };
            if retained(before) != retained(after) {
                return Err(core::Error::new(
                    ErrorCode::ProfileError,
                    "settings splice changed an unselected section",
                ));
            }
            return Ok(());
        }
    };
    let mut after: toml::Table = toml::from_str(after).map_err(|_| {
        core::Error::new(ErrorCode::ProfileError, "settings draft is not valid TOML")
    })?;
    before.retain(|key, _| !selected.contains(key));
    after.retain(|key, _| !selected.contains(key));
    if before != after {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "settings splice changed an unselected section",
        ));
    }
    Ok(())
}

fn validation_dependencies(section: SettingsSection) -> &'static [&'static str] {
    const PROFILE_REFERENCES: &[&str] = &["profiles", "accounts", "proxies", "projects", "routing"];
    match section {
        SettingsSection::Profiles | SettingsSection::Accounts => PROFILE_REFERENCES,
        SettingsSection::Routing => &["routing", "profiles", "accounts", "proxies"],
        SettingsSection::Projects => &["projects", "profiles", "accounts", "proxies"],
        SettingsSection::Daemon => &["daemon"],
        SettingsSection::Automation => &["automation", "proxies"],
        SettingsSection::Mail => &["mail"],
        SettingsSection::CloudMcp => &["cloud_mcp"],
        SettingsSection::Desktop => &["desktop"],
        SettingsSection::OwnerRules => &["owner_rules"],
        SettingsSection::Harness => &["harness"],
        SettingsSection::Client => &["client"],
        SettingsSection::Cli => &["cli"],
        SettingsSection::Proxies => &[
            "proxies",
            "profiles",
            "accounts",
            "projects",
            "routing",
            "automation",
        ],
    }
}

fn validate_candidate_for_sections(
    original: &str,
    candidate: &str,
    sections: &BTreeMap<SettingsSection, JsonValue>,
) -> core::Result<()> {
    let Err(error) = validate_candidate(candidate) else {
        return Ok(());
    };
    if validate_candidate(original).is_ok() {
        return Err(error);
    }
    let names: BTreeSet<&str> = sections
        .keys()
        .flat_map(|section| validation_dependencies(*section).iter().copied())
        .collect();
    let names: Vec<_> = names.into_iter().collect();
    let projected = project_source_sections(candidate, &names);
    validate_candidate(&projected)
}

fn has_desktop_section(source: &str) -> bool {
    match toml::from_str::<toml::Table>(source) {
        Ok(table) => table.contains_key("desktop"),
        Err(_) => profiles_edit::section_source(source, "desktop").is_some(),
    }
}

fn restart_required_for_change(
    previous: &str,
    current: &str,
    changed: &[SettingsSection],
) -> Vec<SettingsSection> {
    let mut needs_restart = Vec::new();
    for section in changed {
        match section {
            SettingsSection::Daemon => {
                let (Some(mut before), Some(mut after)) = (
                    section_json(previous, "daemon").ok(),
                    section_json(current, "daemon").ok(),
                ) else {
                    needs_restart.push(*section);
                    continue;
                };
                // Retention windows and the log level apply live: they are
                // never a restart gate on their own.
                if let Some(object) = before.as_object_mut() {
                    object.remove("retention");
                    object.remove("log_level");
                }
                if let Some(object) = after.as_object_mut() {
                    object.remove("retention");
                    object.remove("log_level");
                }
                if before != after {
                    needs_restart.push(*section);
                }
            }
            SettingsSection::Mail | SettingsSection::CloudMcp => needs_restart.push(*section),
            _ => {}
        }
    }
    needs_restart.sort();
    needs_restart.dedup();
    needs_restart
}

/// Replace selected top-level tables while keeping every other source block
/// verbatim. `split_blocks` keeps nested tables under their top-level owner.
fn splice_sections(
    source: &str,
    blocks: &[Block<'_>],
    replacements: &BTreeMap<String, String>,
) -> String {
    let mut out = String::with_capacity(source.len());
    let mut inserted = BTreeSet::new();
    for block in blocks {
        match block
            .section
            .as_deref()
            .and_then(|name| replacements.get(name).map(|_| name))
        {
            Some(name) => {
                if inserted.insert(name.to_owned())
                    && let Some(replacement) = replacements.get(name)
                    && !replacement.is_empty()
                {
                    if !out.is_empty() && !out.ends_with('\n') {
                        out.push('\n');
                    }
                    out.push_str(replacement);
                }
            }
            None => out.push_str(block.text),
        }
    }
    for (name, replacement) in replacements {
        if inserted.contains(name) || replacement.is_empty() {
            continue;
        }
        if !out.is_empty() {
            if !out.ends_with('\n') {
                out.push('\n');
            }
            if !out.ends_with("\n\n") {
                out.push('\n');
            }
        }
        out.push_str(replacement);
    }
    out
}

fn validate_candidate(source: &str) -> core::Result<()> {
    validate_parsed(&parse_config(source)?, source)
}

/// [`validate_candidate`] over the strict parse of that same `source`.
fn validate_parsed(config: &FileConfig, source: &str) -> core::Result<()> {
    for (name, proxy) in &config.proxies {
        let proxy = proxy.get_ref();
        if let Some(provider) = core::api::HarnessCapabilities::reserved_proxy_provider(name) {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                format!("proxy name collides with a builtin {provider} provider"),
            ));
        }
        let route = core::RouteBinding {
            name: name.clone(),
            endpoint: proxy.attach.clone(),
            readiness_path: proxy.health.clone(),
            provider_base_url: proxy.base_url_for.provider_url.clone(),
            client_key_env_name: proxy.api_key_env.clone(),
        };
        route.validate().map_err(|_| {
            core::Error::new(ErrorCode::ProfileError, "invalid adopted proxy route")
        })?;
        if proxy
            .api_key_env
            .as_deref()
            .is_some_and(|name| native_store_selector(name).is_some())
        {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "proxy client key cannot use a native store selector",
            ));
        }
    }
    for name in config.profiles.keys() {
        resolve_profile_in(config, source, name)?;
    }
    project_registrations_in(config, source)?;
    config.automation.clone().validate()?;
    config.daemon.clone().validate()?;
    config.mail.clone().validate()?;
    if let Some(cloud) = config.cloud_mcp.as_ref().filter(|cloud| cloud.enabled) {
        cloud.supervisor_config()?;
    }
    Ok(())
}
