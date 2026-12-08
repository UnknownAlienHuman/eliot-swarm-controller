//! Daemon configuration loading, validation and frozen profile resolution.
//!
//! Owning contract: docs/spec/configuration.md. The bounded global source
//! covers profiles and routes, project registrations, automation, daemon,
//! mail, cloud MCP and desktop settings. Unsupported layers remain explicit
//! errors. Project and automation helpers share this module's parser and
//! validation path; profile freezing and resolution stay here.
//!
//! Snapshots retain admitted environment names and declared native-store execution inputs. Private
//! route selectors are bound by digest and resolved only in the process environment.
use crate::harness_capabilities::{
    ProfileCapabilities, native_subagents_default, profile_snapshot, validate_executable_name,
};
use crate::maintenance::RetentionConfig;
use crate::platform::{
    BASE_ENVIRONMENT_NAMES,
    data_dir::{MAX_CONFIG_BYTES, check_directory_chain},
    script_file::STAND_MARKER,
};
use core::api::harness::NativeRoute;
use core::api::native_profile::{NativeProfileInput, ProfileEffort};
use eliot_core as core;
use eliot_core::ErrorCode;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map as JsonMap, Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsString;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
mod automation;
pub(crate) mod profiles_edit;
mod projects;
pub(crate) mod settings;

pub(crate) use automation::{
    AutomationConfig, load_automation_config, load_automation_config_snapshot,
};
use projects::{ProjectEntry, project_registrations_in};
pub(crate) use projects::{
    ProjectRegistrationConfig, ProjectWorkspaceMode, load_project_display_name,
    load_project_registration_config, owner_chats_root, validate_chats_location,
};

use eliot_core::api::{
    config_error_at, default_attention_suspicion_secs, desktop_window_in_bounds, source_location,
    validate_absolute_setting_path,
};

const MAX_PROFILE_NAME_LEN: usize = 128;
const MAX_PROFILES: usize = 256;
const MAX_MODEL_LEN: usize = 256;
const MAX_EFFORT_LEN: usize = 128;
const MAX_ENV_NAME_LEN: usize = 256;
const MAX_PASS_ENV_ENTRIES: usize = 64;
const MAX_CHILD_PROFILES: usize = 64;

pub(crate) use crate::harness_capabilities::profile_environments;

pub(crate) fn frozen_store_environments()
-> impl Iterator<Item = core::api::harness::FrozenStoreEnvironment> {
    core::api::HarnessCapabilities::declarations()
        .iter()
        .filter_map(|(_, caps)| caps.frozen_store_environment)
}

pub(crate) fn frozen_store_selectors() -> impl Iterator<Item = &'static str> {
    frozen_store_environments().flat_map(|store| store.selectors.iter().copied())
}

fn native_store_selectors() -> impl Iterator<Item = &'static str> {
    frozen_store_selectors()
        .chain(profile_environments().flat_map(|profile| profile.store_paths.iter().copied()))
        .chain(["APPDATA"])
}

fn provider_selectors() -> impl Iterator<Item = &'static str> {
    profile_environments().flat_map(|profile| {
        profile
            .route_values
            .iter()
            .chain(profile.binary_modes)
            .copied()
    })
}

fn credential_presence_selectors() -> impl Iterator<Item = &'static str> {
    profile_environments().flat_map(|profile| profile.credential_presence.iter().copied())
}

pub(crate) const ROUTE_HOME_SELECTORS: &[&str] = if cfg!(windows) {
    &["HOME", "USERPROFILE", "LOCALAPPDATA"]
} else {
    &["HOME"]
};

pub(crate) fn env_name_matches(name: &str, selector: &str) -> bool {
    if cfg!(windows) {
        name.eq_ignore_ascii_case(selector)
    } else {
        name == selector
    }
}

pub(crate) fn native_store_selector(name: &str) -> Option<&'static str> {
    native_store_selectors().find(|selector| env_name_matches(name, selector))
}

pub(crate) fn private_route_selector(name: &str) -> bool {
    native_store_selector(name).is_some()
        || provider_selectors().any(|selector| env_name_matches(name, selector))
}

/// An explicitly bound API key always contributes a credential.
pub(crate) fn native_model_selector(profile: &Value, name: &str) -> bool {
    profile_capabilities(profile)
        .environment
        .model_pins
        .iter()
        .any(|selector| env_name_matches(name, selector))
        && !api_key_name_matches(profile, name)
}

pub(crate) fn native_provider_mode_flag(profile: &Value, name: &str, value: &Value) -> bool {
    matches!(value.as_str(), Some("0" | "1" | "false" | "true"))
        && profile_capabilities(profile)
            .environment
            .binary_modes
            .iter()
            .any(|selector| env_name_matches(name, selector))
        && !api_key_name_matches(profile, name)
}

fn api_key_name_matches(profile: &Value, name: &str) -> bool {
    profile["api_key_env"]
        .as_str()
        .is_some_and(|key| env_name_matches(name, key))
}

fn admitted_selector<'a>(names: &'a [Value], selector: &str) -> Option<&'a str> {
    names
        .iter()
        .filter_map(Value::as_str)
        .find(|name| env_name_matches(name, selector))
}

/// Credential values never enter route evidence. Only presence binds the mode.
pub(crate) fn native_route_selectors(
    profile: &Value,
    mut lookup: impl FnMut(&str) -> core::Result<Option<String>>,
) -> core::Result<JsonMap<String, Value>> {
    let names = profile
        .get("pass_env")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    let mut selectors = serde_json::Map::new();
    for selector in ROUTE_HOME_SELECTORS
        .iter()
        .copied()
        .chain(native_store_selectors())
        .chain(provider_selectors())
        .chain(credential_presence_selectors())
    {
        let admitted = admitted_selector(names, selector);
        if let Some(name) =
            admitted.or_else(|| ROUTE_HOME_SELECTORS.contains(&selector).then_some(selector))
        {
            let value = lookup(name)?;
            let value = if credential_presence_selectors().any(|name| name == selector) {
                value.map(|value| Value::Bool(!value.is_empty()))
            } else {
                value.map(Value::String)
            };
            selectors.insert(selector.to_owned(), value.unwrap_or(Value::Null));
        }
    }
    Ok(selectors)
}

pub(crate) fn native_route_identity(selectors: JsonMap<String, Value>) -> core::Result<String> {
    route_digest(&Value::Object(selectors))
}

fn route_digest(value: &Value) -> core::Result<String> {
    let digest = core::canonical_json_sha256(value).map_err(|_| {
        core::Error::new(
            ErrorCode::Internal,
            "native route identity could not be encoded",
        )
    })?;
    Ok(digest.iter().map(|byte| format!("{byte:02x}")).collect())
}

pub(crate) fn native_route_fingerprints(
    selectors: &JsonMap<String, Value>,
) -> core::Result<JsonMap<String, Value>> {
    selectors
        .iter()
        .map(|(name, value)| {
            let safe = match value {
                Value::Null => "unset".to_owned(),
                Value::Bool(false) => "empty".to_owned(),
                Value::Bool(true) => "present".to_owned(),
                Value::String(text) if text.is_empty() => "empty".to_owned(),
                Value::String(text) if name.ends_with("_BASE_URL") => {
                    let Ok(mut url) = reqwest::Url::parse(text) else {
                        return Ok((name.clone(), Value::String("invalid_url".to_owned())));
                    };
                    if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
                        return Ok((name.clone(), Value::String("invalid_url".to_owned())));
                    }
                    url.set_password(None).map_err(|()| {
                        core::Error::new(ErrorCode::Internal, "remove private route URL password")
                    })?;
                    url.set_username("").map_err(|()| {
                        core::Error::new(ErrorCode::Internal, "remove private route URL username")
                    })?;
                    url.set_query(None);
                    url.set_fragment(None);
                    format!("url-sha256:{}", route_digest(&Value::String(url.into()))?)
                }
                _ => format!("sha256:{}", route_digest(value)?),
            };
            Ok((name.clone(), Value::String(safe)))
        })
        .collect()
}

pub(crate) fn safe_route_fingerprint(name: &str, value: &str) -> bool {
    if matches!(value, "unset" | "empty" | "present") {
        return true;
    }
    let prefix = if name.ends_with("_BASE_URL") {
        if value == "invalid_url" {
            return true;
        }
        "url-sha256:"
    } else {
        "sha256:"
    };
    value
        .strip_prefix(prefix)
        .is_some_and(|hash| hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()))
}

/// Only absolute paths, empty inputs and captured absence can be restored.
/// Explicit private provider selectors remain verified live, never serialized.
pub(crate) fn is_native_route_home_value(value: &Value) -> bool {
    value.is_null()
        || value.as_str().is_some_and(|text| {
            text.is_empty()
                || (Path::new(text).is_absolute() && !text.chars().any(char::is_control))
        })
}

pub(crate) fn metadata_route_scope_known(
    profile: &Value,
    environment: &serde_json::Map<String, Value>,
) -> bool {
    let capabilities = profile_capabilities(profile);
    if capabilities.route_selectors_resolved
        && !required_route_selectors_resolved(profile, environment)
    {
        return false;
    }
    environment
        .iter()
        .filter_map(|(name, value)| value.as_str().map(|value| (name, value)))
        .filter(|(_, value)| !value.is_empty())
        .all(|(name, value)| {
            if capabilities
                .route_scope_secret_names
                .iter()
                .any(|secret| env_name_matches(name, secret))
            {
                return false;
            }
            native_store_selector(name).is_none() || Path::new(value.trim()).is_absolute()
        })
}

fn required_route_selectors_resolved(
    profile: &Value,
    environment: &serde_json::Map<String, Value>,
) -> bool {
    profile["pass_env"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|name| private_route_selector(name))
        .all(|name| {
            environment.iter().any(|(key, value)| {
                env_name_matches(key, name)
                    && value.as_str().is_some_and(|value| !value.trim().is_empty())
            })
        })
}

pub(crate) fn stand_store_root(data_root: &Path) -> core::Result<Option<PathBuf>> {
    match std::fs::symlink_metadata(data_root.join(STAND_MARKER)) {
        Ok(_) => Ok(Some(data_root.to_owned())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(core::Error::new(
            ErrorCode::PlatformIo,
            format!("inspect stand marker: {error}"),
        )),
    }
}

/// Compare the actual environment and any retained native store before the plugin
/// starts. A retained binding can repin the home after environment setup.
pub(crate) fn verify_stand_native_route(
    stand_home: Option<&Path>,
    harness: &str,
    profile: &Value,
    environment: Option<&JsonMap<String, Value>>,
) -> core::Result<()> {
    let Some((root, native)) =
        stand_home.zip(core::api::HarnessCapabilities::of(harness).frozen_store_environment)
    else {
        return Ok(());
    };
    let home =
        canonical_stand_native_home(&root.join(native.private_directory), native.display_name)?;
    match std::fs::symlink_metadata(home.join(native.guard_file)) {
        Ok(metadata) if metadata.is_file() && !crate::platform::is_reparse_point(&metadata) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Ok(_) => {
            return Err(core::Error::new(
                ErrorCode::NotAllowed,
                format!(
                    "stand {} {} must be a regular file without links",
                    native.display_name, native.guard_file
                ),
            ));
        }
        Err(error) => {
            return Err(core::Error::new(
                ErrorCode::PlatformIo,
                format!("inspect stand {} config: {error}", native.display_name),
            ));
        }
    }
    let matches_home = |value: &Value| {
        value.as_str().is_some_and(|path| {
            let path = Path::new(path);
            path.is_absolute()
                && path
                    .canonicalize()
                    .is_ok_and(|path| eliot_client::identity_data_dirs_equal(&path, &home))
        })
    };
    let adopted_proxy = profile["route_binding"].is_object();
    if profile["stand_native_store"] == true
        && native.selectors.iter().all(|&name| {
            let selected = environment.and_then(|env| env.get(name));
            if adopted_proxy || name == native.state_selector {
                selected.is_some_and(matches_home)
            } else {
                // Direct login uses the Owner's native home, including the CLI default.
                selected.and_then(Value::as_str) == profile["pass_env_values"][name].as_str()
            }
        })
        && profile.get("native_store_binding").is_none_or(|binding| {
            matches_home(&binding["root"]) && (!adopted_proxy || matches_home(&binding["home"]))
        })
    {
        return Ok(());
    }
    Err(core::Error::new(
        ErrorCode::ProfileError,
        native.binding_refusal,
    ))
}

/// Capture selectors for launch or a route-bound metadata operation.
pub(crate) fn capture_native_store_inputs(
    profile: &mut Value,
    stand_home: Option<&Path>,
) -> core::Result<()> {
    let capabilities =
        core::api::HarnessCapabilities::of(profile["harness"].as_str().unwrap_or_default());
    let home = if let Some((root, native)) = stand_home.zip(capabilities.frozen_store_environment) {
        let home = root.join(native.private_directory);
        if let Err(error) = std::fs::create_dir(&home)
            && error.kind() != std::io::ErrorKind::AlreadyExists
        {
            return Err(core::Error::new(
                ErrorCode::PlatformIo,
                format!("create stand {} home: {error}", native.display_name),
            ));
        }
        Some(canonical_stand_native_home(&home, native.display_name)?)
    } else {
        None
    };

    let adopted_proxy = profile["route_binding"].is_object();
    let names = profile["pass_env"].as_array_mut().ok_or_else(|| {
        core::Error::new(
            ErrorCode::Invalid,
            "resolved profile pass_env must be an array",
        )
    })?;
    if let Some(native) = capabilities.frozen_store_environment {
        for &selector in native.selectors {
            if (home.is_some() || std::env::var_os(selector).is_some())
                && admitted_selector(names, selector).is_none()
            {
                names.push(Value::from(selector));
            }
        }
    }
    if let Some(directory) = capabilities.profile.environment.credential_directory
        && std::env::var_os(directory).is_some()
        && admitted_selector(names, directory).is_none()
    {
        names.push(Value::from(directory));
    }
    let names = profile["pass_env"]
        .as_array()
        .expect("native store capture preserves the validated environment allowlist");
    let mut values = serde_json::Map::new();
    for selector in frozen_store_selectors() {
        let selected = home
            .as_ref()
            .filter(|_| {
                capabilities.frozen_store_environment.is_some_and(|native| {
                    native.selectors.contains(&selector)
                        && (adopted_proxy || selector == native.state_selector)
                })
            })
            .map(|path| core::display_path(&path.to_string_lossy()).into())
            .or_else(|| admitted_selector(names, selector).and_then(std::env::var_os));
        let value = selected
            .map(|value| {
                value.into_string().map(Value::String).map_err(|_| {
                    core::Error::new(
                        ErrorCode::Invalid,
                        "native store selector is not valid Unicode",
                    )
                })
            })
            .transpose()?
            .unwrap_or(Value::Null);
        values.insert(selector.to_owned(), value);
    }
    let captured = Value::Object(values);
    let credentials = names
        .iter()
        .filter_map(Value::as_str)
        .filter(|name| !managed_native_update_environment_name(name))
        .filter(|name| {
            (!private_route_selector(name)
                || capabilities
                    .profile
                    .environment
                    .credential_directory
                    .is_some_and(|selector| env_name_matches(name, selector)))
                && !native_model_selector(profile, name)
        })
        .chain(profile["api_key_env"].as_str())
        .filter_map(std::env::var_os)
        .filter_map(|value| value.into_string().ok())
        .collect::<Vec<_>>();
    // Keep resolved credentials only in this temporary policy; snapshot data
    // is checked against them but never receives their values.
    let policy = core::SecretPolicy::new(credentials.iter().map(String::as_str));
    let mut snapshot = profile.clone();
    snapshot["pass_env_values"] = captured;
    if home.is_some() {
        snapshot["stand_native_store"] = Value::Bool(true);
    }
    if snapshot.get("harness").and_then(Value::as_str).is_some() {
        let selectors = native_route_selectors(&snapshot, |name| {
            if let Some(selector) = native_store_selector(name)
                && frozen_store_selectors().any(|name| name == selector)
            {
                return Ok(snapshot["pass_env_values"][selector]
                    .as_str()
                    .map(str::to_owned));
            }
            std::env::var_os(name)
                .map(|value| {
                    value.into_string().map_err(|_| {
                        core::Error::new(
                            ErrorCode::Invalid,
                            "native route selector is not valid Unicode",
                        )
                    })
                })
                .transpose()
        })?;
        let home = ROUTE_HOME_SELECTORS
            .iter()
            .filter_map(|name| {
                let value = selectors.get(*name)?;
                (is_native_route_home_value(value)
                    && value
                        .as_str()
                        .is_none_or(|path| !policy.contains_text(path)))
                .then(|| ((*name).to_owned(), value.clone()))
            })
            .collect();
        snapshot["native_route_home"] = Value::Object(home);
        snapshot["native_route_fingerprints"] =
            Value::Object(native_route_fingerprints(&selectors)?);
        snapshot["native_route_identity"] = Value::String(native_route_identity(selectors)?);
    }
    if policy.contains_value(&snapshot) {
        return Err(core::Error::new(
            ErrorCode::SecretInPayload,
            "frozen profile metadata contains a known credential",
        ));
    }
    *profile = snapshot;
    // The augmented snapshot is bounded by the existing Store admission/frame
    // checks. This capture proves inputs, never an effective native root/scope.
    Ok(())
}

fn canonical_stand_native_home(path: &Path, display_name: &str) -> core::Result<PathBuf> {
    check_directory_chain(path)?;
    path.canonicalize().map_err(|error| {
        core::Error::new(
            ErrorCode::PlatformIo,
            format!("resolve stand {display_name} home: {error}"),
        )
    })
}

/// Freeze an Agent's exact build output directory when the profile admits it
/// through `pass_env`. Only the literal `CARGO_TARGET_DIR` name is captured;
/// the value must be an absolute local path or it is skipped. Skipped means
/// absent: cleanup backfills only what is frozen here, and Agents may always
/// register their own target directory through `artifact.register`.
pub(crate) fn capture_build_inputs(
    profile: &mut Value,
    mut lookup: impl FnMut(&str) -> Option<OsString>,
) -> core::Result<()> {
    let names = profile
        .get("pass_env")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            core::Error::new(
                ErrorCode::Invalid,
                "resolved profile pass_env must be an array",
            )
        })?;
    let admitted = names
        .iter()
        .any(|name| name.as_str() == Some("CARGO_TARGET_DIR"));
    if !admitted {
        return Ok(());
    }
    let Some(value) = lookup("CARGO_TARGET_DIR") else {
        return Ok(());
    };
    let Ok(value) = value.into_string() else {
        return Ok(());
    };
    if value.is_empty()
        || value.len() > 4096
        || value.contains('\0')
        || value.chars().any(char::is_control)
        || !std::path::Path::new(&value).is_absolute()
    {
        return Ok(());
    }
    profile
        .as_object_mut()
        .ok_or_else(|| core::Error::new(ErrorCode::Invalid, "resolved profile must be an object"))?
        .insert("target_dir".to_owned(), Value::String(value));
    Ok(())
}
#[derive(Deserialize)]
struct FileConfig {
    #[serde(default, rename = "config_version")]
    _config_version: Option<i64>,
    #[serde(skip)]
    ignored_fields: Vec<String>,
    // The accepted definitions Store owns these sections after bootstrap.
    #[serde(default, rename = "extensions")]
    _extensions: Option<serde::de::IgnoredAny>,
    #[serde(default, rename = "process_profiles")]
    _process_profiles: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    profiles: HashMap<String, toml::Spanned<ProfileEntry>>,
    #[serde(default)]
    accounts: HashMap<String, toml::Spanned<AccountEntry>>,
    #[serde(default)]
    proxies: HashMap<String, toml::Spanned<ProxyEntry>>,
    #[serde(default)]
    projects: HashMap<String, toml::Spanned<ProjectEntry>>,
    #[serde(default)]
    capacity: CapacityConfig,
    #[serde(default)]
    automation: AutomationConfig,
    #[serde(default)]
    daemon: DaemonConfig,
    #[serde(default)]
    mail: MailConfig,
    #[serde(default)]
    cloud_mcp: Option<CloudMcpSettings>,
    #[serde(default)]
    routing: RoutingConfig,
    #[serde(default)]
    desktop: DesktopSettings,
    #[serde(default)]
    owner_rules: OwnerRulesConfig,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct OwnerRulesConfig {
    #[serde(default)]
    text: String,
    /// Use the built-in local delivery rule when no custom text is set.
    #[serde(default)]
    default_commit_only: Option<bool>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
pub(crate) struct RoutingConfig {
    #[serde(default)]
    pub(crate) default: Vec<String>,
    #[serde(default)]
    on_provider_failure: OnProviderFailure,
    /// Move owed work off a held or lost session. Absent means on.
    #[serde(default)]
    auto_handoff: Option<bool>,
    /// Ordered profiles authorized for automatic handoff.
    #[serde(default)]
    pub(crate) handoff_fallback: Vec<String>,
    /// Additional extensible roles share the same ordered candidate syntax.
    #[serde(flatten)]
    pub(crate) roles: BTreeMap<String, Vec<String>>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum OnProviderFailure {
    #[default]
    Stop,
    Next,
}

impl RoutingConfig {
    pub(crate) fn candidates(&self, role: &str) -> Option<&[String]> {
        if role == "default" {
            Some(&self.default)
        } else {
            self.roles.get(role).map(Vec::as_slice)
        }
    }

    pub(crate) fn provider_failover(&self) -> bool {
        self.on_provider_failure == OnProviderFailure::Next
    }

    pub(crate) fn auto_handoff(&self) -> bool {
        self.auto_handoff.unwrap_or(true)
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum DesktopTheme {
    Light,
    Dark,
    Amoled,
    Purple,
    Neon,
    Matrix,
    #[default]
    System,
}

/// What the desktop window opens at start.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum DesktopStartup {
    #[default]
    NewTask,
    LastConversation,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct DesktopWindow {
    width: u32,
    height: u32,
    /// The window's outer top-left in physical screen pixels, once moved.
    #[serde(default)]
    x: Option<i32>,
    #[serde(default)]
    y: Option<i32>,
    #[serde(default)]
    maximized: bool,
}

/// `[desktop] panels`: the desktop's sidebar and context pane widths in
/// DIPs, as their drag handles left them.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct DesktopPanels {
    sidebar: u32,
    pane: u32,
}

/// `[desktop] panels` bounds in DIPs: the desktop clamps its handles to
/// these (`ui/tokens.rs`).
const DESKTOP_SIDEBAR_WIDTH: std::ops::RangeInclusive<u32> = 200..=360;
const DESKTOP_PANE_WIDTH: std::ops::RangeInclusive<u32> = 320..=720;

/// One desktop model favorite or recent entry.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct DesktopModelRef {
    #[serde(default)]
    harness: String,
    #[serde(default)]
    model: String,
    #[serde(default)]
    effort: Option<String>,
}

/// One "Manage models" choice: a model (`model`) or a whole provider group
/// of one harness (`provider`) shown or hidden in the desktop's picker.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct DesktopModelVisibility {
    #[serde(default)]
    harness: String,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    provider: Option<String>,
    visible: bool,
}

/// One desktop display name: a sidebar project (`project:<key>`) or an
/// Agent (`agent:<id>`) and the name the owner gave it.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct DesktopDisplayName {
    key: String,
    name: String,
}

impl FileConfig {
    /// The owner's display name for a project: the first `[desktop]
    /// display_names` `project:*` entry matching `candidate_keys` in order.
    /// Empty names never match.
    pub(crate) fn desktop_project_name(&self, candidate_keys: &[String]) -> Option<String> {
        for key in candidate_keys {
            if let Some(name) = self.desktop.display_names.iter().find_map(|entry| {
                entry
                    .key
                    .eq_ignore_ascii_case(key)
                    .then(|| entry.name.clone())
            }) && !name.trim().is_empty()
            {
                return Some(name);
            }
        }
        None
    }
}

/// Bounded desktop preferences for the new-task picker: favorite models,
/// recent models (most recent first), collapsed projects and the last used
/// access level. Stored in the unified `[desktop]` section via the existing
/// settings writer.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct DesktopSettings {
    #[serde(default)]
    theme: DesktopTheme,
    #[serde(default)]
    window: Option<DesktopWindow>,
    #[serde(default)]
    startup: DesktopStartup,
    #[serde(default)]
    favorite_models: Vec<DesktopModelRef>,
    #[serde(default)]
    recent_models: Vec<DesktopModelRef>,
    #[serde(default)]
    collapsed_projects: Vec<String>,
    #[serde(default)]
    last_access: Option<String>,
    #[serde(default)]
    model_visibility: Vec<DesktopModelVisibility>,
    #[serde(default)]
    collapsed_model_groups: Vec<String>,
    #[serde(default)]
    display_names: Vec<DesktopDisplayName>,
    #[serde(default)]
    panels: Option<DesktopPanels>,
}

/// Bounds for the `[desktop]` picker lists.
const MAX_DESKTOP_FAVORITES: usize = 50;
const MAX_DESKTOP_RECENTS: usize = 20;
const MAX_DESKTOP_COLLAPSED: usize = 100;
const MAX_DESKTOP_VISIBILITY: usize = 500;
const MAX_DESKTOP_DISPLAY_NAMES: usize = 200;
/// Longest desktop display name, in characters.
const MAX_DESKTOP_DISPLAY_NAME_CHARS: usize = 120;

/// A verbatim desktop key: 1-256 bytes, no controls, no surrounding
/// whitespace.
fn desktop_key_valid(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && !value.chars().any(char::is_control)
        && value == value.trim()
}

fn desktop_error(message: &str) -> core::Error {
    core::Error::new(ErrorCode::ProfileError, format!("config.toml: {message}"))
}

impl DesktopSettings {
    fn validate(&self) -> core::Result<()> {
        if self.window.as_ref().is_some_and(|window| {
            !desktop_window_in_bounds(window.width, window.height, window.x, window.y)
        }) {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: desktop window must be 640 by 480 to 32768 by 32768, with x and y within -32768 to 32768",
            ));
        }
        if self.panels.as_ref().is_some_and(|panels| {
            !DESKTOP_SIDEBAR_WIDTH.contains(&panels.sidebar)
                || !DESKTOP_PANE_WIDTH.contains(&panels.pane)
        }) {
            return Err(desktop_error(
                "desktop panels must have sidebar 200 to 360 and pane 320 to 720",
            ));
        }
        if self.favorite_models.len() > MAX_DESKTOP_FAVORITES {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: desktop favorite_models exceeds 50 entries",
            ));
        }
        if self.recent_models.len() > MAX_DESKTOP_RECENTS {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: desktop recent_models exceeds 20 entries",
            ));
        }
        if self.collapsed_projects.len() > MAX_DESKTOP_COLLAPSED {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: desktop collapsed_projects exceeds 100 entries",
            ));
        }
        for entry in self.favorite_models.iter().chain(self.recent_models.iter()) {
            let harness = entry.harness.as_str();
            if !core::api::is_supported_harness(harness) {
                return Err(core::Error::new(
                    ErrorCode::ProfileError,
                    "config.toml: desktop model harness must be codex, claude, muse, opencode or antigravity",
                ));
            }
            let model = entry.model.as_str();
            if model.is_empty()
                || model.len() > 256
                || model.chars().any(char::is_control)
                || model != model.trim()
            {
                return Err(core::Error::new(
                    ErrorCode::ProfileError,
                    "config.toml: desktop model must be 1-256 bytes with no controls or surrounding whitespace",
                ));
            }
            if let Some(effort) = entry.effort.as_deref()
                && (effort.is_empty()
                    || effort.len() > 128
                    || effort.chars().any(char::is_control)
                    || effort != effort.trim())
            {
                return Err(core::Error::new(
                    ErrorCode::ProfileError,
                    "config.toml: desktop model effort must be 1-128 characters with no controls",
                ));
            }
        }
        for project in &self.collapsed_projects {
            if project.is_empty()
                || project.len() > 256
                || project.chars().any(char::is_control)
                || project != project.trim()
            {
                return Err(core::Error::new(
                    ErrorCode::ProfileError,
                    "config.toml: desktop collapsed_projects entries must be 1-256 characters with no controls",
                ));
            }
        }
        if let Some(access) = self.last_access.as_deref()
            && !matches!(access, "ask" | "auto" | "full")
        {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: desktop last_access must be ask, auto or full",
            ));
        }
        self.validate_picker_choices()
    }

    /// `model_visibility`, `collapsed_model_groups` and `display_names`.
    fn validate_picker_choices(&self) -> core::Result<()> {
        if self.model_visibility.len() > MAX_DESKTOP_VISIBILITY {
            return Err(desktop_error(
                "desktop model_visibility exceeds 500 entries",
            ));
        }
        for entry in &self.model_visibility {
            if !core::api::is_supported_harness(&entry.harness) {
                return Err(desktop_error(
                    "desktop model_visibility harness must be codex, claude, muse, opencode or antigravity",
                ));
            }
            match (entry.model.as_deref(), entry.provider.as_deref()) {
                (Some(value), None) | (None, Some(value)) if desktop_key_valid(value) => {}
                _ => {
                    return Err(desktop_error(
                        "desktop model_visibility entries name exactly one model or provider of 1-256 bytes with no controls or surrounding whitespace",
                    ));
                }
            }
        }
        if self.collapsed_model_groups.len() > MAX_DESKTOP_COLLAPSED {
            return Err(desktop_error(
                "desktop collapsed_model_groups exceeds 100 entries",
            ));
        }
        if !self
            .collapsed_model_groups
            .iter()
            .all(|group| desktop_key_valid(group))
        {
            return Err(desktop_error(
                "desktop collapsed_model_groups entries must be 1-256 bytes with no controls or surrounding whitespace",
            ));
        }
        if self.display_names.len() > MAX_DESKTOP_DISPLAY_NAMES {
            return Err(desktop_error("desktop display_names exceeds 200 entries"));
        }
        for entry in &self.display_names {
            let name = entry.name.as_str();
            if !desktop_key_valid(&entry.key)
                || !(entry.key.starts_with("project:") || entry.key.starts_with("agent:"))
                || name.is_empty()
                || name.chars().count() > MAX_DESKTOP_DISPLAY_NAME_CHARS
                || name.chars().any(char::is_control)
                || name != name.trim()
            {
                return Err(desktop_error(
                    "desktop display_names need a project: or agent: key and a 1-120 character name with no controls or surrounding whitespace",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(default)]
struct CloudMcpSettings {
    enabled: bool,
    cloudflared_executable: PathBuf,
    tunnel_id: String,
    credentials_file: PathBuf,
    hostname: String,
    access_team_name: String,
    access_audience_tag: String,
    #[serde(rename = "tunnel_config_source")]
    _tunnel_config_source: TunnelConfigSource,
    origin_port: u16,
    jwks_cache_max_s: u32,
    jwks_refresh_min_s: u32,
    body_limit_kib: u32,
    request_per_min: u32,
    request_burst: u32,
    session_limit: u32,
    grant_project_limit: usize,
    grant_method_limit: usize,
    grants: Vec<AccessGrantSettings>,
    manager_grants: HashMap<String, RemoteManagerGrantSettings>,
}

impl Default for CloudMcpSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            cloudflared_executable: PathBuf::new(),
            tunnel_id: String::new(),
            credentials_file: PathBuf::new(),
            hostname: String::new(),
            access_team_name: String::new(),
            access_audience_tag: String::new(),
            _tunnel_config_source: TunnelConfigSource::Local,
            origin_port: 3617,
            jwks_cache_max_s: 3_600,
            jwks_refresh_min_s: 30,
            body_limit_kib: 1_024,
            request_per_min: 60,
            request_burst: 10,
            session_limit: 128,
            grant_project_limit: 128,
            grant_method_limit: 256,
            grants: Vec::new(),
            manager_grants: HashMap::new(),
        }
    }
}

/// Swarm writes ingress for its locally managed connector.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum TunnelConfigSource {
    Local,
}

/// Access application binding and resource limits for the managed origin.
pub struct CloudOriginConfig {
    pub hostname: String,
    pub issuer: String,
    pub audience: String,
    pub jwks_cache_max_s: u32,
    pub jwks_refresh_min_s: u32,
    pub body_limit_kib: u32,
    pub request_per_min: u32,
    pub request_burst: u32,
    pub session_limit: u32,
}

#[derive(Deserialize)]
struct AccessGrantSettings {
    issuer: String,
    subject: String,
    projects: Vec<String>,
    methods: Vec<String>,
    rev: u64,
    #[serde(rename = "expires_utc", deserialize_with = "access_grant_expiry")]
    expires_utc_ms: i64,
}

fn access_grant_expiry<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> std::result::Result<i64, D::Error> {
    let value = String::deserialize(de)?;
    core::parse_rfc3339_timestamp_ms(&value)
        .ok_or_else(|| serde::de::Error::custom("Access Grant needs a valid RFC 3339 expiry"))
}

impl From<AccessGrantSettings> for core::RemoteAccessGrant {
    fn from(grant: AccessGrantSettings) -> Self {
        Self {
            issuer: grant.issuer,
            subject: grant.subject,
            projects: grant.projects,
            methods: grant.methods,
            revision: grant.rev,
            expires_utc_ms: grant.expires_utc_ms,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
struct RemoteManagerGrantSettings {
    project: String,
    audience: String,
    subject: String,
    revision: i64,
}

pub(crate) use crate::platform::data_dir::NEW_STORE_RETENTION_CONFIG;

/// Unread mailbox bounds consumed by `mail.send` admission. See
/// docs/spec/configuration.md: mail. Unlike retention windows, these always
/// apply: an unset value keeps its coordination-contract default.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct MailConfig {
    #[serde(default = "default_max_unread_bytes_per_agent")]
    pub(crate) max_unread_bytes_per_agent: i64,
    #[serde(default = "default_max_unread_messages_per_agent")]
    pub(crate) max_unread_messages_per_agent: i64,
}

impl Default for MailConfig {
    fn default() -> Self {
        Self {
            max_unread_bytes_per_agent: default_max_unread_bytes_per_agent(),
            max_unread_messages_per_agent: default_max_unread_messages_per_agent(),
        }
    }
}

impl MailConfig {
    fn validate(self) -> core::Result<Self> {
        if self.max_unread_bytes_per_agent <= 0 {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: mail.max_unread_bytes_per_agent must be a positive integer",
            ));
        }
        if self.max_unread_messages_per_agent <= 0 {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: mail.max_unread_messages_per_agent must be a positive integer",
            ));
        }
        Ok(self)
    }

    pub(crate) fn limits(&self) -> core::api::MailLimits {
        core::api::MailLimits {
            max_unread_bytes_per_agent: self.max_unread_bytes_per_agent,
            max_unread_messages_per_agent: self.max_unread_messages_per_agent,
        }
    }
}

fn default_max_unread_bytes_per_agent() -> i64 {
    core::api::DEFAULT_MAX_UNREAD_BYTES_PER_AGENT
}

fn default_max_unread_messages_per_agent() -> i64 {
    core::api::DEFAULT_MAX_UNREAD_MESSAGES_PER_AGENT
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct TimedAttentionConfig {
    #[serde(default = "default_attention_enabled")]
    pub(crate) enabled: bool,
    #[serde(default)]
    pub(crate) threshold_secs: Option<i64>,
}

impl Default for TimedAttentionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            threshold_secs: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct NoProgressAttentionConfig {
    #[serde(default = "default_attention_enabled")]
    pub(crate) enabled: bool,
    #[serde(default)]
    pub(crate) threshold_secs: Option<i64>,
    /// Automatic interruption after a no-progress notice is opt-in.
    #[serde(default)]
    pub(crate) interrupt: bool,
}

impl Default for NoProgressAttentionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            threshold_secs: None,
            interrupt: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct SwitchAttentionConfig {
    #[serde(default = "default_attention_enabled")]
    pub(crate) enabled: bool,
}

impl Default for SwitchAttentionConfig {
    fn default() -> Self {
        Self { enabled: true }
    }
}

fn default_attention_enabled() -> bool {
    true
}

// Keep only presence for the cutover notice. The old values have no policy effect.
fn retired_growth_setting<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    serde::de::IgnoredAny::deserialize(deserializer).map(|_| true)
}

fn ignore_retired_setting<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    serde::de::IgnoredAny::deserialize(deserializer).map(|_| false)
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
pub(crate) struct AttentionConfig {
    #[serde(default)]
    pub(crate) no_progress: NoProgressAttentionConfig,
    #[serde(default)]
    pub(crate) no_code_progress: TimedAttentionConfig,
    #[serde(default)]
    pub(crate) children_unattended: TimedAttentionConfig,
    #[serde(default)]
    pub(crate) source_unhealthy: SwitchAttentionConfig,
    #[serde(default)]
    pub(crate) agent_lost: SwitchAttentionConfig,
    #[serde(default)]
    pub(crate) provider_refusal: SwitchAttentionConfig,
    #[serde(
        default,
        rename = "session_growth",
        deserialize_with = "retired_growth_setting"
    )]
    legacy_session_growth: bool,
    /// Retained only so existing deny-unknown-fields configuration continues to load.
    #[serde(
        rename = "repeated_command_failure",
        default,
        deserialize_with = "ignore_retired_setting"
    )]
    pub(crate) _legacy_repeated_command_failure: bool,
}

impl AttentionConfig {
    fn validate_with_legacy_threshold(mut self, legacy_secs: i64) -> core::Result<Self> {
        for (name, config) in [
            ("no_progress", &mut self.no_progress.threshold_secs),
            (
                "no_code_progress",
                &mut self.no_code_progress.threshold_secs,
            ),
            (
                "children_unattended",
                &mut self.children_unattended.threshold_secs,
            ),
        ] {
            let threshold = config.get_or_insert(legacy_secs);
            if *threshold <= 0 || *threshold > i64::MAX / 1_000 {
                return Err(core::Error::new(
                    ErrorCode::ProfileError,
                    format!(
                        "config.toml: daemon.attention.{name}.threshold_secs must be a positive integer whose millisecond value fits in i64",
                    ),
                ));
            }
        }
        Ok(self)
    }
}
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct DaemonConfig {
    /// Whether to reopen eligible idle retained sessions after restart.
    #[serde(default)]
    pub(crate) on_restart: OnRestart,
    #[serde(default)]
    pub(crate) chats_root: Option<String>,
    #[serde(default)]
    pub(crate) artifact_roots: Vec<String>,
    #[serde(default)]
    pub(crate) retention: RetentionConfig,
    /// Daemon log verbosity: `standard` (working mode) or `debug`
    /// (everything mode). Hot-reloadable through `settings.save`; changing
    /// only this key never requires a restart. See
    /// docs/spec/configuration.md: daemon logging.
    #[serde(default = "default_log_level")]
    pub(crate) log_level: String,
    /// Hierarchy fanout bounds consumed by launch/selector admission. See
    /// docs/spec/configuration.md: daemon limits. Deserialized directly as
    /// the core type: unlike retention windows these always apply, so an
    /// unset value keeps its coordination-contract default.
    #[serde(default)]
    pub(crate) limits: core::api::HierarchyLimits,
    /// Legacy fallback for per-kind attention thresholds. Retained for older
    /// config files; new settings belong under daemon.attention.<kind>.
    /// The value remains advisory and never infers agent death.
    #[serde(default = "default_attention_suspicion_secs")]
    pub(crate) attention_suspicion_secs: i64,
    #[serde(default)]
    pub(crate) attention: AttentionConfig,
    /// Heavy-episode thresholds for one `activity.heavy` event: a child
    /// process tree whose wall time, consumed CPU or peak RSS crosses any one
    /// threshold. See docs/spec/monitoring.md; defaults tune from real data.
    #[serde(default = "default_heavy_wall_secs")]
    pub(crate) heavy_wall_secs: i64,
    #[serde(default = "default_heavy_cpu_secs")]
    pub(crate) heavy_cpu_secs: i64,
    #[serde(default = "default_heavy_rss_bytes")]
    pub(crate) heavy_rss_bytes: i64,
    #[serde(
        default,
        rename = "session_growth_ratio_permille",
        deserialize_with = "retired_growth_setting"
    )]
    legacy_growth_ratio: bool,
    #[serde(
        default,
        rename = "session_file_bytes",
        deserialize_with = "retired_growth_setting"
    )]
    legacy_growth_file_size: bool,
    /// Maximum seconds Swarm waits after turn end for an Agent-started
    /// background process to exit before delivering a still-running Swarm note.
    #[serde(default = "default_background_wake_max_wait_secs")]
    pub(crate) background_wake_max_wait_secs: i64,
    /// Accept the retired key so existing strict config files still load.
    #[serde(
        default,
        rename = "checkpoint_max_file_bytes",
        deserialize_with = "ignore_retired_setting"
    )]
    _legacy_checkpoint_max_file_bytes: bool,
    /// Accept the retired key so existing strict config files still load.
    #[serde(
        default,
        rename = "checkpoint_max_total_bytes",
        deserialize_with = "ignore_retired_setting"
    )]
    _legacy_checkpoint_max_total_bytes: bool,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum OnRestart {
    Hold,
    #[default]
    Continue,
}

fn default_log_level() -> String {
    "standard".to_owned()
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            on_restart: OnRestart::default(),
            chats_root: None,
            artifact_roots: Vec::new(),
            retention: RetentionConfig::default(),
            log_level: default_log_level(),
            limits: core::api::HierarchyLimits::default(),
            attention_suspicion_secs: default_attention_suspicion_secs(),
            attention: AttentionConfig::default(),
            heavy_wall_secs: default_heavy_wall_secs(),
            heavy_cpu_secs: default_heavy_cpu_secs(),
            heavy_rss_bytes: default_heavy_rss_bytes(),
            legacy_growth_ratio: false,
            legacy_growth_file_size: false,
            background_wake_max_wait_secs: default_background_wake_max_wait_secs(),
            _legacy_checkpoint_max_file_bytes: false,
            _legacy_checkpoint_max_total_bytes: false,
        }
    }
}

fn default_heavy_wall_secs() -> i64 {
    core::DEFAULT_HEAVY_WALL_SECS as i64
}

fn default_heavy_cpu_secs() -> i64 {
    core::DEFAULT_HEAVY_CPU_SECS as i64
}

fn default_heavy_rss_bytes() -> i64 {
    core::DEFAULT_HEAVY_RSS_BYTES as i64
}

fn default_background_wake_max_wait_secs() -> i64 {
    core::DEFAULT_BACKGROUND_WAKE_MAX_WAIT_SECS
}

impl DaemonConfig {
    fn validate(self) -> core::Result<Self> {
        if let Some(path) = &self.chats_root {
            validate_absolute_setting_path(path).map_err(|reason| {
                core::Error::new(
                    ErrorCode::ProfileError,
                    format!("daemon.chats_root {reason}"),
                )
            })?;
        }
        if self.artifact_roots.len() > 32 {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "daemon.artifact_roots must contain at most 32 paths",
            ));
        }
        for (index, path) in self.artifact_roots.iter().enumerate() {
            validate_absolute_setting_path(path).map_err(|reason| {
                core::Error::new(
                    ErrorCode::ProfileError,
                    format!("daemon.artifact_roots[{index}] {reason}"),
                )
            })?;
        }
        self.limits.validate().map_err(|error| {
            core::Error::new(
                ErrorCode::ProfileError,
                format!("config.toml: {}", error.message),
            )
        })?;
        if self.attention_suspicion_secs <= 0 || self.attention_suspicion_secs > i64::MAX / 1_000 {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: daemon.attention_suspicion_secs must be a positive integer whose millisecond value fits in i64",
            ));
        }
        let attention = self
            .attention
            .validate_with_legacy_threshold(self.attention_suspicion_secs)?;
        // Parse here so an invalid level is a config error, not a silent
        // fallback. The live value is applied at startup and on every
        // `settings.save` through `crate::logging`.
        crate::logging::LogLevel::parse(&self.log_level)?;
        if self.heavy_wall_secs <= 0 || self.heavy_wall_secs > 31_536_000 {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: daemon.heavy_wall_secs must be a positive integer within one year",
            ));
        }
        if self.heavy_cpu_secs <= 0 || self.heavy_cpu_secs > 31_536_000 {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: daemon.heavy_cpu_secs must be a positive integer within one year",
            ));
        }
        if self.heavy_rss_bytes <= 0 {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: daemon.heavy_rss_bytes must be a positive integer",
            ));
        }
        if self.background_wake_max_wait_secs <= 0
            || self.background_wake_max_wait_secs > core::MAX_BACKGROUND_WAKE_MAX_WAIT_SECS
        {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                format!(
                    "config.toml: daemon.background_wake_max_wait_secs must be between 1 and {}",
                    core::MAX_BACKGROUND_WAKE_MAX_WAIT_SECS
                ),
            ));
        }
        Ok(Self {
            chats_root: self.chats_root,
            on_restart: self.on_restart,
            artifact_roots: self.artifact_roots,
            retention: self.retention.validate()?,
            limits: self.limits,
            attention_suspicion_secs: self.attention_suspicion_secs,
            attention,
            log_level: self.log_level,
            heavy_wall_secs: self.heavy_wall_secs,
            heavy_cpu_secs: self.heavy_cpu_secs,
            heavy_rss_bytes: self.heavy_rss_bytes,
            legacy_growth_ratio: self.legacy_growth_ratio,
            legacy_growth_file_size: self.legacy_growth_file_size,
            background_wake_max_wait_secs: self.background_wake_max_wait_secs,
            _legacy_checkpoint_max_file_bytes: self._legacy_checkpoint_max_file_bytes,
            _legacy_checkpoint_max_total_bytes: self._legacy_checkpoint_max_total_bytes,
        })
    }

    pub(crate) fn heavy_thresholds(&self) -> core::Result<core::HeavyThresholds> {
        let thresholds = core::HeavyThresholds {
            wall_secs: u64::try_from(self.heavy_wall_secs).map_err(|_| {
                core::Error::new(
                    ErrorCode::ConfigError,
                    "observe heavy wall threshold is out of range",
                )
            })?,
            cpu_secs: u64::try_from(self.heavy_cpu_secs).map_err(|_| {
                core::Error::new(
                    ErrorCode::ConfigError,
                    "observe heavy CPU threshold is out of range",
                )
            })?,
            rss_bytes: u64::try_from(self.heavy_rss_bytes).map_err(|_| {
                core::Error::new(
                    ErrorCode::ConfigError,
                    "observe heavy RSS threshold is out of range",
                )
            })?,
        };
        thresholds.validate()?;
        Ok(thresholds)
    }
}

#[derive(Deserialize)]
struct AccountEntry {
    // Import once into the accepted Account policy.
    #[serde(default, rename = "max_live")]
    legacy_max_live: Option<u64>,
    #[serde(default, rename = "quota_reserve_percent")]
    legacy_quota_reserve: Option<serde::de::IgnoredAny>,
    #[serde(default, rename = "quota_unknown")]
    legacy_quota_unknown: Option<serde::de::IgnoredAny>,
}
/// Owner-set bounds for the daemon-wide, per-project and per-assignment
/// admission scopes (`global:swarm`, `project:<id>`, `manager_assignment:<id>`).
/// A missing limit (`None`) is unlimited, as for profile, account and proxy
/// caps; `0` disables admission to that scope. Limits ride the frozen launch
/// snapshot, so lowering one blocks new admissions without stopping running
/// work.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
pub(crate) struct CapacityConfig {
    #[serde(default)]
    pub(crate) global_max_live: Option<u64>,
    #[serde(default)]
    pub(crate) projects: HashMap<String, CapacityProjectEntry>,
}

/// Per-project Owner bounds: the project cap and the manager-assignment cap.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
pub(crate) struct CapacityProjectEntry {
    #[serde(default)]
    pub(crate) max_live: Option<u64>,
    #[serde(default)]
    pub(crate) manager_max_live: Option<u64>,
    #[serde(default)]
    pub(crate) manager_min_live: Option<u64>,
    #[serde(default)]
    pub(crate) manager_priority_max: Option<u8>,
}

struct ProxyBaseUrls {
    provider_url: String,
}

impl<'de> Deserialize<'de> for ProxyBaseUrls {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EndpointVisitor {
            keys: &'static [&'static str],
        }
        impl<'de> serde::de::Visitor<'de> for EndpointVisitor {
            type Value = ProxyBaseUrls;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an adopted proxy endpoint table")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut fields: A,
            ) -> Result<Self::Value, A::Error> {
                use serde::de::Error;
                let expected = self.keys[0];
                let mut provider_url = None;
                while let Some(key) = fields.next_key::<String>()? {
                    if key != expected {
                        return Err(A::Error::unknown_field(&key, self.keys));
                    }
                    if provider_url.is_some() {
                        return Err(A::Error::duplicate_field(expected));
                    }
                    provider_url = Some(fields.next_value()?);
                }
                Ok(ProxyBaseUrls {
                    provider_url: provider_url.ok_or_else(|| A::Error::missing_field(expected))?,
                })
            }
        }

        let keys = core::api::HarnessCapabilities::declarations()
            .iter()
            .map(|(_, caps)| caps.native_route.proxy_endpoint_keys())
            .find(|keys| !keys.is_empty())
            .ok_or_else(|| serde::de::Error::custom("adopted proxy endpoints are unsupported"))?;
        deserializer.deserialize_map(EndpointVisitor { keys })
    }
}
#[derive(Deserialize)]
struct ProxyEntry {
    attach: String,
    health: String,
    #[serde(default)]
    api_key_env: Option<String>,
    #[serde(default)]
    max_live: Option<u64>,
    base_url_for: ProxyBaseUrls,
}
#[derive(Deserialize)]
struct ProfileEntry {
    harness: String,
    #[serde(default)]
    proxy: Option<String>,
    #[serde(default)]
    account: Option<String>,
    #[serde(default, rename = "max_live")]
    legacy_max_live: Option<u64>,
    #[serde(
        default,
        rename = "context_ceiling_tokens",
        deserialize_with = "retired_growth_setting"
    )]
    legacy_context_ceiling: bool,
    #[serde(default, rename = "quota_reserve_percent")]
    legacy_quota_reserve: Option<serde::de::IgnoredAny>,
    #[serde(default, rename = "quota_unknown")]
    legacy_quota_unknown: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    cmd: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    launch_models: Vec<String>,
    #[serde(default)]
    effort: Option<String>,
    #[serde(default)]
    approval: Option<String>,
    #[serde(default)]
    collaboration_mode: Option<String>,
    #[serde(default)]
    cyber_access_program: Option<core::CyberAccessProgram>,
    #[serde(default)]
    permissions: Option<String>,
    #[serde(default)]
    approval_policy: Option<String>,
    #[serde(default)]
    project_doc_max_bytes: Option<u64>,
    #[serde(default)]
    mcp: Option<String>,
    #[serde(default)]
    mcp_allow: Option<Vec<String>>,
    #[serde(default)]
    auth_integration: Option<String>,
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    dangerously_skip_permissions: Option<bool>,
    #[serde(default)]
    control: Option<String>,
    #[serde(default)]
    child_profiles: Option<Vec<String>>,
    #[serde(default)]
    native_subagents: Option<String>,
    #[serde(default)]
    pass_env: Option<Vec<String>>,
    #[serde(default)]
    process_requirements: core::api::ProcessRestrictions,
    #[serde(default)]
    pass_agent_identity_to_shell: Option<bool>,
    #[serde(default)]
    setup: Vec<crate::setup::SetupEntry>,
    #[serde(default = "default_scratch")]
    scratch: Vec<String>,
    #[serde(default, deserialize_with = "decode_local_provider")]
    local_provider: Option<Value>,
}

fn decode_local_provider<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Value>, D::Error> {
    let payload = Value::deserialize(deserializer)?;
    // Preserve the strict settings parser. Harness support for this field is
    // checked separately when the profile is prepared for admission.
    if let Some(schema) = core::api::HarnessCapabilities::declarations()
        .iter()
        .find_map(|(_, capabilities)| capabilities.profile.local_provider)
    {
        (schema.check_shape)(&payload).map_err(serde::de::Error::custom)?;
    }
    Ok(Some(payload))
}

fn configured_route_credential_env_names(
    proxies: &HashMap<String, toml::Spanned<ProxyEntry>>,
) -> Vec<String> {
    proxies
        .values()
        .filter_map(|proxy| proxy.get_ref().api_key_env.as_deref())
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect()
}

pub(crate) fn harness_secret_refs(profile: &Value) -> impl Iterator<Item = &str> {
    [
        profile["route_binding"]["client_key_env_name"].as_str(),
        profile["local_provider"]["api_key_env"].as_str(),
        profile["api_key_env"].as_str(),
    ]
    .into_iter()
    .flatten()
}

pub(crate) fn process_restrictions(
    profile: &Value,
) -> core::Result<core::api::ProcessRestrictions> {
    profile
        .get("process_requirements")
        .map(|requirements| {
            serde_json::from_value(requirements.clone()).map_err(|_| {
                core::Error::new(
                    ErrorCode::ProfileError,
                    "invalid frozen process requirements",
                )
            })
        })
        .transpose()
        .map(Option::unwrap_or_default)
}

pub(crate) fn unverified_process_restriction(
    requirements: core::api::ProcessRestrictions,
) -> Option<core::api::RouteQualificationRefusal> {
    use core::api::RouteQualificationRefusal;

    if requirements.require_os_isolation {
        Some(RouteQualificationRefusal::OsIsolationUnverified)
    } else if requirements.require_network_isolation {
        Some(RouteQualificationRefusal::NetworkIsolationUnverified)
    } else if requirements.require_detached_custody {
        Some(RouteQualificationRefusal::DetachedCustodyUnverified)
    } else {
        None
    }
}

pub(crate) fn shell_credential_protection_refusal(
    harness: &str,
    restrictions: core::api::ProcessRestrictions,
) -> Option<core::api::RouteQualificationRefusal> {
    use core::api::RouteQualificationRefusal as Refusal;

    if restrictions.require_shell_credential_protection && harness == "claude" && cfg!(windows) {
        return Some(Refusal::ClaudeShellProtectionNativeWindows);
    }
    (restrictions.require_shell_credential_protection
        && (!cfg!(target_os = "linux")
            || core::api::HarnessCapabilities::of(harness)
                .shell_credential_protection
                .is_none()))
    .then_some(Refusal::ShellCredentialProtectionUnsupported)
}

fn scope_managed_secret_refs(config: &FileConfig, snapshot: &mut Value) {
    let managed = configured_route_credential_env_names(&config.proxies);
    let native_refs = config
        .profiles
        .values()
        .filter_map(|entry| entry.get_ref().local_provider.as_ref()?["api_key_env"].as_str());
    let managed: Vec<_> = managed
        .iter()
        .map(String::as_str)
        .chain(native_refs)
        .collect();
    let selected: Vec<_> = harness_secret_refs(snapshot).map(str::to_owned).collect();
    if let Some(names) = snapshot["pass_env"].as_array_mut() {
        names.retain(|value| {
            value.as_str().is_none_or(|name| {
                selected.iter().any(|key| env_name_matches(name, key))
                    || !managed.iter().any(|key| env_name_matches(name, key))
            })
        });
    }
}

pub(crate) fn build_process_environment(profile: &Value) -> core::Result<JsonMap<String, Value>> {
    prepare_process_environment(profile).map(|(environment, _)| environment)
}

/// A prepared metadata reader uses the same private environment that was
/// verified before cache lookup. Readers that require a verified route can
/// refuse legacy snapshots before spawning.
pub(crate) struct MetadataRoute {
    pub(crate) environment: Value,
    pub(crate) identity: Option<String>,
}

pub(crate) fn metadata_route(profile: &Value) -> core::Result<MetadataRoute> {
    let (environment, identity) = prepare_process_environment(profile)?;
    let identity = identity.filter(|_| metadata_route_scope_known(profile, &environment));
    Ok(MetadataRoute {
        environment: Value::Object(environment),
        identity,
    })
}

fn captured_store_inputs_valid(values: &JsonMap<String, Value>) -> bool {
    let frozen = frozen_store_selectors;
    let legacy =
        || profile_environments().flat_map(|profile| profile.legacy_captured_paths.iter().copied());
    let has_exact_key = |selector| {
        values
            .keys()
            .filter(|name| native_store_selector(name) == Some(selector))
            .count()
            == 1
    };
    values
        .values()
        .all(|value| value.is_null() || value.is_string())
        && frozen().all(has_exact_key)
        && (values.len() == frozen().count()
            || (values.len() == frozen().count() + legacy().count() && legacy().all(has_exact_key)))
}

fn prepare_process_environment(
    profile: &Value,
) -> core::Result<(JsonMap<String, Value>, Option<String>)> {
    let restrictions = process_restrictions(profile)?;
    let harness = profile["harness"].as_str().unwrap_or_default();
    if let Some(reason) = unverified_process_restriction(restrictions)
        .or_else(|| shell_credential_protection_refusal(harness, restrictions))
    {
        return Err(core::Error::new(
            ErrorCode::Unsupported,
            reason.description(),
        ));
    }
    let captured = profile
        .get("pass_env_values")
        .map(|value| {
            value
                .as_object()
                .filter(|values| captured_store_inputs_valid(values))
                .ok_or_else(|| {
                    core::Error::new(
                        ErrorCode::Invalid,
                        "frozen native store inputs are malformed",
                    )
                })
        })
        .transpose()?;
    if captured.is_none()
        && core::api::HarnessCapabilities::of(profile["harness"].as_str().unwrap_or_default())
            .frozen_store_environment
            .is_some()
    {
        return Err(core::Error::new(
            ErrorCode::Invalid,
            "frozen native store inputs are missing",
        ));
    }
    let mut environment = JsonMap::new();
    for name in BASE_ENVIRONMENT_NAMES {
        if let Some(value) = std::env::var_os(name) {
            let value = value.into_string().map_err(|_| {
                core::Error::new(
                    ErrorCode::Invalid,
                    format!("base environment variable {name} is not valid Unicode"),
                )
            })?;
            insert_environment(&mut environment, name, value);
        }
    }

    let pass_env = match profile.get("pass_env") {
        Some(Value::Array(names)) => Some(names.as_slice()),
        None => None,
        _ => {
            return Err(core::Error::new(
                ErrorCode::Invalid,
                "frozen profile pass_env must be an array of names",
            ));
        }
    };
    if let Some(pass_env) = pass_env {
        for value in pass_env {
            let name = value
                .as_str()
                .filter(|name| crate::common::valid_environment_name(name))
                .ok_or_else(|| {
                    core::Error::new(
                        ErrorCode::Invalid,
                        "frozen profile pass_env entries must be environment variable names",
                    )
                })?;
            if reserved_eliot_environment_name(name) {
                return Err(core::Error::new(
                    ErrorCode::Invalid,
                    "frozen profile pass_env cannot include reserved ELIOT_* names",
                ));
            }
            if managed_native_update_environment_name(name) {
                continue;
            }
            if let Some(selector) = native_store_selector(name) {
                let frozen = captured.into_iter().flatten().find_map(|(name, value)| {
                    (native_store_selector(name) == Some(selector)).then_some(value)
                });
                match frozen {
                    Some(Value::String(value)) => {
                        insert_environment(&mut environment, selector, value.to_owned());
                        continue;
                    }
                    // A captured null suppresses future ambient values. Empty
                    // stays empty.
                    Some(_) => continue,
                    // A legacy snapshot predates this selector: keep the
                    // previous live lookup instead of failing the launch.
                    None => {}
                }
            }
            if let Some(value) = std::env::var_os(name) {
                let value = value.into_string().map_err(|_| {
                    core::Error::new(
                        ErrorCode::Invalid,
                        format!("pass_env variable {name} is not valid Unicode"),
                    )
                })?;
                insert_environment(&mut environment, name, value);
            }
        }
    }
    if harness_secret_refs(profile).any(|name| {
        !environment.iter().any(|(key, value)| {
            env_name_matches(key, name) && value.as_str().is_some_and(|value| !value.is_empty())
        })
    }) {
        return Err(core::Error::new(
            ErrorCode::AuthRequired,
            "A selected harness credential environment reference is unavailable",
        ));
    }

    // These captured default paths select the native home. Reapply them before
    // checking the route so the controller launcher's environment cannot reselect it.
    let frozen_home = profile.get("native_route_home");
    if let Some(home) = frozen_home {
        let home = home.as_object().ok_or_else(|| {
            core::Error::new(
                ErrorCode::Invalid,
                "frozen native route home inputs are malformed",
            )
        })?;
        for (name, value) in home {
            if !ROUTE_HOME_SELECTORS.contains(&name.as_str()) || !is_native_route_home_value(value)
            {
                return Err(core::Error::new(
                    ErrorCode::Invalid,
                    "frozen native route home inputs are malformed",
                ));
            }
            if let Some(value) = value.as_str() {
                insert_environment(&mut environment, name, value.to_owned());
            } else {
                environment.retain(|key, _| {
                    key != name && (!cfg!(windows) || !key.eq_ignore_ascii_case(name))
                });
            }
        }
    }

    let identity = match profile.get("native_route_identity") {
        None => None,
        Some(frozen) => {
            let selectors = native_route_selectors(profile, |name| {
                Ok(environment.iter().find_map(|(key, value)| {
                    (key == name || (cfg!(windows) && key.eq_ignore_ascii_case(name)))
                        .then(|| value.as_str().map(str::to_owned))
                        .flatten()
                }))
            })?;
            let current = native_route_identity(selectors.clone())?;
            if frozen.as_str() != Some(current.as_str()) {
                let prior = frozen
                    .as_str()
                    .filter(|value| {
                        value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
                    })
                    .unwrap_or("invalid");
                let changed =
                    if let Some(expected) = profile["native_route_fingerprints"].as_object() {
                        let observed = native_route_fingerprints(&selectors)?;
                        // Only keys derived from the known selector set and valid
                        // fingerprints can be displayed from persisted evidence.
                        observed
                            .iter()
                            .filter_map(|(name, new)| {
                                let old = expected.get(name)?.as_str()?;
                                let new = new.as_str()?;
                                (old != new && safe_route_fingerprint(name, old))
                                    .then(|| format!("{name} {old} -> {new}"))
                            })
                            .collect::<Vec<_>>()
                    } else {
                        Vec::new()
                    };
                let change = if changed.is_empty() {
                    format!("native_route_identity {prior} -> {current}")
                } else {
                    changed.join(", ")
                };
                return Err(core::Error::new(
                    if frozen_home.is_some() {
                        ErrorCode::ProfileError
                    } else {
                        ErrorCode::Unavailable
                    },
                    format!("frozen native route changed: {change}"),
                ));
            }
            Some(current)
        }
    };
    Ok((environment, identity))
}

pub(crate) fn insert_environment(
    environment: &mut JsonMap<String, Value>,
    name: &str,
    value: String,
) {
    #[cfg(windows)]
    if let Some(existing) = environment
        .keys()
        .find(|existing| existing.eq_ignore_ascii_case(name))
        .cloned()
    {
        environment.insert(existing, Value::String(value));
        return;
    }
    environment.insert(name.to_owned(), Value::String(value));
}

fn valid_environment_name(name: &str) -> bool {
    if name.is_empty() || name.len() > MAX_ENV_NAME_LEN {
        return false;
    }
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|character| character.is_ascii_alphabetic() || character == '_')
        && chars.all(|character| character.is_ascii_alphanumeric() || character == '_')
}

/// Validated profile snapshot cache keyed by file content revision.
///
/// The router holds one of these (never a global). Launch admission still
/// resolves per launch, but file reads plus full validation run once per
/// content revision: any byte change re-validates, errors stay typed.
#[derive(Default)]
pub(crate) struct ProfileCache {
    cached: Option<CachedProfileConfig>,
}
struct CachedProfileConfig {
    revision: Option<String>,
    source: String,
    config: Option<FileConfig>,
    snapshots: HashMap<String, Value>,
}
/// Router launch-admission entry point: reuse the validated snapshot when the
/// file revision matches, otherwise re-read, re-validate and re-cache.
/// A missing file caches the miss until it appears; parse failures are never
/// cached, so the next launch re-validates the same bytes identically.
pub(crate) fn resolve_profile_cached(
    cache: &Mutex<ProfileCache>,
    data_root: &Path,
    name: &str,
) -> core::Result<Value> {
    validate_profile_name(name)?;
    let current_source = read_config_source(data_root)?;
    let current_revision = current_source.as_deref().map(profiles_edit::revision_of);
    {
        let guard = cache
            .lock()
            .map_err(|_| core::Error::new(ErrorCode::Internal, "profile cache poisoned"))?;
        if let Some(cached) = guard.cached.as_ref()
            && cached.revision == current_revision
        {
            if let Some(config) = cached.config.as_ref() {
                let snapshot = match cached.snapshots.get(name) {
                    Some(hit) => hit.clone(),
                    None => resolve_profile_in(config, &cached.source, name)?,
                };
                return Ok(snapshot);
            }
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                format!("config.toml: profiles.{name}: profile not found"),
            ));
        }
    }
    let Some(source) = current_source else {
        let mut guard = cache
            .lock()
            .map_err(|_| core::Error::new(ErrorCode::Internal, "profile cache poisoned"))?;
        guard.cached = Some(CachedProfileConfig {
            revision: None,
            source: String::new(),
            config: None,
            snapshots: HashMap::new(),
        });
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            format!("config.toml: profiles.{name}: profile not found"),
        ));
    };
    let config = parse_config(&source)?;
    let snapshot = resolve_profile_in(&config, &source, name)?;
    let mut guard = cache
        .lock()
        .map_err(|_| core::Error::new(ErrorCode::Internal, "profile cache poisoned"))?;
    match guard.cached.as_mut() {
        Some(cached) if cached.revision == current_revision => {
            cached.snapshots.insert(name.to_owned(), snapshot.clone());
        }
        _ => {
            let mut snapshots = HashMap::new();
            snapshots.insert(name.to_owned(), snapshot.clone());
            guard.cached = Some(CachedProfileConfig {
                revision: current_revision,
                source,
                config: Some(config),
                snapshots,
            });
        }
    }
    Ok(snapshot)
}

/// Launch-time profile resolution over already parsed source text. The same
/// path validates an edited draft before `settings.save` replaces the file,
/// so a saved profile is one the next launch can resolve. Only the requested
/// profile closure is validated here (the name itself plus the child, account
/// and proxy references its own freeze steps check): one invalid sibling name
/// must not fence resolving an unrelated valid profile. Unrelated names are
/// reported lazily when they are resolved; `settings.save` still covers every
/// profile by resolving each one.
fn resolve_profile_in(config: &FileConfig, source: &str, name: &str) -> core::Result<Value> {
    validate_profile_name(name)?;
    if config.profiles.len() > MAX_PROFILES {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "config.toml: profiles: profile count exceeds 256 entries",
        ));
    }
    let entry = config.profiles.get(name).ok_or_else(|| {
        core::Error::new(
            ErrorCode::ProfileError,
            format!("config.toml: profiles.{name}: profile not found"),
        )
    })?;
    let site = ProfileSite {
        name,
        source,
        offset: entry.span().start,
    };
    let snapshot = snapshot_from_entry(name, entry.get_ref(), site.offset, source)?;
    let snapshot = freeze_child_profiles(
        name,
        entry.get_ref(),
        config,
        entry.span().start,
        source,
        snapshot,
    )?;
    let snapshot =
        freeze_native_subagents(name, entry.get_ref(), entry.span().start, source, snapshot)?;
    let mut snapshot = bind_route_and_capacity(
        name,
        entry.get_ref(),
        config,
        entry.span().start,
        source,
        snapshot,
    )?;
    scope_managed_secret_refs(config, &mut snapshot);
    Ok(snapshot)
}

/// Freeze the owner-configured Agent child allow-list for this profile.
/// Each name must be an existing configured profile, and a profile must not
/// list itself. The Owner grants cross-harness authority by naming the child's
/// own profile; policy names are never translated from the parent's harness.
/// The frozen list is captured in the parent snapshot, so a later config
/// edit cannot widen an already-running manager. Absent means empty: Agent
/// children reuse the parent profile only.
fn freeze_child_profiles(
    profile_name: &str,
    entry: &ProfileEntry,
    config: &FileConfig,
    table_offset: usize,
    source: &str,
    mut snapshot: Value,
) -> core::Result<Value> {
    let fail = |message: &str| {
        profile_field_error(
            source,
            table_offset,
            profile_name,
            "child_profiles",
            message,
            ErrorCode::ProfileError,
        )
    };
    let Some(raw) = entry.child_profiles.as_deref() else {
        snapshot["child_profiles"] = Value::Array(Vec::new());
        return Ok(snapshot);
    };
    if raw.len() > MAX_CHILD_PROFILES {
        return Err(fail("exceeds 64 entries"));
    }
    let mut frozen = Vec::with_capacity(raw.len());
    let mut seen = HashSet::with_capacity(raw.len());
    for name in raw {
        let child = name.trim();
        if validate_profile_name(child).is_err() {
            return Err(fail(
                "must name existing configured profiles with letters, digits, hyphen and underscore",
            ));
        }
        if child == profile_name {
            return Err(fail("must not list the profile itself as a child profile"));
        }
        if !config.profiles.contains_key(child) {
            return Err(fail(&format!("unknown child profile {child}")));
        }
        if !seen.insert(child.to_owned()) {
            return Err(fail("contains a duplicate entry"));
        }
        frozen.push(Value::String(child.to_owned()));
    }
    snapshot["child_profiles"] = Value::Array(frozen);
    Ok(snapshot)
}
/// Capabilities of a profile's `harness` field; a missing or unknown harness has none.
fn profile_capabilities(profile: &Value) -> ProfileCapabilities {
    ProfileCapabilities::of(profile["harness"].as_str().unwrap_or_default())
}

/// Freeze the harness-native subagent switch for this profile: `allow` is an
/// explicit opt-in, while `deny` asks the harness plugin to disable its
/// native subagent surface for the session. When omitted, use the
/// harness-specific capability default. The frozen value is reported in the
/// snapshot so effective settings stay truthful. Adapters without a native
/// denial mechanism continue to refuse an explicit `deny` before native start.
fn freeze_native_subagents(
    profile_name: &str,
    entry: &ProfileEntry,
    table_offset: usize,
    source: &str,
    mut snapshot: Value,
) -> core::Result<Value> {
    let harness = snapshot
        .get("harness")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let requested = entry
        .native_subagents
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let effective = match requested {
        Some(value) => {
            if !matches!(value, "allow" | "deny") {
                return Err(profile_field_error(
                    source,
                    table_offset,
                    profile_name,
                    "native_subagents",
                    "must be allow or deny",
                    ErrorCode::ProfileError,
                ));
            }
            value.to_owned()
        }
        None => native_subagents_default(&harness)
            .ok_or_else(|| {
                profile_field_error(
                    source,
                    table_offset,
                    profile_name,
                    "native_subagents",
                    "has no default mapping for this harness",
                    ErrorCode::Unsupported,
                )
            })?
            .to_owned(),
    };
    snapshot["native_subagents"] = Value::String(effective);
    Ok(snapshot)
}
fn read_config(data_root: &Path) -> core::Result<Option<(FileConfig, String)>> {
    let Some(source) = read_config_source(data_root)? else {
        return Ok(None);
    };
    let config = parse_config(&source)?;
    Ok(Some((config, source)))
}

fn parse_config(source: &str) -> core::Result<FileConfig> {
    let document =
        toml::de::DeTable::parse(source).map_err(|error| map_toml_error(source, error))?;
    let config = decode_config(source, document)?;
    validate_config_shape(&config)?;
    Ok(config)
}

const CONFIG_VERSION: i64 = 1;

fn check_config_version(document: &toml::de::DeTable<'_>) -> core::Result<()> {
    let Some((_, value)) = document
        .iter()
        .find(|(key, _)| key.get_ref().as_ref() == "config_version")
    else {
        return Ok(());
    };
    let version =
        i64::deserialize(toml::de::ValueDeserializer::from(value.clone())).map_err(|_| {
            core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: config_version must be a positive integer",
            )
        })?;
    if version == CONFIG_VERSION {
        return Ok(());
    }
    Err(core::Error::new(
        ErrorCode::Unsupported,
        format!(
            "config.toml: unsupported config_version {version}. This release supports {CONFIG_VERSION}. Use a release that supports this config or restore its matching config.toml backup."
        ),
    ))
}

fn decode_config(
    source: &str,
    document: toml::Spanned<toml::de::DeTable<'_>>,
) -> core::Result<FileConfig> {
    check_config_version(document.get_ref())?;
    let mut ignored = Vec::new();
    let mut config: FileConfig =
        serde_ignored::deserialize(toml::de::Deserializer::from(document), |path| {
            let path = path.to_string();
            if ignored.len() < 16
                && !matches!(
                    path.split('.').next(),
                    Some("extensions" | "process_profiles")
                )
            {
                ignored.push(path);
            }
        })
        .map_err(|error| map_toml_error(source, error))?;
    config.ignored_fields = ignored;
    Ok(config)
}

fn validate_config_shape(config: &FileConfig) -> core::Result<()> {
    if config.owner_rules.text.len() > eliot_core::api::MAX_OWNER_RULES_BYTES
        || config.owner_rules.text.contains('\0')
    {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "config.toml: owner_rules.text exceeds 64 KiB or contains NUL",
        ));
    }
    config.desktop.validate()?;
    if let Some(cloud) = &config.cloud_mcp {
        cloud.validate_limits()?;
    }
    let mut role_candidates = Vec::with_capacity(config.routing.roles.len() + 1);
    role_candidates.push(("default", &config.routing.default));
    role_candidates.push((HANDOFF_FALLBACK_KEY, &config.routing.handoff_fallback));
    role_candidates.extend(
        config
            .routing
            .roles
            .iter()
            .map(|(role, profiles)| (role.as_str(), profiles)),
    );
    if config.capacity.projects.len() > MAX_PROFILES {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "config.toml: capacity projects exceed 256 entries",
        ));
    }

    for (name, budget) in &config.capacity.projects {
        if budget.manager_min_live.is_some_and(|minimum| {
            budget
                .manager_max_live
                .is_none_or(|maximum| minimum > maximum)
                || minimum > i64::MAX as u64
        }) {
            return Err(core::Error::new(
                ErrorCode::Invalid,
                "manager_min_live requires a manager_max_live at least as large",
            ));
        }
        if name.is_empty() || name.len() > 1024 || name.contains(char::is_control) {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: capacity project name is invalid",
            ));
        }
    }
    for (role, profiles) in role_candidates {
        if role != HANDOFF_FALLBACK_KEY {
            validate_routing_role(role)?;
        }
        if profiles.len() > 64 {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: routing roles allow at most 64 candidates",
            ));
        }
        let mut seen = HashSet::new();
        for profile in profiles {
            validate_profile_name(profile)?;
            if !seen.insert(profile) {
                return Err(core::Error::new(
                    ErrorCode::ProfileError,
                    "config.toml: routing role contains a duplicate candidate profile",
                ));
            }
            if !config.profiles.contains_key(profile) {
                return Err(core::Error::new(
                    ErrorCode::ProfileError,
                    "config.toml: routing candidate names an unknown profile",
                ));
            }
        }
    }
    Ok(())
}

const HANDOFF_FALLBACK_KEY: &str = "handoff_fallback";

pub(crate) fn validate_routing_role(role: &str) -> core::Result<()> {
    if matches!(
        role,
        "on_provider_failure" | "auto_handoff" | HANDOFF_FALLBACK_KEY
    ) || role.is_empty()
        || role.len() > MAX_PROFILE_NAME_LEN
        || !role
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
    {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "config.toml: routing role names must be nonempty letters, digits, hyphen or underscore and cannot be a routing setting",
        ));
    }
    Ok(())
}

/// Raw `config.toml` text within the size bound; `None` when absent.
fn read_config_source(data_root: &Path) -> core::Result<Option<String>> {
    read_definition_source(data_root, "config.toml")
}

fn read_definition_source(data_root: &Path, name: &str) -> core::Result<Option<String>> {
    let file = match std::fs::File::open(data_root.join(name)) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                format!("{name}: cannot read configuration file"),
            ));
        }
    };
    let mut reader = file.take((MAX_CONFIG_BYTES + 1) as u64);
    let mut bytes = Vec::with_capacity(MAX_CONFIG_BYTES + 1);
    reader.read_to_end(&mut bytes).map_err(|_| {
        core::Error::new(
            ErrorCode::ProfileError,
            format!("{name}: cannot read configuration file"),
        )
    })?;
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            format!("{name}: file exceeds the 128 KiB bound"),
        ));
    }
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|_| core::Error::new(ErrorCode::ProfileError, format!("{name}: invalid UTF-8")))
}

pub(crate) fn require_definition_safe(
    definition: &impl Serialize,
    policy: &core::SecretPolicy,
) -> core::Result<()> {
    let value = serde_json::to_value(definition)
        .map_err(|_| core::Error::new(ErrorCode::Invalid, "definition could not be encoded"))?;
    if policy.contains_value(&value) {
        return Err(core::Error::new(
            ErrorCode::SecretInPayload,
            "definition contains a protected value",
        ));
    }
    if serde_json::to_vec(&value).is_ok_and(|bytes| bytes.len() > MAX_CONFIG_BYTES) {
        return Err(core::Error::new(
            ErrorCode::Invalid,
            "definition exceeds the 128 KiB bound",
        ));
    }
    Ok(())
}

pub(crate) fn bootstrap_definitions(
    data_root: &Path,
    store: &mut eliot_store::Store,
    policy: &core::SecretPolicy,
) -> core::Result<()> {
    use core::api::{ExtensionConfig, WorkflowDefinition};
    let extension = boot_definition(store.extension_config(), policy)?;
    let extension_config = if extension
        .as_ref()
        .is_some_and(|accepted| accepted.config_rev == 0)
    {
        let source = read_config_source(data_root)?.unwrap_or_default();
        let source =
            settings::project_source_sections(&source, core::api::EXTENSION_CONFIG_SECTIONS);
        let definition = ExtensionConfig::from_toml(&source)?;
        require_definition_safe(&definition, policy)?;
        validate_extension_environment(data_root, definition.process_profiles.values())?;
        Some(definition)
    } else {
        None
    };
    let accepted_workflow = boot_definition(store.workflow_definition(), policy)?;
    let workflow = if accepted_workflow.is_some_and(|accepted| accepted.workflow_rev == 0) {
        Some(
            read_definition_source(data_root, "workflow.toml")?
                .as_deref()
                .map(WorkflowDefinition::from_toml)
                .transpose()?
                .unwrap_or_default(),
        )
    } else {
        None
    };
    let accepted = boot_definition(store.routes_definition(), policy)?;
    let (routes, seed_retained_routes) = if accepted
        .as_ref()
        .is_some_and(|accepted| accepted.routes_rev == 0)
    {
        let (definition, seed_retained_routes) =
            match read_definition_source(data_root, "routes.toml")? {
                Some(source) => (core::api::RoutesDefinition::from_toml(&source)?, false),
                None => (seed_configured_routes(data_root)?, true),
            };
        (
            Some(eliot_store::SettingsRouteUpdate {
                expected_rev: 0,
                definition,
            }),
            seed_retained_routes,
        )
    } else if let Some(accepted) = accepted {
        (
            boot_definition(
                plan_loaded_profile_routes(data_root, store, accepted),
                policy,
            )?
            .flatten(),
            false,
        )
    } else {
        (None, false)
    };
    if let Some(workflow) = &workflow {
        require_definition_safe(workflow, policy)?;
    }
    if let Some(routes) = &routes {
        require_definition_safe(&routes.definition, policy)?;
    }
    store.bootstrap_definitions(
        workflow.as_ref(),
        routes,
        seed_retained_routes,
        extension_config.as_ref(),
    )?;
    if let Some(accepted) = boot_definition(store.extension_config(), policy)?
        && let Err(error) = settings::export_extension_config(data_root, &accepted.definition)
    {
        crate::logging::record(policy, "config.extension_export_failed", &[], Some(&error));
    }
    Ok(())
}

fn boot_definition<T>(
    result: core::Result<T>,
    policy: &core::SecretPolicy,
) -> core::Result<Option<T>> {
    match result {
        Err(error) if eliot_store::is_definition_decode_failure(&error) => {
            crate::logging::record(
                policy,
                "config.accepted_definition_unavailable",
                &[],
                Some(&error),
            );
            Ok(None)
        }
        result => result.map(Some),
    }
}

pub(crate) fn validate_extension_environment<'a>(
    data_root: &Path,
    profiles: impl IntoIterator<Item = &'a core::api::ProcessProfile>,
) -> core::Result<()> {
    let mut names = profiles
        .into_iter()
        .flat_map(|profile| &profile.pass_env)
        .peekable();
    if names.peek().is_none() {
        return Ok(());
    }
    let mut credential_names = Vec::new();
    if let Some((config, _)) = read_config(data_root)? {
        credential_names = configured_route_credential_env_names(&config.proxies);
        credential_names.extend(config.profiles.values().filter_map(|entry| {
            entry.get_ref().local_provider.as_ref()?["api_key_env"]
                .as_str()
                .map(str::trim)
                .map(str::to_owned)
        }));
    }
    if names.any(|name| protected_extension_env_name(name, &credential_names)) {
        return Err(core::Error::new(
            ErrorCode::NotAllowed,
            "extension environment includes a protected name",
        ));
    }
    Ok(())
}

fn protected_extension_env_name(name: &str, credential_names: &[String]) -> bool {
    let uppercase = name.to_ascii_uppercase();
    uppercase.starts_with("ELIOT_")
        || uppercase.starts_with("GIT_")
        || native_store_selector(name).is_some()
        || credential_names
            .iter()
            .any(|credential| env_name_matches(name, credential))
        || uppercase.split('_').any(|part| {
            matches!(
                part,
                "ROLE" | "TOKEN" | "CREDENTIAL" | "CREDENTIALS" | "PASSWORD" | "SECRET" | "AUTH"
            )
        })
        || [
            "_API_KEY",
            "_ACCESS_KEY",
            "_PRIVATE_KEY",
            "_BASE_URL",
            "_ENDPOINT",
            "_ROUTE",
            "_ACCOUNT",
        ]
        .iter()
        .any(|suffix| uppercase.ends_with(suffix))
}

fn plan_loaded_profile_routes(
    data_root: &Path,
    store: &mut eliot_store::Store,
    accepted: core::api::RoutesGetResponse,
) -> core::Result<Option<eliot_store::SettingsRouteUpdate>> {
    let Some((config, source)) = read_config(data_root)? else {
        return Ok(None);
    };
    let plan = |accepted: core::api::RoutesGetResponse| {
        let mut definition = accepted.definition?;
        let before = definition.route.len();
        seed_configured_profiles(&mut definition, &config);
        (definition.route.len() > before).then_some(eliot_store::SettingsRouteUpdate {
            expected_rev: accepted.routes_rev,
            definition,
        })
    };
    let Some(update) = plan(accepted) else {
        return Ok(None);
    };
    // A crash-left settings save may be waiting to publish against this head.
    // Settle it against the file we loaded before accepting a new revision.
    store.reconcile_settings_history(Some(&profiles_edit::revision_of(&source)))?;
    let current = store.routes_definition()?;
    Ok(if current.routes_rev == update.expected_rev {
        Some(update)
    } else {
        plan(current)
    })
}

fn seed_configured_profiles(routes: &mut core::api::RoutesDefinition, config: &FileConfig) {
    let mut profiles: Vec<_> = config.profiles.iter().collect();
    profiles.sort_unstable_by_key(|(name, _)| name.as_str());
    for (name, entry) in profiles {
        seed_configured_profile(routes, config, name, entry.get_ref());
    }
}

fn seed_configured_routes(data_root: &Path) -> core::Result<core::api::RoutesDefinition> {
    let mut routes = core::api::RoutesDefinition::default();
    if let Some(source) = read_config_source(data_root)? {
        let config = parse_config(&settings::project_source_sections(
            &source,
            &["profiles", "accounts"],
        ))?;
        seed_configured_profiles(&mut routes, &config);
    }
    // Existing Owner ad-hoc entry points use these profile identities.
    // Native discovery still runs through ordinary launch preparation.
    for &harness in core::api::SUPPORTED_HARNESSES {
        let profile = crate::adhoc::adhoc_profile_name(harness);
        routes.seed_profile_route(&profile, harness, None, None, None);
    }
    Ok(routes)
}

fn seed_configured_profile(
    routes: &mut core::api::RoutesDefinition,
    config: &FileConfig,
    name: &str,
    profile: &ProfileEntry,
) {
    let harness = profile.harness.trim();
    if !core::api::is_supported_harness(harness) || validate_profile_name(name).is_err() {
        return;
    }
    let account = profile.account.as_deref();
    let max_live = match account {
        Some(account) => config
            .accounts
            .get(account)
            .and_then(|entry| entry.get_ref().legacy_max_live),
        None => profile.legacy_max_live,
    };
    let model = profile
        .model
        .as_deref()
        .map(str::trim)
        .filter(|model| !model.is_empty());
    routes.seed_profile_route(name, harness, model, account, max_live);
    for model in profile
        .launch_models
        .iter()
        .filter(|model| !model.is_empty())
    {
        routes.seed_profile_route(name, harness, Some(model), account, max_live);
    }
}

pub(crate) fn load_routing_config(data_root: &Path) -> core::Result<RoutingConfig> {
    Ok(read_config(data_root)?
        .map(|(config, _)| config.routing)
        .unwrap_or_default())
}

pub(crate) fn missing_profile_commands(data_root: &Path) -> Vec<(String, String, String)> {
    let Ok(Some(source)) = read_config_source(data_root) else {
        return Vec::new();
    };
    let Ok(document) = toml::from_str::<toml::Value>(&source) else {
        return Vec::new();
    };
    let Some(profiles) = document.get("profiles").and_then(toml::Value::as_table) else {
        return Vec::new();
    };

    let mut missing = profiles
        .iter()
        .filter_map(|(name, entry)| {
            if name.trim().is_empty()
                || name.len() > MAX_PROFILE_NAME_LEN
                || name.chars().any(char::is_control)
            {
                return None;
            }
            let profile = entry.as_table()?;
            let harness = profile.get("harness")?.as_str()?.trim();
            if !core::api::is_supported_harness(harness) {
                return None;
            }
            let cmd = profile.get("cmd")?.as_str()?.trim();
            if cmd.is_empty()
                || cmd.len() > 4096
                || cmd.chars().any(char::is_control)
                || (ProfileCapabilities::of(harness).latest_cmd
                    && cmd.eq_ignore_ascii_case("latest"))
                || crate::adhoc::profile_command_exists(cmd)
            {
                return None;
            }
            Some((name.clone(), harness.to_owned(), cmd.to_owned()))
        })
        .collect::<Vec<_>>();
    missing.sort_by(|left, right| left.0.cmp(&right.0));
    missing
}

pub(crate) fn load_daemon_config(data_root: &Path) -> core::Result<DaemonConfig> {
    let Some((config, _)) = read_config(data_root)? else {
        return Ok(DaemonConfig::default());
    };
    static LAST_IGNORED_FIELDS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    let mut last = LAST_IGNORED_FIELDS
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    if *last != config.ignored_fields {
        for field in &config.ignored_fields {
            let diagnostic: String = field
                .chars()
                .filter(|ch| !ch.is_control())
                .take(128)
                .collect();
            crate::logging::record(
                &core::SecretPolicy::default(),
                "config.unknown_field_ignored",
                &[("config_field", &diagnostic)],
                None,
            );
        }
        *last = config.ignored_fields;
    }
    let daemon = config.daemon.validate()?;
    if daemon.legacy_growth_ratio
        || daemon.legacy_growth_file_size
        || daemon.attention.legacy_session_growth
        || config
            .profiles
            .values()
            .any(|profile| profile.get_ref().legacy_context_ceiling)
    {
        static NOTICE: std::sync::Once = std::sync::Once::new();
        NOTICE.call_once(|| {
            crate::logging::record(
                &core::SecretPolicy::default(),
                "config.retired_session_growth_settings_ignored",
                &[],
                None,
            );
        });
    }
    // settings.save rejects retired capacity fields on write; the file
    // parser keeps accepting them so old configs still boot. Report them
    // once instead of dropping them silently.
    let retired_capacity = config.profiles.values().any(|profile| {
        let entry = profile.get_ref();
        entry.legacy_quota_reserve.is_some() || entry.legacy_quota_unknown.is_some()
    }) || config.accounts.values().any(|account| {
        let entry = account.get_ref();
        entry.legacy_quota_reserve.is_some() || entry.legacy_quota_unknown.is_some()
    });
    if retired_capacity {
        static NOTICE: std::sync::Once = std::sync::Once::new();
        NOTICE.call_once(|| {
            crate::logging::record(
                &core::SecretPolicy::default(),
                "config.retired_capacity_settings_ignored",
                &[],
                None,
            );
        });
    }
    Ok(daemon)
}

/// Current Owner capacity policy for admission and overview readback.
pub(crate) fn load_scope_limits(data_root: &Path) -> core::Result<core::api::ScopeLimits> {
    let Some((config, _)) = read_config(data_root)? else {
        return Ok(core::api::ScopeLimits::default());
    };
    Ok(core::api::ScopeLimits {
        global: config.capacity.global_max_live,
        projects: config
            .capacity
            .projects
            .into_iter()
            .map(|(project, limits)| {
                (
                    project,
                    core::api::ProjectScopeLimits {
                        project: limits.max_live,
                        manager_assignment: limits.manager_max_live,
                        manager_min_live: limits.manager_min_live,
                        manager_priority_max: limits.manager_priority_max,
                    },
                )
            })
            .collect(),
    })
}

pub(crate) fn load_cloud_mcp_config(
    data_root: &Path,
) -> core::Result<Option<crate::cloud_mcp::CloudMcpConfig>> {
    let Some((config, _)) = read_config(data_root)? else {
        return Ok(None);
    };
    let Some(settings) = config.cloud_mcp.filter(|settings| settings.enabled) else {
        return Ok(None);
    };
    settings.supervisor_config().map(Some)
}

fn enabled_cloud_mcp(data_root: &Path) -> core::Result<Option<CloudMcpSettings>> {
    Ok(read_config(data_root)?
        .and_then(|(config, _)| config.cloud_mcp)
        .filter(|settings| settings.enabled))
}

/// Load the single application binding used by the supervised HTTP origin.
pub fn load_cloud_origin_config(data_root: &Path) -> core::Result<CloudOriginConfig> {
    let settings = enabled_cloud_mcp(data_root)?.ok_or_else(|| {
        core::Error::new(
            ErrorCode::ProfileError,
            "HTTP MCP requires enabled cloud_mcp Access authentication",
        )
    })?;
    let issuer = settings.issuer();
    Ok(CloudOriginConfig {
        hostname: settings.hostname,
        issuer,
        audience: settings.access_audience_tag,
        jwks_cache_max_s: settings.jwks_cache_max_s,
        jwks_refresh_min_s: settings.jwks_refresh_min_s,
        body_limit_kib: settings.body_limit_kib,
        request_per_min: settings.request_per_min,
        request_burst: settings.request_burst,
        session_limit: settings.session_limit,
    })
}

pub(crate) fn active_cloud_access_grant(
    data_root: &Path,
    identity: &core::RemoteIdentity,
) -> core::Result<core::RemoteAccessGrant> {
    let denied = |reason| core::Error::new(ErrorCode::NotAllowed, reason);
    let settings = enabled_cloud_mcp(data_root)?.ok_or_else(|| denied("remote MCP is disabled"))?;
    if settings.access_audience_tag != identity.audience {
        return Err(denied(
            "remote Access audience differs from the configured audience",
        ));
    }
    let grant = settings
        .grants
        .into_iter()
        .find(|grant| grant.issuer == identity.issuer && grant.subject == identity.subject)
        .ok_or_else(|| denied("remote access Grant is missing or revoked"))?;
    if grant.expires_utc_ms <= crate::common::now_ms() {
        return Err(denied("remote access Grant expired"));
    }
    if grant.methods.is_empty() {
        return Err(denied("remote access Grant permits no methods"));
    }
    Ok(grant.into())
}

/// Reject an origin request from a verified identity without a current Grant.
pub fn check_cloud_access_grant(
    data_root: &Path,
    identity: &core::RemoteIdentity,
) -> core::Result<()> {
    active_cloud_access_grant(data_root, identity).map(|_| ())
}

/// Read configured project-assignment identities for the existing transfer path.
pub(crate) fn load_remote_manager_grants(
    data_root: &Path,
) -> core::Result<Vec<core::RemoteManagerGrant>> {
    let Some((config, _)) = read_config(data_root)? else {
        return Ok(Vec::new());
    };
    let Some(settings) = config.cloud_mcp else {
        return Ok(Vec::new());
    };
    parse_remote_manager_grants(settings)
}

impl CloudMcpSettings {
    fn issuer(&self) -> String {
        format!("https://{}.cloudflareaccess.com", self.access_team_name)
    }

    fn supervisor_config(&self) -> core::Result<crate::cloud_mcp::CloudMcpConfig> {
        let http_mcp_executable = std::env::current_exe().map_err(|_| {
            core::Error::new(
                ErrorCode::PlatformIo,
                "cannot locate the daemon executable for cloud MCP",
            )
        })?;
        let config = crate::cloud_mcp::CloudMcpConfig {
            http_mcp_executable,
            cloudflared_executable: self.cloudflared_executable.clone(),
            tunnel_id: self.tunnel_id.clone(),
            credentials_file: self.credentials_file.clone(),
            hostname: self.hostname.clone(),
            access_team_name: self.access_team_name.clone(),
            access_audience_tag: self.access_audience_tag.clone(),
            origin_port: self.origin_port,
        };
        crate::cloud_mcp::validate_config(&config)?;
        Ok(config)
    }

    fn validate_limits(&self) -> core::Result<()> {
        if !(1..=86_400).contains(&self.jwks_cache_max_s)
            || !(1..=self.jwks_cache_max_s.min(3_600)).contains(&self.jwks_refresh_min_s)
            || !(1..=4_096).contains(&self.body_limit_kib)
            || self.request_per_min == 0
            || self.request_burst == 0
            || !(1..=2_048).contains(&self.session_limit)
            || !(1..=1_024).contains(&self.grant_project_limit)
            || !(1..=1_024).contains(&self.grant_method_limit)
            || self.grants.len() > 128
        {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "cloud_mcp limits are invalid",
            ));
        }
        let issuer = self.issuer();
        let mut subjects = std::collections::HashSet::new();
        for grant in &self.grants {
            if grant.issuer != issuer
                || grant.subject.trim().is_empty()
                || grant.subject.len() > 512
                || grant.subject.chars().any(char::is_control)
                || !subjects.insert(&grant.subject)
                || grant.rev == 0
                || !valid_grant_ids(&grant.projects, self.grant_project_limit, 256)
                || !valid_grant_ids(&grant.methods, self.grant_method_limit, 128)
            {
                return Err(core::Error::new(
                    ErrorCode::ProfileError,
                    "cloud_mcp contains an invalid or duplicate Access Grant",
                ));
            }
        }
        Ok(())
    }
}

fn valid_grant_ids(ids: &[String], limit: usize, max_bytes: usize) -> bool {
    let mut unique = std::collections::HashSet::new();
    ids.len() <= limit
        && ids.iter().all(|id| {
            !id.trim().is_empty()
                && id.len() <= max_bytes
                && unique.insert(id)
                && !id.chars().any(char::is_control)
        })
}

fn parse_remote_manager_grants(
    settings: CloudMcpSettings,
) -> core::Result<Vec<core::RemoteManagerGrant>> {
    let valid = |value: &str, max: usize| {
        !value.is_empty()
            && value.len() <= max
            && value.trim() == value
            && value.is_ascii()
            && value.bytes().all(|byte| byte.is_ascii_graphic())
    };
    let valid_id = |value: &str| {
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    };
    let mut audiences = std::collections::HashSet::new();
    for (instance, grant) in &settings.manager_grants {
        if !valid_id(instance)
            || !valid_id(&grant.project)
            || !valid(&grant.subject, 512)
            || !valid(&grant.audience, 256)
            || grant.revision <= 0
            || grant.audience == settings.access_audience_tag
            || !audiences.insert(grant.audience.clone())
        {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "config.toml: cloud_mcp.manager_grants contains an invalid or duplicate grant",
            ));
        }
    }
    Ok(settings
        .manager_grants
        .into_iter()
        .map(|(instance, grant)| core::RemoteManagerGrant {
            instance,
            project: grant.project,
            audience: grant.audience,
            subject: grant.subject,
            revision: grant.revision,
        })
        .collect())
}

pub(crate) fn load_mail_config(data_root: &Path) -> core::Result<MailConfig> {
    let Some((config, _)) = read_config(data_root)? else {
        return Ok(MailConfig::default());
    };
    config.mail.validate()
}

fn snapshot_from_entry(
    name: &str,
    entry: &ProfileEntry,
    table_offset: usize,
    source: &str,
) -> core::Result<Value> {
    let site = ProfileSite {
        name,
        source,
        offset: table_offset,
    };
    let harness = entry.harness.trim();
    if !core::api::is_supported_harness(harness) {
        return Err(site.error("harness", "unsupported harness", ErrorCode::Unsupported));
    }
    reject_unmapped(
        site,
        &[
            (
                "local_provider",
                ProfileCapabilities::of(harness).local_provider.is_none()
                    && entry.local_provider.is_some(),
                "local providers have no mapping on this harness",
            ),
            (
                "project_doc_max_bytes",
                !ProfileCapabilities::of(harness).project_doc_max_bytes
                    && entry.project_doc_max_bytes.is_some(),
                "project_doc_max_bytes has no mapping on this harness",
            ),
            (
                "cyber_access_program",
                !ProfileCapabilities::of(harness).cyber_access_program
                    && entry.cyber_access_program.is_some(),
                "cyber access programs have no mapping on this harness",
            ),
        ],
    )?;
    let mapping = ProfileCapabilities::of(harness)
        .named_profile
        .ok_or_else(|| site.error("harness", "unsupported harness", ErrorCode::Unsupported))?;
    let native_refusal = |error: core::api::native_profile::NativeProfileRefusal| {
        site.error(error.field, &error.reason, error.code)
    };
    let model = entry.model.as_deref();
    if let Some(model) = model {
        validate_model(name, model, source, table_offset)?;
        if let Some(validate_native_model) = mapping.model {
            validate_native_model(model).map_err(native_refusal)?;
        }
    }
    let effort = match mapping.effort {
        ProfileEffort::Choices { allowed, refusal } => {
            eliot_plugin::capabilities::validated_native_choice(
                "effort",
                entry
                    .effort
                    .as_deref()
                    .filter(|value| !value.trim().is_empty()),
                allowed,
                refusal,
                ErrorCode::ProfileError,
            )
            .map_err(native_refusal)?
        }
        ProfileEffort::Adapter => None,
        ProfileEffort::Freeform => validated_effort(site, entry.effort.as_deref())?,
    };
    let native = NativeProfileInput {
        model,
        effort: entry.effort.as_deref(),
        approval: entry.approval.as_deref(),
        collaboration_mode: entry.collaboration_mode.as_deref(),
        permissions: entry.permissions.as_deref(),
        approval_policy: entry.approval_policy.as_deref(),
        project_doc_max_bytes: entry.project_doc_max_bytes,
        auth_integration: entry.auth_integration.as_deref(),
        mode: entry.mode.as_deref(),
        dangerously_skip_permissions: entry.dangerously_skip_permissions,
        local_provider: entry.local_provider.as_ref(),
    };
    let mut snapshot = profile_snapshot(harness, model, effort);
    (mapping.fields)(&native, &mut snapshot).map_err(native_refusal)?;
    if let Some(program) = entry.cyber_access_program {
        snapshot.insert(
            "cyber_access_program".to_owned(),
            serde_json::to_value(program).map_err(|_| {
                site.error(
                    "cyber_access_program",
                    "could not encode selected cyber access program",
                    ErrorCode::ProfileError,
                )
            })?,
        );
    }
    if !entry.process_requirements.is_empty() {
        snapshot.insert(
            "process_requirements".to_owned(),
            json!(entry.process_requirements),
        );
    }
    let tail = validate_profile_tail(name, entry, table_offset, source)?;
    if let Some(freeze_native_route) = mapping.route {
        freeze_native_route(&native, &tail.pass_env, &mut snapshot).map_err(native_refusal)?;
    }
    validate_launch_models(site, &entry.launch_models, &native, harness, mapping.model)?;
    if model.is_some() {
        snapshot.insert("model_source".to_owned(), json!("profile"));
    }
    if !entry.launch_models.is_empty() {
        snapshot.insert("launch_models".to_owned(), json!(entry.launch_models));
    }
    let control = || validated_control(name, entry.control.as_deref(), source, table_offset);
    let early_control = mapping.control_before_mcp.then(control).transpose()?;
    freeze_mcp_policy(
        &mut snapshot,
        site,
        entry,
        mapping.name,
        mapping.mcp_minimal,
        mapping.mcp_allow,
    )?;
    let control = early_control.map_or_else(control, Ok)?;
    snapshot.insert("control".to_owned(), json!(control));
    insert_profile_tail(&mut snapshot, tail, &entry.setup)?;
    Ok(Value::Object(snapshot))
}

fn validate_launch_models(
    site: ProfileSite<'_>,
    models: &[String],
    profile: &NativeProfileInput<'_>,
    harness: &str,
    validate_native: Option<fn(&str) -> core::api::native_profile::NativeProfileResult<()>>,
) -> core::Result<()> {
    use core::api::harness::LaunchModelScope;
    if models.is_empty() {
        return Ok(());
    }
    let invalid = |reason: &str| site.error("launch_models", reason, ErrorCode::ProfileError);
    let scope = ProfileCapabilities::of(harness).launch_model_scope;
    if matches!(scope, LaunchModelScope::Unsupported) {
        return Err(invalid(
            "this harness does not support per-launch model selection",
        ));
    }
    if profile.model.is_none() || models.len() > 32 {
        return Err(invalid(
            "requires a saved model and allows at most 32 exact model IDs",
        ));
    }
    let mut distinct = HashSet::new();
    for model in models {
        if !valid_model_selector(model) || !distinct.insert(model) {
            return Err(invalid("must contain distinct, nonempty model IDs"));
        }
        if let Some(validate) = validate_native {
            validate(model).map_err(|error| invalid(&error.reason))?;
        }
        if let LaunchModelScope::Check(stays_on_route) = scope
            && !stays_on_route(profile, model).map_err(|error| invalid(&error.message))?
        {
            return Err(invalid("every model must use the saved provider route"));
        }
    }
    Ok(())
}

/// Shared profile fields validated after the harness-specific fields.
struct ProfileTail {
    pass_env: Vec<String>,
    cmd: Option<String>,
    scratch: Vec<String>,
    pass_agent_identity_to_shell: bool,
}

fn validate_profile_tail(
    name: &str,
    entry: &ProfileEntry,
    table_offset: usize,
    source: &str,
) -> core::Result<ProfileTail> {
    let pass_env = match entry.pass_env.as_deref() {
        Some(names) => validate_pass_env(name, names, source, table_offset)?,
        None => Vec::new(),
    };
    let harness = entry.harness.trim();
    let cmd = match entry.cmd.as_deref() {
        Some(cmd)
            if ProfileCapabilities::of(harness).latest_cmd
                && cmd.trim().eq_ignore_ascii_case("latest") =>
        {
            Some("latest".to_owned())
        }
        Some(cmd) => {
            let cmd = validate_executable_name(cmd)
                .map_err(|class| {
                    profile_field_error(
                        source,
                        table_offset,
                        name,
                        "cmd",
                        class,
                        ErrorCode::ProfileError,
                    )
                })?
                .to_owned();
            let cmd = if ProfileCapabilities::of(harness).script_wrapper_cmd {
                cmd
            } else {
                reject_script_wrapper(name, cmd, source, table_offset)?
            };
            if let Some(refusal) = ProfileCapabilities::of(harness).command_refusal
                && let Some(message) = refusal(&cmd)
            {
                return Err(profile_field_error(
                    source,
                    table_offset,
                    name,
                    "cmd",
                    message,
                    ErrorCode::ProfileError,
                ));
            }
            Some(cmd)
        }
        // Named profiles follow the installed native executable at launch.
        // An explicit `cmd` remains a user pin; when omitted, daemon discovery
        // freezes the selected native path and version into that launch's
        // snapshot without changing config.toml.
        None => None,
    };
    crate::setup::validate_entries(&entry.setup).map_err(|error| {
        profile_field_error(
            source,
            table_offset,
            name,
            "setup",
            &error.message,
            ErrorCode::ProfileError,
        )
    })?;
    let scratch = normalize_scratch(&entry.scratch).map_err(|error| {
        profile_field_error(
            source,
            table_offset,
            name,
            "scratch",
            &error.message,
            ErrorCode::ProfileError,
        )
    })?;
    Ok(ProfileTail {
        pass_env,
        cmd,
        scratch,
        pass_agent_identity_to_shell: entry.pass_agent_identity_to_shell.unwrap_or(true),
    })
}

/// Fold the validated cmd (when supplied), pass_env, scratch and setup (when
/// non-empty) into the harness snapshot.
fn insert_profile_tail(
    snapshot: &mut serde_json::Map<String, Value>,
    tail: ProfileTail,
    setup: &[crate::setup::SetupEntry],
) -> core::Result<()> {
    if let Some(cmd) = tail.cmd {
        snapshot.insert("cmd".to_owned(), Value::String(cmd));
    }
    snapshot.insert(
        "pass_env".to_owned(),
        Value::Array(tail.pass_env.into_iter().map(Value::String).collect()),
    );
    snapshot.insert("scratch".to_owned(), json!(tail.scratch));
    if !tail.pass_agent_identity_to_shell {
        snapshot.insert(
            "pass_agent_identity_to_shell".to_owned(),
            Value::Bool(false),
        );
    }
    if !setup.is_empty() {
        snapshot.insert(
            "setup".to_owned(),
            serde_json::to_value(setup).map_err(|_| {
                core::Error::new(ErrorCode::ProfileError, "setup could not be encoded")
            })?,
        );
    }
    Ok(())
}

/// Names of configured OpenCode profiles backed by the daemon config file.
/// Used by the `models.catalog` aggregate to merge profile-scoped provider
/// previews independently of the ad-hoc read.
pub(crate) fn profile_names_for_harness(data_root: &Path, harness: &str) -> Vec<String> {
    matching_profile_names(data_root, |entry| entry.harness.trim() == harness)
}

pub(crate) fn profiles_with_cyber_access_program(data_root: &Path) -> Vec<String> {
    matching_profile_names(data_root, |entry| entry.cyber_access_program.is_some())
}

fn matching_profile_names(
    data_root: &Path,
    matches: impl Fn(&ProfileEntry) -> bool,
) -> Vec<String> {
    let source = match read_config_source(data_root) {
        Ok(Some(source)) => source,
        _ => return Vec::new(),
    };
    let parsed = parse_config(&source).ok();
    let Some(config) = parsed else {
        return Vec::new();
    };
    let mut names: Vec<String> = config
        .profiles
        .iter()
        .filter(|(_, entry)| matches(entry.get_ref()))
        .map(|(name, _)| name.clone())
        .collect();
    names.sort();
    names
}

fn bind_route_and_capacity(
    profile_name: &str,
    entry: &ProfileEntry,
    config: &FileConfig,
    table_offset: usize,
    source: &str,
    mut snapshot: Value,
) -> core::Result<Value> {
    let fail = |field: &str, message: &str| {
        profile_field_error(
            source,
            table_offset,
            profile_name,
            field,
            message,
            ErrorCode::ProfileError,
        )
    };
    let mut scopes = vec![core::CapacityScope {
        scope: format!("profile:{profile_name}"),
        max_live: None,
    }];

    if let Some(account_name) = entry.account.as_deref() {
        validate_profile_name(account_name)
            .map_err(|_| fail("account", "invalid account reference"))?;
        snapshot["account"] = json!(account_name);
    }

    if let Some(proxy_name) = entry.proxy.as_deref() {
        let harness = entry.harness.trim();
        let caps = core::api::HarnessCapabilities::of(harness);
        let route = caps.native_route;
        if !matches!(route, NativeRoute::ResponsesProxy { .. }) {
            return Err(fail(
                "proxy",
                "this harness does not support adopted Responses proxies",
            ));
        }
        validate_profile_name(proxy_name).map_err(|_| fail("proxy", "invalid proxy reference"))?;
        if route.reserves_proxy_provider(proxy_name) {
            let provider = caps
                .profile
                .named_profile
                .map_or(harness, |profile| profile.name);
            return Err(fail(
                "proxy",
                &format!("proxy name collides with a builtin {provider} provider"),
            ));
        }
        let proxy = config
            .proxies
            .get(proxy_name)
            .ok_or_else(|| fail("proxy", "named adopted proxy was not found"))?
            .get_ref();

        // Reasoning effort is optional on a routed Codex profile: an omitted
        // effort leaves the snapshot without an `effort` key, and the native
        // plugin omits the wire field to preserve the provider/native
        // default. No effort value is fabricated here.
        let client_key_env_name = proxy
            .api_key_env
            .as_deref()
            .map(|raw_name| {
                let names =
                    validate_pass_env(profile_name, &[raw_name.to_owned()], source, table_offset)?;
                let name = names
                    .into_iter()
                    .next()
                    .ok_or_else(|| fail("proxy", "invalid client key environment name"))?;
                if private_route_selector(&name) {
                    return Err(fail(
                        "proxy",
                        "client key cannot use a native store selector",
                    ));
                }
                let allowed = snapshot["pass_env"].as_array().is_some_and(|values| {
                    values.iter().filter_map(Value::as_str).any(|allowed| {
                        if cfg!(windows) {
                            allowed.eq_ignore_ascii_case(&name)
                        } else {
                            allowed == name.as_str()
                        }
                    })
                });
                if !allowed {
                    return Err(fail(
                        "proxy",
                        "api_key_env must be explicitly allowed by profile pass_env",
                    ));
                }
                Ok(name)
            })
            .transpose()?;

        let route = core::RouteBinding {
            name: proxy_name.to_owned(),
            endpoint: proxy.attach.clone(),
            readiness_path: proxy.health.clone(),
            provider_base_url: proxy.base_url_for.provider_url.clone(),
            client_key_env_name,
        };
        route
            .validate()
            .map_err(|_| fail("proxy", "invalid adopted route binding"))?;

        scopes.push(core::CapacityScope {
            scope: format!("proxy:{proxy_name}"),
            max_live: proxy.max_live,
        });
        snapshot["proxy"] = json!(proxy_name);
        snapshot["route_binding"] = serde_json::to_value(route)
            .map_err(|_| fail("proxy", "adopted route binding could not be encoded"))?;
    }

    for scope in &scopes {
        scope
            .validate()
            .map_err(|_| fail("max_live", "invalid capacity scope"))?;
    }
    snapshot["capacity_scopes"] = serde_json::to_value(scopes)
        .map_err(|_| fail("max_live", "capacity scopes could not be encoded"))?;
    Ok(snapshot)
}

fn default_scratch() -> Vec<String> {
    vec!["target/".to_owned(), "node_modules/".to_owned()]
}

fn normalize_scratch(paths: &[String]) -> core::Result<Vec<String>> {
    if paths.len() > 64 {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "scratch exceeds 64 directories",
        ));
    }
    let mut normalized = Vec::new();
    let mut seen = HashSet::new();
    for path in paths {
        let portable = path.replace('\\', "/");
        if portable.is_empty()
            || portable.len() > 4096
            || portable.starts_with('/')
            || portable.contains(':')
            || portable.chars().any(char::is_control)
        {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "scratch entries must be bounded relative directories",
            ));
        }
        let parts: Vec<_> = portable
            .split('/')
            .filter(|part| !part.is_empty())
            .collect();
        if parts.is_empty() || parts.iter().any(|part| matches!(*part, "." | "..")) {
            return Err(core::Error::new(
                ErrorCode::ProfileError,
                "scratch entries cannot name the root or contain dot traversal",
            ));
        }
        let directory = format!("{}/", parts.join("/"));
        #[cfg(windows)]
        let key = directory.to_ascii_lowercase();
        #[cfg(not(windows))]
        let key = directory.clone();
        if seen.insert(key) {
            normalized.push(directory);
        }
    }
    Ok(normalized)
}

fn validate_profile_name(name: &str) -> core::Result<()> {
    if name.is_empty() || name.len() > MAX_PROFILE_NAME_LEN {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "profile name must be 1-128 characters",
        ));
    }
    let ok = name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if !ok {
        return Err(core::Error::new(
            ErrorCode::ProfileError,
            "profile name may only contain letters, digits, hyphen and underscore",
        ));
    }
    Ok(())
}
fn validate_model(profile: &str, model: &str, source: &str, offset: usize) -> core::Result<()> {
    if !valid_model_selector(model) {
        return Err(profile_field_error(
            source,
            offset,
            profile,
            "model",
            "must be a nonempty single token of at most 256 characters",
            ErrorCode::ProfileError,
        ));
    }
    Ok(())
}

pub(crate) fn valid_model_selector(model: &str) -> bool {
    !model.is_empty()
        && model.len() <= MAX_MODEL_LEN
        && !model.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// Whether a profile names an environment variable owned by Eliot.
pub(crate) fn reserved_eliot_environment_name(name: &str) -> bool {
    name.get(..6)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("ELIOT_"))
}

/// Updater controls are managed outside profiles. In particular, an old
/// pass_env entry must never suppress the installed vendor's updates.
pub(crate) fn managed_native_update_environment_name(name: &str) -> bool {
    profile_environments()
        .flat_map(|profile| profile.managed_update.iter().copied())
        .any(|selector| name.eq_ignore_ascii_case(selector))
}

fn validate_pass_env(
    profile: &str,
    names: &[String],
    source: &str,
    offset: usize,
) -> core::Result<Vec<String>> {
    if names.len() > MAX_PASS_ENV_ENTRIES {
        return Err(profile_field_error(
            source,
            offset,
            profile,
            "pass_env",
            "exceeds 64 entries",
            ErrorCode::ProfileError,
        ));
    }
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(names.len());
    for raw in names {
        let name = raw.trim();
        if !valid_environment_name(name) {
            return Err(profile_field_error(
                source,
                offset,
                profile,
                "pass_env",
                "names must be 1-256 characters",
                ErrorCode::ProfileError,
            ));
        }
        if reserved_eliot_environment_name(name) {
            return Err(profile_field_error(
                source,
                offset,
                profile,
                "pass_env",
                "ELIOT_* names are reserved for Eliot-managed identity and scope",
                ErrorCode::ProfileError,
            ));
        }
        if !managed_native_update_environment_name(name) && seen.insert(name.to_owned()) {
            out.push(name.to_owned());
        }
    }
    Ok(out)
}
/// Frozen command scope of Agents launched from this profile: `self`
/// (default), `tree`, or `project`. Stored on the Agent row at launch.
/// The valid values live only in `AgentControl::parse`.
fn validated_control<'a>(
    profile: &str,
    control: Option<&'a str>,
    source: &str,
    offset: usize,
) -> core::Result<&'a str> {
    let control = control.map(str::trim).unwrap_or("self");
    if core::AgentControl::parse(control).is_err() {
        return Err(profile_field_error(
            source,
            offset,
            profile,
            "control",
            "must be self, tree, or project",
            ErrorCode::ProfileError,
        ));
    }
    Ok(control)
}

/// Validate the worker MCP inheritance policy and freeze it with the profile
/// snapshot. `minimal`/`allow` name whether the harness plugin implements an
/// isolation mechanism for `minimal` and selective
/// inclusion of named native servers (Codex and Antigravity: Claude and OpenCode
/// minimal are the Eliot-only server surface with no allow mapping, so a
/// non-empty allow list would be silently dropped); Muse
/// keep `inherit` only and reject `minimal` as unsupported.
/// A non-empty allow list always requires `minimal`, so an allowed set
/// cannot silently ride on the default.
fn freeze_mcp_policy(
    snapshot: &mut JsonMap<String, Value>,
    site: ProfileSite<'_>,
    entry: &ProfileEntry,
    harness: &str,
    supports_minimal: bool,
    supports_allow: bool,
) -> core::Result<()> {
    // An unset `mcp` takes the default `minimal` only where the harness maps
    // it; Muse has no minimal mapping, so its profiles
    // keep loading as `inherit` instead of failing after the default change.
    let policy = match entry.mcp.as_deref() {
        None if !supports_minimal => core::McpPolicy::Inherit,
        raw => core::McpPolicy::parse(raw)
            .map_err(|error| site.error("mcp", &error.message, ErrorCode::ProfileError))?,
    };
    let allow = core::validate_allow_list(entry.mcp_allow.as_deref().unwrap_or(&[]))
        .map_err(|error| site.error("mcp_allow", &error.message, ErrorCode::ProfileError))?;
    if !allow.is_empty() && policy == core::McpPolicy::Inherit {
        return Err(site.error(
            "mcp_allow",
            "mcp_allow requires mcp = \"minimal\"",
            ErrorCode::ProfileError,
        ));
    }
    if policy == core::McpPolicy::Minimal && !supports_minimal {
        return Err(site.error(
            "mcp",
            &format!("mcp = \"minimal\" has no {harness} mapping"),
            ErrorCode::Unsupported,
        ));
    }
    if !allow.is_empty() && !supports_allow {
        return Err(site.error(
            "mcp_allow",
            &format!("mcp_allow has no {harness} mapping"),
            ErrorCode::Unsupported,
        ));
    }
    snapshot.insert("mcp".to_owned(), Value::String(policy.as_str().to_owned()));
    snapshot.insert(
        "mcp_allow".to_owned(),
        Value::Array(allow.into_iter().map(Value::String).collect()),
    );
    Ok(())
}

/// The Muse and Claude plugins own their native child by handle, so a script
/// wrapper would leave the real host/CLI running on stop; Codex lives in an
/// Agent Job that ends the tree.
fn reject_script_wrapper(
    profile: &str,
    cmd: String,
    source: &str,
    offset: usize,
) -> core::Result<String> {
    let lower = cmd.to_ascii_lowercase();
    if lower.ends_with(".cmd") || lower.ends_with(".bat") || lower.ends_with(".ps1") {
        return Err(profile_field_error(
            source,
            offset,
            profile,
            "cmd",
            "must name one native executable path, not a .cmd/.bat/.ps1 wrapper",
            ErrorCode::ProfileError,
        ));
    }
    Ok(cmd)
}

fn profile_field_error(
    source: &str,
    offset: usize,
    profile: &str,
    field: &str,
    class: &str,
    code: ErrorCode,
) -> core::Error {
    config_error_at(
        source,
        offset,
        &format!("profiles.{profile}.{field}"),
        class,
        code,
    )
}
/// The profile table a field error is reported against.
#[derive(Clone, Copy)]
struct ProfileSite<'a> {
    name: &'a str,
    source: &'a str,
    offset: usize,
}

impl ProfileSite<'_> {
    fn error(self, field: &str, message: &str, code: ErrorCode) -> core::Error {
        profile_field_error(self.source, self.offset, self.name, field, message, code)
    }
}

/// Fails with `unsupported` for the first check whose field is present.
fn reject_unmapped(site: ProfileSite<'_>, checks: &[(&str, bool, &str)]) -> core::Result<()> {
    match checks.iter().find(|(_, present, _)| *present) {
        Some((field, _, message)) => Err(site.error(field, message, ErrorCode::Unsupported)),
        None => Ok(()),
    }
}

/// Trims an optional free-text effort: non-empty, at most `MAX_EFFORT_LEN`
/// bytes and free of control characters.
fn validated_effort<'a>(
    site: ProfileSite<'_>,
    value: Option<&'a str>,
) -> core::Result<Option<&'a str>> {
    let effort = value.map(str::trim);
    if effort.is_some_and(|value| {
        value.is_empty() || value.len() > MAX_EFFORT_LEN || value.chars().any(char::is_control)
    }) {
        return Err(site.error(
            "effort",
            "must be non-empty, at most 128 characters and contain no controls",
            ErrorCode::ProfileError,
        ));
    }
    Ok(effort)
}

fn map_toml_error(source: &str, error: toml::de::Error) -> core::Error {
    let span = error.span();
    let location = source_location(source, span.as_ref().map(|range| range.start));
    if let Some(field) = span
        .as_ref()
        .and_then(|span| decoded_key_at_span(source, span))
    {
        if is_unsupported_field(&field) {
            return core::Error::new(
                ErrorCode::Unsupported,
                format!("{location}: {field}: unsupported configuration field"),
            );
        }
        return core::Error::new(
            ErrorCode::ProfileError,
            format!("{location}: {field}: unknown configuration field"),
        );
    }
    let key = span
        .as_ref()
        .and_then(|range| key_at_offset(source, range.start))
        .unwrap_or("configuration");
    core::Error::new(
        ErrorCode::ProfileError,
        format!("{location}: {key}: invalid TOML syntax or value"),
    )
}
fn decoded_key_at_span(source: &str, span: &std::ops::Range<usize>) -> Option<String> {
    let parsed = toml::de::DeTable::parse(source).ok()?;
    decoded_key_at_span_in_table(parsed.get_ref(), span)
}
fn decoded_key_at_span_in_table(
    table: &toml::de::DeTable<'_>,
    span: &std::ops::Range<usize>,
) -> Option<String> {
    for (key, value) in table.iter() {
        let key_span = key.span();
        if key_span.start == span.start && key_span.end == span.end {
            let decoded = key.get_ref().as_ref();
            return safe_config_key(decoded).then(|| decoded.to_owned());
        }
        if let Some(decoded) = decoded_key_at_span_in_value(value.get_ref(), span) {
            return Some(decoded);
        }
    }
    None
}
fn decoded_key_at_span_in_value(
    value: &toml::de::DeValue<'_>,
    span: &std::ops::Range<usize>,
) -> Option<String> {
    if let Some(table) = value.as_table()
        && let Some(decoded) = decoded_key_at_span_in_table(table, span)
    {
        return Some(decoded);
    }
    if let Some(array) = value.as_array() {
        for item in array.as_ref() {
            if let Some(decoded) = decoded_key_at_span_in_value(item.get_ref(), span) {
                return Some(decoded);
            }
        }
    }
    None
}
fn key_at_offset(source: &str, offset: usize) -> Option<&str> {
    let prefix = source.get(..offset.min(source.len()))?;
    for line in prefix.lines().rev().map(str::trim) {
        if line.starts_with('[') {
            break;
        }
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((raw_key, _)) = line.split_once('=') {
            let key = raw_key
                .trim()
                .trim_matches(|character| character == '\'' || character == '"');
            if safe_config_key(key) {
                return Some(key);
            }
        }
    }
    None
}
fn safe_config_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= MAX_PROFILE_NAME_LEN
        && key
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "_.-".contains(character))
}
fn is_unsupported_field(field: &str) -> bool {
    const FIELDS: &[&str] = &[
        "route",
        "routes",
        "extends",
        "registry",
        "registries",
        "overlay",
        "overlays",
        "project_overlay",
        "project_overlays",
        "secret",
        "secrets",
        "secret_env",
        "secret_values",
        "api_key",
        "api_key_env",
        "token",
        "password",
        "daemon",
        "mail",
        "service",
        "services",
        "plugin",
        "plugins",
        "project",
        "projects",
        "worktree",
        "frozen",
        "rule",
        "automation",
        "inherit_env",
        "workspace_mode",
        "git_identity",
    ];
    FIELDS
        .iter()
        .any(|candidate| field.eq_ignore_ascii_case(candidate))
}
