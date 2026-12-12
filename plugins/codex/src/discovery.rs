//! Probe store selection and verify readers or controlled startup against its pin.
//! This module never creates a controlled thread or publishes lifecycle facts.

use crate::{
    host::{contextual_error, native_scope},
    native::{
        NativeClient, NativeFrame, NativeLaunch, NativeProcess,
        startup_retry::{native_start_failed, state_runtime_init_signature},
        types::{
            NativeClientInfo, NativeDiscoveryConfigReadResponse, NativeDiscoverySourceKind,
            NativeDiscoveryStatus, NativeDiscoveryThread, NativeInitializeCapabilities,
            NativeInitializeParams, NativeInitializeResponse, NativeModelEntry,
            NativeModelListParams, NativeModelListResponse, NativeThreadArchiveParams,
            NativeThreadListParams, NativeThreadListResponse,
        },
    },
    route::CodexRoute,
};
use eliot_core::ErrorCode;
use eliot_core::api::harness::{
    QuotaEvidence, QuotaWindowBounds, QuotaWindowFacts, TieredQuotaWindows,
};
use eliot_core::{
    Error, NativeStoreBinding, Result, SecretPolicy,
    api::{
        DiscoverCoverage, DiscoverCustody, DiscoverPage, DiscoverSubject, MAX_DISCOVER_PAGE_BYTES,
        MAX_DISCOVER_PAGE_ENTRIES,
    },
    canonical_json_sha256,
};
use eliot_plugin::quota::projection::{usage_bound, window_facts};
use eliot_plugin::{
    DiscoverParams, MAX_EVENT_BYTES,
    retry::{StartupAttempt, StartupFailure, StartupFailureFact, start_read_only_native},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, HashSet},
    ffi::OsString,
    path::{Component, Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, timeout_at},
};

const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);
const STARTUP_EXIT_CONFIRMATION: Duration = Duration::from_millis(500);
const MAX_PROFILE_BYTES: usize = 128 * 1024;
const MAX_CURSOR_BYTES: usize = 16 * 1024;
const MAX_NATIVE_CURSOR_BYTES: usize = 8 * 1024;
const MAX_REFERENCE_BYTES: usize = 256;
const MAX_TEXT_BYTES: usize = 4096;
const MAX_DELETE_NOTICES: usize = 512;
const DELETE_TIMEOUT: Duration = Duration::from_secs(60);
const CURSOR_PREFIX: &str = "codex-discover-v2:";
// Codex rust-v0.173.0, codex-rs/state/src/sqlite.rs, STATE_DB_FILENAME.
const STATE_DB: &str = "state_5.sqlite";

const SOURCE_KINDS: [NativeDiscoverySourceKind; 10] = [
    NativeDiscoverySourceKind::Cli,
    NativeDiscoverySourceKind::Vscode,
    NativeDiscoverySourceKind::Exec,
    NativeDiscoverySourceKind::AppServer,
    NativeDiscoverySourceKind::SubAgent,
    NativeDiscoverySourceKind::SubAgentReview,
    NativeDiscoverySourceKind::SubAgentCompact,
    NativeDiscoverySourceKind::SubAgentThreadSpawn,
    NativeDiscoverySourceKind::SubAgentOther,
    NativeDiscoverySourceKind::Unknown,
];

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    version: u8,
    native_scope: String,
    binding: String,
    store_binding: String,
    source_revision: String,
    native_cursor: String,
}

#[derive(Serialize)]
struct StoreSelection {
    configured: Option<String>,
    origin: Option<Value>,
    environment: Option<String>,
    root: PathBuf,
}

pub(crate) struct StoreContext {
    scope: String,
    binding: String,
    home: PathBuf,
    root: PathBuf,
    pin_verified: bool,
}

impl StoreContext {
    pub(crate) fn scope(&self) -> &str {
        &self.scope
    }

    pub(crate) fn binding(&self) -> &str {
        &self.binding
    }

    pub(crate) fn home(&self) -> &Path {
        &self.home
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    fn native_binding(&self, metadata_secrets: &[String]) -> Result<NativeStoreBinding> {
        let binding = NativeStoreBinding {
            home: self.home.to_str().ok_or_else(unverified_store)?.to_owned(),
            root: self.root.to_str().ok_or_else(unverified_store)?.to_owned(),
            native_scope: self.scope.clone(),
        };
        reject_secrets(
            &serde_json::to_value(&binding).map_err(|_| unverified_store())?,
            metadata_secrets,
        )?;
        Ok(binding)
    }
}

/// The host supplies the prepared workspace in launch.cwd. Capture broad diagnostic
/// secrets independently from the credential-only metadata checks.
#[allow(
    clippy::too_many_arguments,
    reason = "The operation's distinct inputs remain explicit at its established call boundary."
)]
pub(crate) async fn profile_store(
    launch: &NativeLaunch,
    environment: &Value,
    metadata_secrets: &[String],
    diagnostic_secrets: &[String],
    minimal: bool,
    allow: &[String],
    controller_executable: Option<&str>,
    cloud_mcp_hostname: Option<&str>,
) -> Result<eliot_plugin::protocol::ProfileStoreResult> {
    let (mut probe, drainer, initialized) = start_initialized_reader(
        NativeLaunch {
            program: launch.program.clone(),
            args: launch.args.clone(),
            cwd: launch.cwd.clone(),
            environment: launch.environment.clone(),
        },
        metadata_secrets,
        diagnostic_secrets,
    )
    .await?;
    let result = async {
        let (store, config) = read_store_config(
            &probe.client(),
            environment,
            &initialized.codex_home,
            &launch.cwd,
        )
        .await?;
        let startup = if minimal {
            Some(minimal_frozen_surface(
                &config,
                allow,
                metadata_secrets,
                controller_executable,
                cloud_mcp_hostname,
            )?)
        } else {
            None
        };
        Ok(eliot_plugin::protocol::ProfileStoreResult {
            binding: store.native_binding(metadata_secrets)?,
            startup,
            catalogue_digest: Some(crate::route::model_catalogue_digest(&config["config"]).await?),
        })
    }
    .await;
    finish_reader(&mut probe, Some(drainer)).await?;
    result.map_err(|error| probe.client().diagnostic_error(error))
}

/// Frozen minimal MCP surface: allowed servers persist by name only, because
/// the worker never re-emits their transports. Only transports that a disable
/// override will actually carry are frozen and secret-checked. The allow
/// list can never re-admit the owner's daemon identity: an allow-listed
/// entry that carries the owner Swarm identity is rejected here, before
/// its transport is stripped, while non-allowed identity entries keep
/// their transports so the launch can suppress them with
/// transport-carrying disables.
pub(crate) fn minimal_frozen_surface(
    config: &Value,
    allow: &[String],
    metadata_secrets: &[String],
    controller_executable: Option<&str>,
    cloud_mcp_hostname: Option<&str>,
) -> Result<Value> {
    let mut servers = mcp_server_entries(config)?;
    let allowed: HashSet<&str> = allow.iter().map(String::as_str).collect();
    for server in &servers {
        if allowed.contains(server.name.as_str())
            && eliot_core::is_owner_swarm_server(
                server.command.as_deref(),
                server.args.as_deref(),
                server.url.as_deref(),
                controller_executable,
                cloud_mcp_hostname,
            )
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                format!(
                    "mcp_allow cannot include the owner Swarm MCP server {:?}",
                    server.name
                ),
            ));
        }
    }
    for server in &mut servers {
        if allowed.contains(server.name.as_str()) {
            server.command = None;
            server.url = None;
            server.args = None;
        }
    }
    let surface = EffectiveMcpSurface {
        servers,
        plugins: mcp_plugin_states(config)?,
    };
    let value = serde_json::to_value(&surface).map_err(|_| invalid_page())?;
    reject_secrets(&value, metadata_secrets)?;
    Ok(value)
}

/// Worker-visible native MCP surface for a minimal policy: the effective
/// `mcp_servers` entries plus the effective `plugins` states, both read
/// from one short-lived metadata reader (initialize, one `config/read`
/// with the worker's cwd, close; it never starts a thread). The worker's
/// per-server transport-carrying `enabled=false` overrides and per-plugin
/// `enabled=false` overrides are computed from this surface before the
/// long-lived process is born. The reader is pinned to the frozen
/// native-store binding the same way the worker launch is pinned, and the
/// pin is verified before the enumeration `config/read` is trusted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EffectiveMcpSurface {
    pub(crate) servers: Vec<crate::mcp::EffectiveMcpServer>,
    pub(crate) plugins: Vec<crate::mcp::EffectiveMcpPlugin>,
}

pub(crate) fn frozen_mcp_surface(
    profile: &serde_json::Map<String, Value>,
    command_id: &str,
) -> Result<EffectiveMcpSurface> {
    let metadata = profile
        .get("native_launch_metadata")
        .filter(|metadata| metadata.get("command_id").and_then(Value::as_str) == Some(command_id))
        .and_then(|metadata| metadata.get("data"))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::ProfileError,
                "Codex launch requires its exact frozen MCP surface",
            )
        })?;
    serde_json::from_value(metadata.clone()).map_err(|_| {
        Error::new(
            ErrorCode::ProfileError,
            "Codex frozen MCP surface is malformed",
        )
    })
}

/// Enumerate the worker-visible native MCP surface (servers plus plugin
/// states) with one short-lived metadata reader.
pub(crate) async fn read_effective_mcp_surface(
    launch: &NativeLaunch,
    binding: &NativeStoreBinding,
    metadata_secrets: &[String],
    diagnostic_secrets: &[String],
) -> Result<EffectiveMcpSurface> {
    let cwd = launch.cwd.clone();
    let pinned = pinned_launch_for_binding(launch, binding)?;
    let (mut probe, drainer, initialized) =
        start_initialized_reader(pinned, metadata_secrets, diagnostic_secrets).await?;
    let probe_result: Result<EffectiveMcpSurface> = async {
        let client = probe.client();
        verify_initialized_store(&client, &initialized, binding, &cwd, metadata_secrets)
            .await
            .map_err(|error| {
                contextual_error(
                    error,
                    ErrorCode::NativeScopeUnverified,
                    "Codex MCP server enumeration reader is outside the frozen native store",
                )
            })?;
        let config = client
            .call_unbounded(
                "config/read",
                json!({"cwd": launch.cwd, "includeLayers": false}),
            )
            .await
            .map_err(|error| {
                contextual_error(
                    error,
                    ErrorCode::NativeReadback,
                    "Codex MCP server enumeration failed before worker spawn",
                )
            })?;
        let entries = mcp_server_entries(&config)?;
        let plugins = mcp_plugin_states(&config)?;
        reject_secrets(
            &serde_json::to_value(
                entries
                    .iter()
                    .map(|entry| &entry.name)
                    .chain(plugins.iter().map(|plugin| &plugin.id))
                    .collect::<Vec<_>>(),
            )
            .map_err(|_| invalid_page())?,
            metadata_secrets,
        )?;
        Ok(EffectiveMcpSurface {
            servers: entries,
            plugins,
        })
    }
    .await;
    finish_reader(&mut probe, Some(drainer)).await?;
    let probe_result = probe_result.map_err(|error| probe.client().diagnostic_error(error));
    drop(probe);
    probe_result
}

pub(crate) const MODEL_PAGE_SIZE: u32 = 100;
pub(crate) const MAX_MODEL_PAGES: usize = 100;

/// Bounded `model/list` cursor pagination over one live client: the one copy
/// of the page loop behind both the metadata catalogue (`list_models`) and
/// the launch probe (`discover_model` in `host.rs`). Page params, cursor
/// advance and the page bound are identical; only failure classification
/// differs, so every failure maps through the caller's constructors. Returns
/// the entries plus whether the bound
/// truncated the catalogue: the metadata read keeps the truncated prefix
/// (as before), the launch probe reports the bound instead.
pub(crate) async fn collect_model_pages(
    client: &NativeClient,
    encode_error: impl Fn() -> Error,
    call_error: impl Fn(Error) -> Error,
    schema_error: impl Fn() -> Error,
    cursor_error: impl Fn() -> Error,
) -> Result<(Vec<NativeModelEntry>, bool)> {
    let mut entries: Vec<NativeModelEntry> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut seen_cursors = HashSet::new();
    for _ in 0..MAX_MODEL_PAGES {
        let response = client
            .call_unbounded(
                "model/list",
                serde_json::to_value(NativeModelListParams {
                    cursor: cursor.clone(),
                    include_hidden: Some(true),
                    limit: Some(MODEL_PAGE_SIZE),
                })
                .map_err(|_| encode_error())?,
            )
            .await
            .map_err(&call_error)?;
        let page: NativeModelListResponse =
            serde_json::from_value(response).map_err(|_| schema_error())?;
        entries.extend(page.data);
        match page.next_cursor {
            Some(next) if !next.is_empty() && seen_cursors.insert(next.clone()) => {
                cursor = Some(next);
            }
            Some(_) => return Err(cursor_error()),
            None => return Ok((entries, false)),
        }
    }
    Ok((entries, true))
}

/// Read-only native model catalogue: a short-lived metadata reader runs
/// initialize, pages `model/list`, then closes. It never starts a thread,
/// sends input, or performs inference.
pub(crate) async fn list_models(
    launch: NativeLaunch,
    route: &CodexRoute,
    metadata_secrets: &[String],
    diagnostic_secrets: &[String],
    experimental_api: bool,
) -> Result<Vec<NativeModelEntry>> {
    let cwd = launch.cwd.clone();
    let (mut probe, drainer, _initialized) = start_read_only_native(|| {
        initialize_reader_attempt(
            &launch,
            metadata_secrets,
            diagnostic_secrets,
            experimental_api,
            None,
        )
    })
    .await?;
    let probe_result: Result<Vec<NativeModelEntry>> = async {
        let client = probe.client();
        route
            .verify_reader_config(&client, &cwd, metadata_secrets)
            .await?;
        let (entries, _) = collect_model_pages(
            &client,
            invalid_page,
            |error| {
                contextual_error(
                    error,
                    ErrorCode::NativeReadback,
                    "Codex model/list did not return a catalogue page",
                )
            },
            invalid_page,
            || {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Codex model/list returned a repeated or invalid cursor",
                )
            },
        )
        .await?;
        let value = serde_json::to_value(&entries).map_err(|_| invalid_page())?;
        reject_secrets(&value, metadata_secrets)?;
        Ok(entries)
    }
    .await;
    finish_reader(&mut probe, Some(drainer)).await?;
    let probe_result = probe_result.map_err(|error| probe.client().diagnostic_error(error));
    drop(probe);
    probe_result
}

fn quota_read_error(error: Error) -> Error {
    if error.failure_where.as_deref() == Some("plugin.codex.native.response.method_not_found") {
        error.with_code(ErrorCode::Unsupported).with_message(
            "Codex account/rateLimits/read is not supported by the installed app-server",
        )
    } else {
        contextual_error(
            error,
            ErrorCode::NativeReadback,
            "Codex account/rateLimits/read did not return quota",
        )
    }
}

/// Read-only native account quota: a short-lived metadata reader calls
/// `account/rateLimits/read`, plus `account/usage/read` when useful, then
/// closes. It never starts a thread, sends input, or performs inference.
/// Only quota signals are projected; account identity (including any email
/// from `account/read`, which is never called) is omitted.
pub(crate) async fn read_quota(
    launch: NativeLaunch,
    metadata_secrets: &[String],
    diagnostic_secrets: &[String],
) -> Result<Value> {
    let (mut probe, drainer, _initialized) =
        start_initialized_reader(launch, metadata_secrets, diagnostic_secrets).await?;
    let probe_result: Result<Value> = async {
        let client = probe.client();
        let rates = client
            .call_unbounded("account/rateLimits/read", json!({}))
            .await
            .map_err(quota_read_error)?;
        reject_secrets(&rates, metadata_secrets)?;
        let mut details = project_rate_limits(&rates)?;
        // Best-effort enrichment: token activity when the native surface
        // offers it. A missing method or malformed payload never fails the
        // primary rate-limit readback.
        if let Ok(usage) = client.call_unbounded("account/usage/read", json!({})).await
            && reject_secrets(&usage, metadata_secrets).is_ok()
            && let Some(token_usage) = project_token_usage(&usage)
            && let Value::Object(map) = &mut details
        {
            map.insert("tokenUsage".to_owned(), token_usage);
        }
        let value = serde_json::to_value(&details).map_err(|_| invalid_page())?;
        reject_secrets(&value, metadata_secrets)?;
        if serde_json::to_vec(&value)
            .map(|bytes| bytes.len())
            .unwrap_or(usize::MAX)
            > 8192
        {
            return Err(Error::new(
                ErrorCode::NativeReadback,
                "Codex account quota readback exceeds 8192 encoded bytes",
            ));
        }
        Ok(details)
    }
    .await;
    finish_reader(&mut probe, Some(drainer)).await?;
    let probe_result = probe_result.map_err(|error| probe.client().diagnostic_error(error));
    drop(probe);
    probe_result
}

/// Archive one thread through the documented app-server `thread/archive`
/// method, then close the reader. A short-lived initialized reader performs
/// the call with no turn and no inference; the response only confirms the
/// archive. Raw session files are never touched: the harness owns the store.
pub(crate) async fn archive_thread(
    launch: NativeLaunch,
    binding: &NativeStoreBinding,
    thread_id: String,
    metadata_secrets: &[String],
    diagnostic_secrets: &[String],
) -> Result<()> {
    if thread_id.is_empty() || thread_id.len() > 512 || thread_id.chars().any(char::is_control) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Codex thread archive reference is invalid",
        ));
    }
    // The frozen binding may pin a separate SQLite root with its
    // `codex-store:v1:` scope: validate it with the same canonical
    // home-plus-root scope admission, controlled startup and observation use.
    // A bare home comparison rejects every valid separate-root binding here
    // while the daemon already proved the artifact identity against it.
    verify_archive_scope(binding)?;
    let cwd = launch.cwd.clone();
    let launch = pinned_launch_for_binding(&launch, binding)?;
    let (mut probe, drainer, initialized) =
        start_initialized_reader(launch, metadata_secrets, diagnostic_secrets).await?;
    let probe_result: Result<()> = async {
        let client = probe.client();
        verify_initialized_store(&client, &initialized, binding, &cwd, metadata_secrets).await?;
        let response = client
            .call_unbounded(
                "thread/archive",
                serde_json::to_value(NativeThreadArchiveParams { thread_id })
                    .map_err(|_| invalid_page())?,
            )
            .await
            .map_err(|error| {
                let message = error.message.clone();
                if message.contains("thread/archive") {
                    error
                } else {
                    error.with_message(format!("thread/archive: {message}"))
                }
            })?;
        archive_acknowledgement(&response, metadata_secrets)
    }
    .await;
    finish_reader(&mut probe, Some(drainer)).await?;
    let probe_result = probe_result.map_err(|error| probe.client().diagnostic_error(error));
    drop(probe);
    probe_result
}

#[derive(Default)]
struct DeleteEvidence {
    armed: bool,
    invalid: bool,
    ids: BTreeSet<String>,
}

impl DeleteEvidence {
    fn record(&mut self, params: &Value) -> bool {
        if !self.armed || self.invalid {
            return false;
        }
        let id = params
            .get("threadId")
            .and_then(Value::as_str)
            .filter(|id| eliot_plugin::turn_readback::is_native_uuid(id));
        let Some(id) = id else {
            self.invalid = true;
            return true;
        };
        if self.ids.contains(id) {
            return false;
        }
        if self.ids.len() == MAX_DELETE_NOTICES {
            self.invalid = true;
        } else {
            self.ids.insert(id.to_owned());
        }
        true
    }
}

fn delete_unknown() -> Error {
    Error::new(
        ErrorCode::Unknown,
        "Codex thread/delete exact outcome is unproved; no replay",
    )
}

fn delete_refused(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::NativeDeleteRefused, message)
}

/// Use the same initialized, pinned connection for store proof, deletion and
/// notices. A reply alone is not a receipt for any descendant, and an error
/// after dispatch does not prove that permanent native effects were absent.
pub(crate) async fn delete_thread(
    launch: NativeLaunch,
    binding: &NativeStoreBinding,
    thread_id: String,
    metadata_secrets: &[String],
    diagnostic_secrets: &[String],
) -> Result<eliot_plugin::protocol::NativeDeleteEvidence> {
    if !eliot_plugin::turn_readback::is_native_uuid(&thread_id) {
        return Err(delete_refused("Codex thread delete requires an exact UUID"));
    }
    verify_archive_scope(binding).map_err(|error| delete_refused(*error.message))?;
    let cwd = launch.cwd.clone();
    let launch = pinned_launch_for_binding(&launch, binding)
        .map_err(|error| delete_refused(*error.message))?;
    let (evidence, mut notices) = watch::channel(DeleteEvidence::default());
    let (mut probe, drainer, initialized) = start_read_only_native(|| {
        initialize_reader_attempt(
            &launch,
            metadata_secrets,
            diagnostic_secrets,
            false,
            Some(&evidence),
        )
    })
    .await?;
    let mut retain_partial = false;
    let result = async {
        let client = probe.client();
        let deadline = Instant::now() + DELETE_TIMEOUT;
        timeout_at(
            deadline,
            verify_initialized_store(&client, &initialized, binding, &cwd, metadata_secrets),
        )
        .await
        .map_err(|_| delete_refused("Codex native store verification timed out before delete"))?
        .map_err(|error| delete_refused(*error.message))?;
        evidence.send_modify(|state| state.armed = true);
        drop(evidence); // Only the native drainer owns the sender after arming.
        retain_partial = true;
        let response = client
            .call("thread/delete", json!({"threadId": &thread_id}), deadline)
            .await
            .map_err(|error| {
                if error.code == ErrorCode::NativeNotDispatched
                    || error.failure_where.as_deref()
                        == Some("plugin.codex.native.response.method_not_found")
                {
                    retain_partial = false;
                    delete_refused("Codex thread/delete did not dispatch a supported operation")
                } else {
                    // The supported server does not send any delete notices
                    // with a negative application reply. Contradictory data is not proof.
                    retain_partial = error.code != ErrorCode::NativeRejected;
                    delete_unknown()
                }
            })?;
        if !response.as_object().is_some_and(|body| body.is_empty()) {
            retain_partial = false;
            return Err(delete_unknown());
        }
        // On rust-v0.175.0 the required root notice is sent after its
        // descendants. Absence from the observed set is never proof.
        let state = timeout_at(
            deadline,
            notices.wait_for(|state| state.invalid || state.ids.contains(&thread_id)),
        )
        .await
        .map_err(|_| delete_unknown())?
        .map_err(|_| delete_unknown())?;
        if state.invalid {
            return Err(delete_unknown());
        }
        Ok(())
    }
    .await;
    let cleanup = finish_reader(&mut probe, Some(drainer)).await;
    let evidence = notices.borrow();
    if evidence.invalid
        || (result
            .as_ref()
            .is_err_and(|error| error.code == ErrorCode::NativeDeleteRefused)
            && !evidence.ids.is_empty())
    {
        return Err(delete_unknown());
    }
    let deleted = result.is_ok() && cleanup.is_ok();
    if !deleted && (!retain_partial || evidence.ids.is_empty()) {
        cleanup?;
        result?;
        return Err(delete_unknown());
    }
    let deleted_native_refs: Vec<_> = evidence.ids.iter().cloned().collect();
    reject_secrets(&json!(&deleted_native_refs), metadata_secrets).map_err(|_| delete_unknown())?;
    Ok(eliot_plugin::protocol::NativeDeleteEvidence {
        deleted,
        deleted_native_refs,
    })
}

fn archive_acknowledgement(response: &Value, metadata_secrets: &[String]) -> Result<()> {
    reject_secrets(response, metadata_secrets).map_err(|_| {
        Error::new(
            ErrorCode::Unknown,
            "Codex thread/archive acknowledgement cannot be validated; no replay",
        )
    })?;
    if !response.as_object().is_some_and(|object| object.is_empty()) {
        return Err(Error::new(
            ErrorCode::Unknown,
            "Codex thread/archive acknowledgement is malformed; no replay",
        ));
    }
    Ok(())
}

/// Project only quota signals from `account/rateLimits/read`. Account
/// identifiers and any identity fields are dropped; windows, used percent,
/// reset time, credits, plan, the native limit-state fields
/// (`normalModelSlug`, `individualLimit`, `spendControlReached`,
/// `rateLimitReachedType`) and limit ids/names survive. Keys of
/// `rateLimitsByLimitId` are metered `limit_id` values (e.g. `codex`),
/// never assumed to be model slugs; model mapping uses `normalModelSlug`
/// where proved and stays unknown otherwise.
fn project_rate_limits(raw: &Value) -> Result<Value> {
    let raw = raw.as_object().ok_or_else(invalid_page)?;
    let Some(rate_limits) = raw.get("rateLimits") else {
        return Err(invalid_page());
    };
    if !rate_limits.is_object() {
        return Err(invalid_page());
    }
    let mut details = serde_json::Map::new();
    details.insert(
        "rateLimits".to_owned(),
        project_rate_limit_snapshot(rate_limits)?,
    );
    if let Some(by_limit) = raw.get("rateLimitsByLimitId") {
        match by_limit {
            Value::Null => {}
            Value::Object(map) => {
                if map.len() > 32 {
                    return Err(invalid_page());
                }
                let mut projected = serde_json::Map::new();
                for (key, snapshot) in map {
                    check_text(key, MAX_REFERENCE_BYTES, true).map_err(|_| invalid_page())?;
                    if !snapshot.is_object() {
                        return Err(invalid_page());
                    }
                    projected.insert(key.clone(), project_rate_limit_snapshot(snapshot)?);
                }
                details.insert("rateLimitsByLimitId".to_owned(), Value::Object(projected));
            }
            _ => return Err(invalid_page()),
        }
    }
    if let Some(allowed) = raw.get("ordinaryUsageAllowed") {
        match allowed {
            Value::Null | Value::Bool(_) => {
                details.insert("ordinaryUsageAllowed".to_owned(), allowed.clone());
            }
            _ => return Err(invalid_page()),
        }
    }
    if let Some(credits) = raw.get("rateLimitResetCredits") {
        match credits {
            Value::Null => {
                details.insert("rateLimitResetCredits".to_owned(), Value::Null);
            }
            Value::Object(_) => {
                details.insert(
                    "rateLimitResetCredits".to_owned(),
                    project_reset_credits(credits)?,
                );
            }
            _ => return Err(invalid_page()),
        }
    }
    Ok(Value::Object(details))
}

fn project_rate_limit_snapshot(snapshot: &Value) -> Result<Value> {
    let snapshot = snapshot.as_object().ok_or_else(invalid_page)?;
    let mut out = serde_json::Map::new();
    for key in ["primary", "secondary"] {
        match snapshot.get(key) {
            None | Some(Value::Null) => {}
            Some(window) => {
                out.insert(key.to_owned(), project_rate_window(window)?);
            }
        }
    }
    match snapshot.get("planType") {
        None | Some(Value::Null) => {}
        Some(Value::String(plan)) => {
            check_text(plan, 64, true).map_err(|_| invalid_page())?;
            out.insert("planType".to_owned(), Value::String(plan.clone()));
        }
        Some(_) => return Err(invalid_page()),
    }
    for key in ["limitId", "limitName", "normalModelSlug"] {
        match snapshot.get(key) {
            None | Some(Value::Null) => {}
            Some(Value::String(name)) => {
                check_text(name, 128, true).map_err(|_| invalid_page())?;
                out.insert(key.to_owned(), Value::String(name.clone()));
            }
            Some(_) => return Err(invalid_page()),
        }
    }
    match snapshot.get("individualLimit") {
        None | Some(Value::Null) => {}
        Some(limit) => {
            out.insert(
                "individualLimit".to_owned(),
                project_spend_control_limit(limit)?,
            );
        }
    }
    match snapshot.get("spendControlReached") {
        None | Some(Value::Null) => {}
        Some(Value::Bool(reached)) => {
            out.insert("spendControlReached".to_owned(), Value::Bool(*reached));
        }
        Some(_) => return Err(invalid_page()),
    }
    match snapshot.get("rateLimitReachedType") {
        None | Some(Value::Null) => {}
        Some(Value::String(kind)) => {
            check_text(kind, 128, true).map_err(|_| invalid_page())?;
            out.insert(
                "rateLimitReachedType".to_owned(),
                Value::String(kind.clone()),
            );
        }
        Some(_) => return Err(invalid_page()),
    }
    match snapshot.get("credits") {
        None | Some(Value::Null) => {}
        Some(credits) => {
            out.insert("credits".to_owned(), project_credits(credits)?);
        }
    }
    Ok(Value::Object(out))
}

fn project_rate_window(window: &Value) -> Result<Value> {
    let window = window.as_object().ok_or_else(invalid_page)?;
    let used = window
        .get("usedPercent")
        .and_then(Value::as_i64)
        .ok_or_else(invalid_page)?;
    if !(0..=1000).contains(&used) {
        return Err(invalid_page());
    }
    let mut out = serde_json::Map::new();
    out.insert("usedPercent".to_owned(), Value::from(used));
    match window.get("windowDurationMins") {
        None | Some(Value::Null) => {}
        Some(value) => {
            let mins = value.as_i64().ok_or_else(invalid_page)?;
            if mins <= 0 || mins > 1_000_000 {
                return Err(invalid_page());
            }
            out.insert("windowDurationMins".to_owned(), Value::from(mins));
        }
    }
    match window.get("resetsAt") {
        None | Some(Value::Null) => {}
        Some(value) => {
            let resets = value.as_i64().ok_or_else(invalid_page)?;
            if resets < 0 {
                return Err(invalid_page());
            }
            out.insert("resetsAt".to_owned(), Value::from(resets));
        }
    }
    Ok(Value::Object(out))
}

fn project_spend_control_limit(limit: &Value) -> Result<Value> {
    let limit = limit.as_object().ok_or_else(invalid_page)?;
    let mut out = serde_json::Map::new();
    for key in ["limit", "used"] {
        let text = limit
            .get(key)
            .and_then(Value::as_str)
            .ok_or_else(invalid_page)?;
        check_text(text, 128, true).map_err(|_| invalid_page())?;
        out.insert(key.to_owned(), Value::String(text.to_owned()));
    }
    let remaining = limit
        .get("remainingPercent")
        .and_then(Value::as_i64)
        .ok_or_else(invalid_page)?;
    // The installed schema types `remainingPercent` as a plain integer with
    // no range bound: retain the verbatim measurement and let routing
    // interpret depletion (<= 0) explicitly.
    out.insert("remainingPercent".to_owned(), Value::from(remaining));
    let resets = limit
        .get("resetsAt")
        .and_then(Value::as_i64)
        .ok_or_else(invalid_page)?;
    if resets < 0 {
        return Err(invalid_page());
    }
    out.insert("resetsAt".to_owned(), Value::from(resets));
    Ok(Value::Object(out))
}

fn project_credits(credits: &Value) -> Result<Value> {
    let credits = credits.as_object().ok_or_else(invalid_page)?;
    let mut out = serde_json::Map::new();
    for key in ["hasCredits", "unlimited"] {
        let flag = credits
            .get(key)
            .and_then(Value::as_bool)
            .ok_or_else(invalid_page)?;
        out.insert(key.to_owned(), Value::from(flag));
    }
    match credits.get("balance") {
        None | Some(Value::Null) => {}
        Some(Value::String(balance)) => {
            check_text(balance, 64, true).map_err(|_| invalid_page())?;
            out.insert("balance".to_owned(), Value::String(balance.clone()));
        }
        Some(_) => return Err(invalid_page()),
    }
    Ok(Value::Object(out))
}

fn project_reset_credits(credits: &Value) -> Result<Value> {
    let credits = credits.as_object().ok_or_else(invalid_page)?;
    let available = credits
        .get("availableCount")
        .and_then(Value::as_i64)
        .ok_or_else(invalid_page)?;
    if !(0..=1_000_000).contains(&available) {
        return Err(invalid_page());
    }
    let mut out = serde_json::Map::new();
    out.insert("availableCount".to_owned(), Value::from(available));
    match credits.get("credits") {
        None | Some(Value::Null) => {}
        Some(Value::Array(rows)) => {
            if rows.len() > 32 {
                return Err(invalid_page());
            }
            let mut projected_rows = Vec::with_capacity(rows.len());
            for row in rows {
                projected_rows.push(project_reset_credit(row)?);
            }
            out.insert("credits".to_owned(), Value::Array(projected_rows));
        }
        Some(_) => return Err(invalid_page()),
    }
    Ok(Value::Object(out))
}

fn project_reset_credit(row: &Value) -> Result<Value> {
    let row = row.as_object().ok_or_else(invalid_page)?;
    let mut out = serde_json::Map::new();
    for key in ["status", "resetType"] {
        match row.get(key) {
            Some(Value::String(value)) => {
                check_text(value, 64, true).map_err(|_| invalid_page())?;
                out.insert(key.to_owned(), Value::String(value.clone()));
            }
            _ => return Err(invalid_page()),
        }
    }
    Ok(Value::Object(out))
}

fn project_token_usage(raw: &Value) -> Option<Value> {
    let raw = raw.as_object()?;
    let summary = raw.get("summary")?.as_object()?;
    let mut out = serde_json::Map::new();
    for key in [
        "lifetimeTokens",
        "currentStreakDays",
        "longestStreakDays",
        "peakDailyTokens",
        "longestRunningTurnSec",
    ] {
        match summary.get(key) {
            None | Some(Value::Null) => {}
            Some(value) => {
                let number = value.as_i64()?;
                if number < 0 {
                    return None;
                }
                out.insert(key.to_owned(), Value::from(number));
            }
        }
    }
    match raw.get("dailyUsageBuckets") {
        None | Some(Value::Null) => {}
        Some(Value::Array(buckets)) => {
            if buckets.len() > 31 {
                return None;
            }
            let mut projected = Vec::with_capacity(buckets.len());
            for bucket in buckets {
                let bucket = bucket.as_object()?;
                let date = bucket.get("startDate")?.as_str()?;
                if date.len() > 32 || date.trim().is_empty() {
                    return None;
                }
                let tokens = bucket.get("tokens")?.as_i64()?;
                if tokens < 0 {
                    return None;
                }
                projected.push(json!({"startDate": date, "tokens": tokens}));
            }
            out.insert("dailyUsageBuckets".to_owned(), Value::Array(projected));
        }
        Some(_) => return None,
    }
    Some(Value::Object(out))
}

/// Project the effective `mcp_servers` entries: each table key plus the
/// `command`/`url` transport the native `-c` bootstrap validates, so the
/// minimal spawn can re-emit the transport alongside `enabled=false`.
/// Entry tables that are not objects, or carry a non-string `command`/`url`,
/// fail the enumeration instead of projecting a partial transport.
fn mcp_server_entries(config_response: &Value) -> Result<Vec<crate::mcp::EffectiveMcpServer>> {
    const MAX_ENUMERATED_SERVERS: usize = 1024;
    const MAX_ENUMERATED_NAME_BYTES: usize = 256;
    let config = config_response
        .get("config")
        .filter(|config| config.is_object())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex MCP server enumeration failed before worker spawn",
            )
        })?;
    match config.get("mcp_servers") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Object(servers)) => {
            if servers.len() > MAX_ENUMERATED_SERVERS {
                return Err(too_large());
            }
            let mut entries = Vec::with_capacity(servers.len());
            for (name, entry) in servers {
                check_text(name, MAX_ENUMERATED_NAME_BYTES, true).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex MCP server enumeration failed before worker spawn",
                    )
                })?;
                let table = entry.as_object().ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex MCP server enumeration failed before worker spawn",
                    )
                })?;
                for key in ["command", "url"] {
                    if table
                        .get(key)
                        .is_some_and(|value| !value.is_null() && !value.is_string())
                    {
                        return Err(Error::new(
                            ErrorCode::NativeReadback,
                            "Codex MCP server enumeration failed before worker spawn",
                        ));
                    }
                }
                entries.push(crate::mcp::EffectiveMcpServer {
                    name: name.clone(),
                    command: table
                        .get("command")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    url: table.get("url").and_then(Value::as_str).map(str::to_owned),
                    args: projected_args(table.get("args")),
                });
            }
            entries.sort_by(|left, right| left.name.cmp(&right.name));
            Ok(entries)
        }
        Some(_) => Err(Error::new(
            ErrorCode::NativeReadback,
            "Codex MCP server enumeration failed before worker spawn",
        )),
    }
}

/// Project one stdio argument vector for owner-identity screening only:
/// a string array; absent or null means the native entry carries no argv
/// (explicitly empty: it cannot select `swarm mcp`). A malformed or
/// unbounded vector projects as unknown (fail closed toward suppression),
/// never as a start-blocking error and never into spawn argv.
fn projected_args(value: Option<&Value>) -> Option<Vec<String>> {
    const MAX_ENUMERATED_ARGS: usize = 256;
    let items = match value {
        None | Some(Value::Null) => return Some(Vec::new()),
        Some(Value::Array(items)) => items,
        Some(_) => return None,
    };
    if items.len() > MAX_ENUMERATED_ARGS {
        return None;
    }
    let mut args = Vec::with_capacity(items.len());
    for item in items {
        match item.as_str() {
            Some(arg) if arg.len() <= crate::mcp::MAX_MCP_TRANSPORT_BYTES => {
                args.push(arg.to_owned())
            }
            _ => return None,
        }
    }
    Some(args)
}

/// Project the effective `plugins` states: each table id plus whether it
/// is enabled, so the minimal spawn can suppress plugin-backed MCP servers
/// (which never appear in `mcp_servers`) with their own `enabled=false`
/// overrides. Absent means no controllable plugins; entry tables that are
/// not objects, or carry a non-boolean `enabled`, fail the enumeration
/// instead of projecting a partial surface. A missing `enabled` flag means
/// enabled: the installed schema defaults plugin entries to enabled.
fn mcp_plugin_states(config_response: &Value) -> Result<Vec<crate::mcp::EffectiveMcpPlugin>> {
    const MAX_ENUMERATED_PLUGINS: usize = 1024;
    const MAX_ENUMERATED_PLUGIN_ID_BYTES: usize = 256;
    let config = config_response
        .get("config")
        .filter(|config| config.is_object())
        .ok_or_else(|| {
            Error::new(
                ErrorCode::NativeReadback,
                "Codex MCP plugin enumeration failed before worker spawn",
            )
        })?;
    match config.get("plugins") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Object(plugins)) => {
            if plugins.len() > MAX_ENUMERATED_PLUGINS {
                return Err(too_large());
            }
            let mut states = Vec::with_capacity(plugins.len());
            for (id, entry) in plugins {
                check_text(id, MAX_ENUMERATED_PLUGIN_ID_BYTES, true).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex MCP plugin enumeration failed before worker spawn",
                    )
                })?;
                let table = entry.as_object().ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Codex MCP plugin enumeration failed before worker spawn",
                    )
                })?;
                let enabled = match table.get("enabled") {
                    None | Some(Value::Null) => true,
                    Some(Value::Bool(enabled)) => *enabled,
                    Some(_) => {
                        return Err(Error::new(
                            ErrorCode::NativeReadback,
                            "Codex MCP plugin enumeration failed before worker spawn",
                        ));
                    }
                };
                states.push(crate::mcp::EffectiveMcpPlugin {
                    id: id.clone(),
                    enabled,
                });
            }
            states.sort_by(|left, right| left.id.cmp(&right.id));
            Ok(states)
        }
        Some(_) => Err(Error::new(
            ErrorCode::NativeReadback,
            "Codex MCP plugin enumeration failed before worker spawn",
        )),
    }
}

pub(crate) fn pinned_launch_for_binding(
    launch: &NativeLaunch,
    binding: &NativeStoreBinding,
) -> Result<NativeLaunch> {
    let (_, root) = binding_paths(binding)?;
    let mut pinned = pinned_launch(launch, root)?;
    pinned.environment.retain(|(name, _)| {
        let name = name.to_string_lossy();
        if cfg!(windows) {
            !name.eq_ignore_ascii_case("CODEX_HOME")
        } else {
            name != "CODEX_HOME"
        }
    });
    pinned.environment.push((
        OsString::from("CODEX_HOME"),
        OsString::from(eliot_core::display_path(&binding.home)),
    ));
    Ok(pinned)
}

/// Verify on the controlled process after its single initialize/initialized pair.
/// Return only the validated read's effective config for this operation.
/// The caller retains the normal event reader; no discard drainer is installed.
pub(crate) async fn verify_initialized_store(
    client: &NativeClient,
    initialized: &NativeInitializeResponse,
    binding: &NativeStoreBinding,
    cwd: &Path,
    metadata_secrets: &[String],
) -> Result<Value> {
    let (home, root) = binding_paths(binding)?;
    reject_secrets(
        &serde_json::to_value(binding).map_err(|_| unverified_store())?,
        metadata_secrets,
    )?;
    let (observed, mut read) =
        read_store_config(client, &json!({}), &initialized.codex_home, cwd).await?;
    validate_pin(home, root, &observed)?;
    Ok(read["config"].take())
}

/// Archive scope gate: the frozen binding's scope must equal the canonical
/// home-plus-root scope over its own pinned directories, derived from the
/// same canonical representation admission uses (so a `~/.codex` symlink
/// that starts still archives). Accepts the exact frozen separate-root
/// binding and the home form; anything else (including a home-form scope on
/// a separate-root binding) is unverified. The frozen strings can also
/// prove the scope if the directories are unavailable. A legacy scope
/// derived from a home alias whose spelling was lost stays unverified.
pub(crate) fn verify_archive_scope(binding: &NativeStoreBinding) -> Result<()> {
    let (home, root) = binding_paths(binding)?;
    // Primary: the same canonical representation admission freezes. The
    // frozen paths are already canonical, so re-canonicalizing is
    // idempotent when the directories still exist; it also normalizes any
    // alternate spelling of the same directory.
    if let (Ok(canonical_home), Ok(canonical_root)) = (home.canonicalize(), root.canonicalize()) {
        let canonical_home_text = canonical_home.to_str().ok_or_else(unverified_store)?;
        if store_scope(canonical_home_text, &canonical_home, &canonical_root)?
            == binding.native_scope
        {
            return Ok(());
        }
    }
    // Legacy: the frozen strings as originally admitted, without filesystem
    // access (covers bindings frozen before the canonical-home fix and
    // bindings whose directories are gone).
    if store_scope(&binding.home, home, root)? == binding.native_scope {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::NativeScopeUnverified,
        "Codex archive scope does not match the frozen home and store. Only a new launch can capture a verified binding. This retained session remains ineligible for Swarm archive.",
    ))
}

fn binding_paths(binding: &NativeStoreBinding) -> Result<(&Path, &Path)> {
    for path in [&binding.home, &binding.root] {
        check_text(path, MAX_TEXT_BYTES, true).map_err(|_| unverified_store())?;
    }
    check_text(&binding.native_scope, MAX_REFERENCE_BYTES, true).map_err(|_| unverified_store())?;
    let home = Path::new(&binding.home);
    let root = Path::new(&binding.root);
    if !home.is_absolute() || !root.is_absolute() {
        return Err(unverified_store());
    }
    Ok((home, root))
}

pub(crate) async fn discover(
    params: DiscoverParams,
    launch: NativeLaunch,
    diagnostic_secrets: Vec<String>,
    metadata_secrets: Vec<String>,
) -> Result<Value> {
    if !(1..=MAX_DISCOVER_PAGE_ENTRIES).contains(&params.limit) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "discovery limit must be 1..1000",
        ));
    }
    if encoded_len(&params.profile)? > MAX_PROFILE_BYTES {
        return Err(too_large());
    }
    if let Some(scope) = &params.native_scope {
        check_text(scope, MAX_REFERENCE_BYTES, true)?;
    }
    let binding = request_binding(
        &params.profile,
        &params.target_environment,
        params.archived,
        params.limit,
    )?;
    let cursor = decode_cursor(
        params.cursor.as_deref(),
        &binding,
        params.native_scope.as_deref(),
    )?;
    let store = probe_store(
        &launch,
        &params.target_environment,
        &metadata_secrets,
        &diagnostic_secrets,
    )
    .await?;
    validate_store(params.native_scope.as_deref(), cursor.as_ref(), &store)?;
    let (mut query, drainer) = open_pinned_reader(
        &launch,
        &params.target_environment,
        &metadata_secrets,
        &diagnostic_secrets,
        &store,
    )
    .await?;
    let result = read_page(
        &query.client(),
        &params,
        cursor.as_ref(),
        &binding,
        &store,
        &metadata_secrets,
    )
    .await;
    finish_reader(&mut query, Some(drainer)).await?;
    result.map_err(|error| query.client().diagnostic_error(error))
}

pub(crate) async fn probe_store(
    launch: &NativeLaunch,
    environment: &Value,
    metadata_secrets: &[String],
    diagnostic_secrets: &[String],
) -> Result<StoreContext> {
    let (mut probe, drainer, initialized) = start_initialized_reader(
        NativeLaunch {
            program: launch.program.clone(),
            args: launch.args.clone(),
            cwd: launch.cwd.clone(),
            environment: launch.environment.clone(),
        },
        metadata_secrets,
        diagnostic_secrets,
    )
    .await?;
    let probe_result: Result<StoreContext> = async {
        let client = probe.client();
        read_store(&client, environment, &initialized.codex_home, &launch.cwd).await
    }
    .await;
    finish_reader(&mut probe, Some(drainer)).await?;
    let probe_result = probe_result.map_err(|error| probe.client().diagnostic_error(error));
    drop(probe);
    probe_result
}

pub(crate) async fn open_pinned_reader(
    launch: &NativeLaunch,
    environment: &Value,
    metadata_secrets: &[String],
    diagnostic_secrets: &[String],
    store: &StoreContext,
) -> Result<(NativeProcess, JoinHandle<()>)> {
    // thread_store is fixed at process startup (pinned message_processor.rs:301-304).
    // A config/read reload must not relabel one store's page with another root.
    let pinned = pinned_launch(launch, store.root())?;
    let (mut query, drainer, initialized) =
        start_initialized_reader(pinned, metadata_secrets, diagnostic_secrets).await?;
    let result = async {
        let client = query.client();
        let pinned_store =
            read_store(&client, environment, &initialized.codex_home, &launch.cwd).await?;
        validate_pin(store.home(), store.root(), &pinned_store)
    }
    .await;
    match result {
        Ok(()) => Ok((query, drainer)),
        Err(error) => {
            finish_reader(&mut query, Some(drainer)).await?;
            Err(query.client().diagnostic_error(error))
        }
    }
}

/// Spawn and initialize a metadata reader before any caller can issue a
/// configuration, thread, or session request. A startup failure is definite
/// only after the reader is reaped and its complete output is drained.
pub(crate) async fn start_initialized_reader(
    launch: NativeLaunch,
    metadata_secrets: &[String],
    diagnostic_secrets: &[String],
) -> Result<(NativeProcess, JoinHandle<()>, NativeInitializeResponse)> {
    start_initialized_reader_with_experimental_api(
        launch,
        metadata_secrets,
        diagnostic_secrets,
        false,
    )
    .await
}

/// Starts a metadata reader with an explicit experimental API opt-in.
/// Existing readers keep the default disabled; the Codex Task hook qualifier
/// opts in because the hook methods are experimental on the supported build.
pub(crate) async fn start_initialized_reader_with_experimental_api(
    launch: NativeLaunch,
    metadata_secrets: &[String],
    diagnostic_secrets: &[String],
    experimental_api: bool,
) -> Result<(NativeProcess, JoinHandle<()>, NativeInitializeResponse)> {
    let attempt = || {
        initialize_reader_attempt(
            &launch,
            metadata_secrets,
            diagnostic_secrets,
            experimental_api,
            None,
        )
    };
    start_read_only_native(attempt).await
}

async fn initialize_reader_attempt(
    launch: &NativeLaunch,
    metadata_secrets: &[String],
    diagnostic_secrets: &[String],
    experimental_api: bool,
    delete_evidence: Option<&watch::Sender<DeleteEvidence>>,
) -> Result<StartupAttempt<(NativeProcess, JoinHandle<()>, NativeInitializeResponse)>> {
    let (mut native, drainer, native_frame_seen) =
        spawn_reader(launch, diagnostic_secrets, delete_evidence.cloned()).await?;
    let client = native.client();
    let mut initialize_response_received = false;
    let mut initialize_request_failed = false;
    let initialized = initialize_reader(
        &client,
        metadata_secrets,
        experimental_api,
        &mut initialize_response_received,
        &mut initialize_request_failed,
    )
    .await;
    let initialized = match initialized {
        Ok(initialized) => initialized,
        Err(error) => {
            // Observe a natural exit before cleanup can terminate the process.
            let natural_exit = wait_for_natural_startup_exit(&mut native).await;
            finish_reader(&mut native, Some(drainer)).await?;
            let stderr = client.stderr_snapshot();
            return Ok(StartupAttempt::InitializationFailed(Box::new(
                StartupFailure {
                    fact: StartupFailureFact {
                        initialize_request_failed,
                        initialize_response_received,
                        natural_failure_exit_observed: natural_exit
                            .is_some_and(|status| !status.success()),
                        output_complete: stderr.eof && !stderr.truncated && !stderr.read_error,
                        unexpected_native_frame: native_frame_seen.load(Ordering::Acquire),
                        local_state_initialization_failed: state_runtime_init_signature(
                            &stderr.text,
                        ),
                    },
                    error: client.diagnostic_error(error),
                    pre_effect_error: client.diagnostic_error(native_start_failed()),
                },
            )));
        }
    };

    if let Err(error) = notify_initialized(&client).await {
        finish_reader(&mut native, Some(drainer)).await?;
        if native_frame_seen.load(Ordering::Acquire) {
            return Err(client.diagnostic_error(Error::new(
                ErrorCode::Unknown,
                "Codex native startup emitted an unexpected native frame",
            )));
        }
        return Err(client.diagnostic_error(error));
    }
    Ok(StartupAttempt::Ready((native, drainer, initialized)))
}

async fn spawn_reader(
    launch: &NativeLaunch,
    diagnostic_secrets: &[String],
    delete_evidence: Option<watch::Sender<DeleteEvidence>>,
) -> Result<(NativeProcess, JoinHandle<()>, Arc<AtomicBool>)> {
    let mut native = NativeProcess::spawn(
        NativeLaunch {
            program: launch.program.clone(),
            args: launch.args.clone(),
            cwd: launch.cwd.clone(),
            environment: launch.environment.clone(),
        },
        SecretPolicy::new(diagnostic_secrets.iter().cloned()),
    )
    .await
    .map_err(|error| {
        if error.code == ErrorCode::NativeSpawnRefused {
            native_start_failed()
        } else {
            error
        }
    })?;
    let client = native.client();
    let mut frames = match native.take_frames() {
        Ok(frames) => frames,
        Err(error) => {
            finish_reader(&mut native, None).await?;
            return Err(error);
        }
    };
    let native_frame_seen = Arc::new(AtomicBool::new(false));
    let task_native_frame_seen = Arc::clone(&native_frame_seen);
    let drainer = tokio::spawn(async move {
        while let Some(frame) = frames.recv().await {
            task_native_frame_seen.store(true, Ordering::Release);
            match frame {
                NativeFrame::Request { id, method, params } => {
                    // A reader never services auth refresh, approvals or tool requests.
                    let _ = client
                        .reject_unsupported_request(
                            id,
                            &method,
                            &params,
                            Instant::now() + CLEANUP_TIMEOUT,
                        )
                        .await;
                }
                NativeFrame::Notification { method, params } if method == "thread/deleted" => {
                    if let Some(evidence) = &delete_evidence {
                        evidence.send_if_modified(|state| state.record(&params));
                    }
                }
                _ => {}
            }
        }
    });
    Ok((native, drainer, native_frame_seen))
}

async fn wait_for_natural_startup_exit(
    native: &mut NativeProcess,
) -> Option<std::process::ExitStatus> {
    let wait = native.transport.wait_for_process_exit();
    match tokio::time::timeout(STARTUP_EXIT_CONFIRMATION, wait).await {
        Ok(Ok(status)) => Some(status),
        Ok(Err(_)) | Err(_) => None,
    }
}

pub(crate) async fn finish_reader(
    native: &mut NativeProcess,
    drainer: Option<JoinHandle<()>>,
) -> Result<()> {
    // One shared cleanup deadline, including when selection/readback was rejected.
    let cleanup_deadline = Instant::now() + CLEANUP_TIMEOUT;
    // Flush alone keeps the app-server waiting on stdin for the full kill
    // grace. Deliver EOF; still require reap and complete output drainage.
    let reaped = native
        .transport
        .terminate_dropping_input(false, cleanup_deadline)
        .await;
    let output_drained = native.await_output_drained(cleanup_deadline).await;
    let notifications_drained = finish_drainer(drainer, cleanup_deadline).await;
    if reaped.is_err() || output_drained.is_err() || !notifications_drained {
        return Err(native.client().diagnostic_error(Error::new(
            ErrorCode::Unknown,
            "Codex discovery reader cleanup is unconfirmed",
        )));
    }
    Ok(())
}

async fn initialize_reader(
    client: &NativeClient,
    secrets: &[String],
    experimental_api: bool,
    response_received: &mut bool,
    request_failed: &mut bool,
) -> Result<NativeInitializeResponse> {
    let init = NativeInitializeParams {
        client_info: NativeClientInfo {
            name: "eliot-discover".to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            title: Some("Eliot discovery".to_owned()),
        },
        capabilities: experimental_api.then_some(NativeInitializeCapabilities {
            experimental_api: true,
        }),
    };
    let params = serde_json::to_value(init).map_err(|_| invalid_page())?;
    let initialized = match client.call_unbounded("initialize", params).await {
        Ok(initialized) => initialized,
        Err(error) => {
            *request_failed = true;
            return Err(contextual_error(
                error,
                ErrorCode::NativeReadback,
                "Codex discovery initialize failed",
            ));
        }
    };
    *response_received = true;
    reject_secrets(&initialized, secrets)?;
    let initialized: NativeInitializeResponse =
        serde_json::from_value(initialized).map_err(|_| invalid_page())?;
    check_text(&initialized.codex_home, MAX_TEXT_BYTES, true)?;
    if initialized.platform_family.is_empty()
        || initialized.platform_os.is_empty()
        || initialized.user_agent.is_empty()
    {
        return Err(invalid_page());
    }
    Ok(initialized)
}

async fn notify_initialized(client: &NativeClient) -> Result<()> {
    client
        .notify_unbounded("initialized", None)
        .await
        .map_err(|error| {
            contextual_error(
                error,
                ErrorCode::NativeReadback,
                "Codex discovery initialized failed",
            )
        })
}

async fn read_store(
    client: &NativeClient,
    environment: &Value,
    reported_home: &str,
    reader_cwd: &Path,
) -> Result<StoreContext> {
    read_store_config(client, environment, reported_home, reader_cwd)
        .await
        .map(|(store, _)| store)
}

async fn read_store_config(
    client: &NativeClient,
    environment: &Value,
    reported_home: &str,
    reader_cwd: &Path,
) -> Result<(StoreContext, Value)> {
    // Codex 979011409de0a60b52f179721948e65531d26144:
    // config_manager_service.rs:119-149 returns effective ConfigToml for cwd,
    // including trusted project layers and exact requirements. Config.additional preserves
    // sqlite_home; config/loader/mod.rs:554-561 resolves paths per layer first.
    let config = client
        .call_unbounded(
            "config/read",
            json!({"cwd": reader_cwd, "includeLayers": true}),
        )
        .await
        .map_err(|error| {
            contextual_error(
                error,
                ErrorCode::NativeScopeUnverified,
                "Codex native store selection could not be verified",
            )
        })?;
    let requirements = client
        .call_unbounded("configRequirements/read", json!({}))
        .await
        .map_err(|error| {
            contextual_error(
                error,
                ErrorCode::NativeScopeUnverified,
                "Codex native store selection could not be verified",
            )
        })?;
    ensure_store_pin_supported(&config, &requirements)?;
    let selection = {
        let config: NativeDiscoveryConfigReadResponse =
            serde_json::from_value(config.clone()).map_err(|_| unverified_store())?;
        select_store(&config, environment, Path::new(reported_home), reader_cwd)?
    };
    let reported_home = reported_home.to_owned();
    let verify = tokio::task::spawn_blocking(move || verify_store(&reported_home, &selection));
    let store = verify.await.map_err(|_| unverified_store())??;
    Ok((store, config))
}

pub(crate) fn pinned_launch(launch: &NativeLaunch, root: &Path) -> Result<NativeLaunch> {
    let root = root.to_str().ok_or_else(unverified_store)?;
    // serde_json emits escapes valid in a TOML basic string; argv goes directly
    // to Codex, never through a shell. Pin before process-scoped store creation.
    let quoted =
        serde_json::to_string(&eliot_core::display_path(root)).map_err(|_| unverified_store())?;
    let mut args = vec![
        OsString::from("-c"),
        OsString::from(format!("sqlite_home={quoted}")),
    ];
    args.extend(launch.args.iter().cloned());
    Ok(NativeLaunch {
        program: launch.program.clone(),
        args,
        cwd: launch.cwd.clone(),
        environment: launch.environment.clone(),
    })
}

fn validate_pin(home: &Path, root: &Path, pinned: &StoreContext) -> Result<()> {
    // Requirements/managed config outrank CLI overrides. An absent sessionFlags
    // origin or another effective root is not proof that this process honored the pin.
    if !pinned.pin_verified || home != pinned.home() || root != pinned.root() {
        return Err(unverified_store());
    }
    Ok(())
}

async fn read_page(
    client: &NativeClient,
    params: &DiscoverParams,
    cursor: Option<&Cursor>,
    binding: &str,
    store: &StoreContext,
    secrets: &[String],
) -> Result<Value> {
    // Scope and cursor remain bound to the original selection, not the forced
    // query process's synthetic sessionFlags layer.
    let scope = &store.scope;
    let source_revision = inventory_revision(store.root())?;
    if cursor.is_some_and(|cursor| cursor.source_revision != source_revision) {
        return Err(inventory_changed());
    }

    let query = NativeThreadListParams {
        cursor: cursor.map(|cursor| cursor.native_cursor.clone()),
        limit: params.limit as u32,
        sort_key: "updated_at".to_owned(),
        sort_direction: "desc".to_owned(),
        source_kinds: SOURCE_KINDS.to_vec(),
        model_providers: Vec::new(),
        archived: params.archived,
        use_state_db_only: true,
    };
    let response = client
        .call_unbounded(
            "thread/list",
            serde_json::to_value(query).map_err(|_| invalid_page())?,
        )
        .await
        .map_err(|error| {
            contextual_error(
                error,
                ErrorCode::NativeReadback,
                "Codex discovery thread/list failed",
            )
        })?;
    let observed_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok());
    if inventory_revision(store.root())? != source_revision {
        return Err(inventory_changed());
    }
    reject_secrets(&response, secrets)?;
    let page: NativeThreadListResponse =
        serde_json::from_value(response).map_err(|_| invalid_page())?;
    if page.data.len() > params.limit {
        return Err(invalid_page());
    }
    let mut ids = HashSet::with_capacity(page.data.len());
    let mut subjects = Vec::with_capacity(page.data.len());
    for thread in page.data {
        if !ids.insert(thread.id.clone()) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Codex discovery page repeats a native reference",
            ));
        }
        let subject = DiscoverSubject {
            workspace: None,
            custody: Some(DiscoverCustody::Unknown),
            ..project_subject(thread)?
        };
        if encoded_len(&subject)? > MAX_EVENT_BYTES {
            return Err(too_large());
        }
        subjects.push(subject);
    }
    let complete = page.next_cursor.is_none();
    let next_cursor = if let Some(next) = page.next_cursor {
        check_text(&next, MAX_NATIVE_CURSOR_BYTES, true)?;
        if cursor.is_some_and(|cursor| cursor.native_cursor == next) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Codex discovery cursor did not advance",
            ));
        }
        let encoded = format!(
            "{CURSOR_PREFIX}{}",
            serde_json::to_string(&Cursor {
                version: 2,
                native_scope: scope.clone(),
                binding: binding.to_owned(),
                store_binding: store.binding.clone(),
                source_revision,
                native_cursor: next,
            })
            .map_err(|_| invalid_page())?
        );
        if encoded.len() > MAX_CURSOR_BYTES {
            return Err(too_large());
        }
        Some(encoded)
    } else {
        None
    };
    let value = serde_json::to_value(DiscoverPage {
        harness: "codex".to_owned(),
        native_scope: scope.clone(),
        observed_at,
        subjects,
        next_cursor,
        coverage: DiscoverCoverage {
            kind: "state_db_only".to_owned(),
            complete,
        },
    })
    .map_err(|_| invalid_page())?;
    reject_secrets(&value, secrets)?;
    if encoded_len(&value)? > MAX_DISCOVER_PAGE_BYTES {
        return Err(too_large());
    }
    Ok(value)
}

fn inventory_revision(root: &Path) -> Result<String> {
    // Codex's native list cursor is a keyset position. Between queries the
    // index can receive new writes in the main file, WAL, or rollback journal.
    // Only stat these known files. An empty sidecar can come from reader startup.
    let names = [STATE_DB, "state_5.sqlite-wal", "state_5.sqlite-journal"];
    let mut files = Vec::with_capacity(names.len());
    for name in names {
        let metadata = match std::fs::symlink_metadata(root.join(name)) {
            Ok(metadata) if metadata.is_file() => metadata,
            Err(error) if name != STATE_DB && error.kind() == std::io::ErrorKind::NotFound => {
                continue;
            }
            _ => return Err(unverified_store()),
        };
        if name != STATE_DB && metadata.len() == 0 {
            continue;
        }
        let modified = metadata.modified().map_err(|_| unverified_store())?;
        files.push((name, metadata.len(), modified, metadata.created().ok()));
    }
    fingerprint(serde_json::to_value(files).map_err(|_| unverified_store())?)
}

pub(crate) fn project_subject(thread: NativeDiscoveryThread) -> Result<DiscoverSubject> {
    check_text(&thread.id, MAX_REFERENCE_BYTES, true)?;
    check_text(&thread.cwd, MAX_TEXT_BYTES, false)?;
    Ok(DiscoverSubject {
        native_ref: thread.id,
        workspace: (!thread.cwd.is_empty()).then_some(thread.cwd),
        state: observed_state(thread.status).to_owned(),
        created_at: Some(milliseconds(thread.created_at)?),
        updated_at: Some(milliseconds(thread.updated_at)?),
        source: Some(source_label(&thread.source).to_owned()),
        ephemeral: Some(thread.ephemeral),
        custody: None,
    })
}

fn select_store(
    config: &NativeDiscoveryConfigReadResponse,
    environment: &Value,
    codex_home: &Path,
    reader_cwd: &Path,
) -> Result<StoreSelection> {
    if !codex_home.is_absolute() || !reader_cwd.is_absolute() {
        return Err(unverified_store());
    }
    let origin = config.origins.get("sqlite_home").cloned();
    let effective = config.config.as_object().ok_or_else(unverified_store)?;
    let configured = match effective.get("sqlite_home") {
        // Native resolves config paths against their layer, not the reader cwd.
        Some(Value::String(path)) if Path::new(path).is_absolute() && !path.contains('\0') => {
            Some(path.clone())
        }
        Some(Value::Null) if origin.is_none() => None,
        _ => return Err(unverified_store()),
    };
    let environment = sqlite_environment(environment, cfg!(windows))?;
    let root = match configured.as_deref().or(environment.as_deref()) {
        Some(raw) => {
            check_text(raw, MAX_TEXT_BYTES, true).map_err(|_| unverified_store())?;
            let path = Path::new(raw);
            // Native expands home and normalizes '..' lexically before filesystem
            // resolution. Do not substitute a potentially different canonical path.
            if raw == "~"
                || raw.starts_with("~/")
                || cfg!(windows) && raw.starts_with("~\\")
                || path.components().any(|part| part == Component::ParentDir)
            {
                return Err(unverified_store());
            }
            if path.is_absolute() {
                path.to_owned()
            } else if path.has_root()
                || path
                    .components()
                    .any(|part| matches!(part, Component::Prefix(_)))
            {
                return Err(unverified_store());
            } else {
                reader_cwd.join(path)
            }
        }
        None => codex_home.to_owned(),
    };
    Ok(StoreSelection {
        configured,
        origin,
        environment,
        root,
    })
}

fn sqlite_environment(environment: &Value, windows: bool) -> Result<Option<String>> {
    let environment = environment.as_object().ok_or_else(unverified_store)?;
    let mut matches = environment.iter().filter(|(name, _)| {
        if windows {
            name.eq_ignore_ascii_case("CODEX_SQLITE_HOME")
        } else {
            name.as_str() == "CODEX_SQLITE_HOME"
        }
    });
    let Some((_, value)) = matches.next() else {
        return Ok(None);
    };
    if matches.next().is_some() {
        return Err(unverified_store());
    }
    let raw = value.as_str().ok_or_else(unverified_store)?;
    // Pinned core/src/config/mod.rs:272-281 passes the trimmed value, not raw.
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        Ok(None)
    } else {
        Ok(Some(trimmed.to_owned()))
    }
}

fn verify_store(reported_home: &str, selection: &StoreSelection) -> Result<StoreContext> {
    fn canonical_directory(path: &Path) -> Result<PathBuf> {
        let path = path.canonicalize().map_err(|_| unverified_store())?;
        if !path.is_absolute() || !path.is_dir() {
            return Err(unverified_store());
        }
        Ok(path)
    }
    let home = canonical_directory(Path::new(reported_home))?;
    let root = canonical_directory(&selection.root)?;
    // The home scope derives from the same canonical representation archive
    // uses: the canonical home directory string, never the reported spelling
    // (a `~/.codex` symlink reports one spelling and canonicalizes to
    // another). Separate-root digests already hash the canonical pair.
    let canonical_home = home.to_str().ok_or_else(unverified_store)?;
    let scope = store_scope(canonical_home, &home, &root)?;
    let binding = fingerprint(json!({
        "domain": "eliot/codex/discovery/store-selection/v1",
        "home": home.to_str().ok_or_else(unverified_store)?,
        "store": root.to_str().ok_or_else(unverified_store)?,
        "selection": selection,
    }))?;
    let pin_verified = selection.configured.is_some()
        && selection
            .origin
            .as_ref()
            .and_then(|origin| origin.pointer("/name/type"))
            .and_then(Value::as_str)
            == Some("sessionFlags");
    Ok(StoreContext {
        scope,
        binding,
        home,
        root,
        pin_verified,
    })
}

/// Canonical home-plus-SQLite-root scope shared by admission, controlled
/// startup, observation and archive: the plain Codex-home scope over the
/// canonical home string when both canonical directories match, else the
/// pinned `codex-store:v1:` digest over the canonical home and root. Store
/// pin verification stays with the callers; this only names the scope the
/// frozen binding must carry.
pub(crate) fn store_scope(canonical_home: &str, home: &Path, root: &Path) -> Result<String> {
    if home == root {
        return Ok(native_scope(canonical_home));
    }
    Ok(format!(
        "codex-store:v1:{}",
        fingerprint(json!({
            "domain": "eliot/codex/discovery/store-scope/v1",
            "home": home.to_str().ok_or_else(unverified_store)?,
            "store": root.to_str().ok_or_else(unverified_store)?,
        }))?
    ))
}

fn validate_store(
    scope: Option<&str>,
    cursor: Option<&Cursor>,
    store: &StoreContext,
) -> Result<()> {
    if scope.is_some_and(|scope| scope != store.scope())
        || cursor.is_some_and(|cursor| {
            cursor.native_scope != store.scope() || cursor.store_binding != store.binding()
        })
    {
        return Err(cursor_mismatch());
    }
    Ok(())
}

fn request_binding(
    profile: &Value,
    target_environment: &Value,
    archived: bool,
    limit: usize,
) -> Result<String> {
    let context = json!({
        "profile": profile,
        // Resolved environment values contribute only to the digest, never the cursor payload.
        "target_environment": target_environment,
        "method": "thread/list",
        "sortKey": "updated_at",
        "sortDirection": "desc",
        "sourceKinds": SOURCE_KINDS,
        "modelProviders": [],
        "archived": archived,
        "useStateDbOnly": true,
        // Native cursor stability across page-size changes is not assumed.
        "limit": limit,
    });
    fingerprint(context)
}

pub(crate) fn fingerprint(context: Value) -> Result<String> {
    Ok(canonical_json_sha256(&context)
        .map_err(|_| invalid_page())?
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

fn decode_cursor(raw: Option<&str>, binding: &str, scope: Option<&str>) -> Result<Option<Cursor>> {
    let Some(raw) = raw else { return Ok(None) };
    if raw.len() > MAX_CURSOR_BYTES {
        return Err(too_large());
    }
    let cursor: Cursor = serde_json::from_str(
        raw.strip_prefix(CURSOR_PREFIX)
            .ok_or_else(cursor_mismatch)?,
    )
    .map_err(|_| cursor_mismatch())?;
    check_text(&cursor.native_scope, MAX_REFERENCE_BYTES, true)?;
    check_text(&cursor.native_cursor, MAX_NATIVE_CURSOR_BYTES, true)?;
    if [&cursor.store_binding, &cursor.source_revision]
        .into_iter()
        .any(|digest| digest.len() != 64 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()))
        || cursor.version != 2
        || cursor.binding != binding
        || scope.is_some_and(|scope| scope != cursor.native_scope)
    {
        return Err(cursor_mismatch());
    }
    Ok(Some(cursor))
}

fn observed_state(status: NativeDiscoveryStatus) -> &'static str {
    match status {
        NativeDiscoveryStatus::Idle => "idle",
        NativeDiscoveryStatus::Active { active_flags } => {
            if active_flags
                .iter()
                .any(|flag| !matches!(flag.as_str(), "waitingOnApproval" | "waitingOnUserInput"))
            {
                "unknown"
            } else if active_flags.is_empty() {
                "busy"
            } else {
                "waiting"
            }
        }
        // Reader-local unloaded/error state is never external stop evidence.
        _ => "unknown",
    }
}

fn source_label(source: &Value) -> &'static str {
    match source.as_str() {
        Some("cli") => return "cli",
        Some("vscode") => return "vscode",
        Some("exec") => return "exec",
        Some("appServer") => return "appServer",
        Some("unknown") => return "unknown",
        _ => {}
    }
    if let Some(subagent) = source.get("subAgent") {
        return match subagent.as_str() {
            Some("review") => "subAgentReview",
            Some("compact") => "subAgentCompact",
            _ if subagent.get("thread_spawn").is_some() => "subAgentThreadSpawn",
            _ if subagent.get("other").is_some() => "subAgentOther",
            _ => "subAgent",
        };
    }
    "unknown"
}

pub(crate) fn milliseconds(seconds: i64) -> Result<i64> {
    seconds.checked_mul(1000).ok_or_else(invalid_page)
}

pub(crate) fn reject_secrets(value: &Value, secrets: &[String]) -> Result<()> {
    if SecretPolicy::new(secrets.iter().cloned()).contains_value(value) {
        return Err(Error::new(
            ErrorCode::SecretInPayload,
            "Codex discovery response contains a known secret",
        ));
    }
    Ok(())
}

async fn finish_drainer(task: Option<JoinHandle<()>>, deadline: Instant) -> bool {
    let Some(mut task) = task else { return true };
    if task.is_finished() {
        return task.await.is_ok();
    }
    match timeout_at(deadline, &mut task).await {
        Ok(result) => result.is_ok(),
        Err(_) => {
            task.abort();
            let _ = task.await;
            false
        }
    }
}

fn check_text(value: &str, max: usize, nonempty: bool) -> Result<()> {
    if value.len() > max {
        return Err(too_large());
    }
    if value.contains('\0') || nonempty && value.trim().is_empty() {
        return Err(invalid_page());
    }
    Ok(())
}

fn encoded_len(value: &impl Serialize) -> Result<usize> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| invalid_page())
}

fn cursor_mismatch() -> Error {
    Error::new(
        ErrorCode::CursorMismatch,
        "Codex discovery cursor does not match its profile, environment, store, scope or query",
    )
}

fn inventory_changed() -> Error {
    Error::new(
        ErrorCode::CursorMismatch,
        "Codex session inventory changed; refresh from the first page",
    )
}

fn unverified_store() -> Error {
    Error::new(
        ErrorCode::NativeScopeUnverified,
        "Codex discovery could not verify its effective home and SQLite store",
    )
}

fn invalid_page() -> Error {
    Error::new(
        ErrorCode::SourceIntegrity,
        "Codex discovery metadata does not match the installed schema",
    )
}

fn too_large() -> Error {
    Error::new(
        ErrorCode::FrameTooLarge,
        "Codex discovery metadata exceeds its bound",
    )
}

pub(crate) fn quota_observation(
    notification: &Value,
    observed_at_ms: i64,
) -> Option<eliot_core::api::harness::QuotaObservation> {
    use eliot_core::api::harness::{QuotaObservation, QuotaWindow};
    let details = project_rate_limits(notification).ok()?;
    let rates = &details["rateLimits"];
    // A notification describes one limit snapshot, not the reader's exact
    // model table. Only the account bucket identifies these two windows.
    if rates.get("normalModelSlug").is_some()
        || rates
            .get("limitId")
            .is_some_and(|id| id.as_str() != Some("codex"))
    {
        return None;
    }
    let mut windows = Vec::new();
    for (key, label) in [("primary", "Primary"), ("secondary", "Secondary")] {
        if let Some(window) = rates.get(key) {
            let resets_at_ms = match window.get("resetsAt") {
                Some(value) => Some(value.as_i64()?.checked_mul(1_000)?),
                None => None,
            };
            windows.push(QuotaWindow {
                label: label.to_owned(),
                used_percent: window["usedPercent"].as_f64()?,
                resets_at_ms,
                window_duration_mins: window["windowDurationMins"].as_i64(),
            });
        }
    }
    let observation = QuotaObservation {
        observed_at_ms,
        windows,
    };
    observation.validate().ok()?;
    Some(observation)
}

pub(crate) fn quota_evidence(details: &Value, model: Option<&str>) -> Option<QuotaEvidence> {
    let rates = details
        .get("rateLimits")
        .filter(|rates| rates.is_object())?;
    let model_limits = details.get("rateLimitsByLimitId");
    let credits = &rates["credits"];
    Some(QuotaEvidence::Tiered(TieredQuotaWindows {
        account: quota_window_pair(rates),
        model: model
            .and_then(|model| model_limits?.get(model))
            .map(quota_window_pair),
        model_limits_reported: model_limits.is_some_and(|limits| match limits {
            Value::Null => false,
            Value::Object(limits) => !limits.is_empty(),
            _ => true,
        }),
        spend_control_reached: rates["spendControlReached"].as_bool() == Some(true),
        limit_reached: rates
            .get("rateLimitReachedType")
            .is_some_and(|value| !value.is_null()),
        remaining_percent: rates["individualLimit"]["remainingPercent"].as_i64(),
        credits_present: credits["unlimited"].as_bool() == Some(true)
            || credits["hasCredits"].as_bool() == Some(true),
        ordinary_usage_allowed: details["ordinaryUsageAllowed"].as_bool() == Some(true),
    }))
}

fn quota_window_pair(rates: &Value) -> [QuotaWindowFacts; 2] {
    ["primary", "secondary"].map(|key| window_facts(&rates[key]))
}

pub(crate) fn quota_usage_windows(details: &Value, now: i64) -> Vec<QuotaWindowBounds> {
    let rates = &details["rateLimits"];
    [("primary", "Primary"), ("secondary", "Secondary")]
        .into_iter()
        .filter_map(|(key, label)| usage_bound(label, &rates[key], None, now))
        .collect()
}

/// Check raw replies to `config/read` with `includeLayers: true` and the actual
/// absolute reader cwd, and to `configRequirements/read` with empty params.
///
/// Call for both the selector probe and the pinned query reader. The caller must
/// still verify the query's home, canonical root and session-flags origin before
/// listing. These reloadable snapshots do not attest the process's startup store:
/// transient managed overrides between startup and readback remain unsupported.
/// Behavior reference: Codex 979011409de0a60b52f179721948e65531d26144,
/// `config/src/config_layer_source.rs:33-49` and `core/src/config/requirements.rs:13-100`.
/// Exact requirements replace CLI values with a warning; legacy file/MDM layers
/// also outrank session flags. No vendor implementation is copied here.
fn ensure_store_pin_supported(config_read: &Value, requirements_read: &Value) -> Result<()> {
    let config = config_read
        .get("config")
        .and_then(Value::as_object)
        .ok_or_else(unverified)?;
    if !matches!(
        config.get("sqlite_home"),
        Some(Value::Null | Value::String(_))
    ) {
        return Err(unverified());
    }
    let origins = config_read
        .get("origins")
        .and_then(Value::as_object)
        .ok_or_else(unverified)?;
    let layers = config_read
        .get("layers")
        .and_then(Value::as_array)
        .filter(|layers| !layers.is_empty())
        .ok_or_else(unverified)?;

    // Pinned config_processor.rs:569 maps the exact requirement, and v2/config.rs
    // serializes sqliteHome without skip_serializing_if. Missing is not None.
    match requirements_read.get("requirements") {
        Some(Value::Null) => {}
        Some(Value::Object(requirements))
            if requirements.get("sqliteHome") == Some(&Value::Null) => {}
        _ => return Err(unverified()),
    }

    for layer in layers {
        let higher = higher_than_pin(layer)?;
        if !layer.get("config").is_some_and(Value::is_object) {
            return Err(unverified());
        }
        let active = match layer.get("disabledReason") {
            None | Some(Value::Null) => true,
            Some(Value::String(_)) => false,
            _ => return Err(unverified()),
        };
        // Reject even an empty active legacy layer: its source can replace the
        // pin if it acquires sqlite_home before the query process starts.
        if active && higher {
            return Err(unverified());
        }
    }
    if let Some(origin) = origins.get("sqlite_home")
        && higher_than_pin(origin)?
    {
        return Err(unverified());
    }
    Ok(())
}

fn higher_than_pin(metadata: &Value) -> Result<bool> {
    if metadata
        .get("version")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        return Err(unverified());
    }
    match metadata.pointer("/name/type").and_then(Value::as_str) {
        Some("legacyManagedConfigTomlFromFile" | "legacyManagedConfigTomlFromMdm") => Ok(true),
        // MDM/enterprise config layers are below session flags (0/15 < 30).
        // Their separate exact requirements were checked above.
        Some(
            "packagedDefaults" | "mdm" | "system" | "enterpriseManaged" | "user" | "project"
            | "sessionFlags",
        ) => Ok(false),
        _ => Err(unverified()),
    }
}

fn unverified() -> Error {
    Error::new(
        ErrorCode::NativeScopeUnverified,
        "Codex store pin policy is unverified or unsupported",
    )
}
