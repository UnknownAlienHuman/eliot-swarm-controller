//! Short-lived Codex metadata readers, using the same app-server handshake as workers.
use crate::{
    host::native_scope,
    native::{NativeClient, NativeFrame, NativeLaunch, NativeProcess, types::*},
};
use eliot_core::{
    Error, ErrorCode, NativeStoreBinding, Result, SecretPolicy,
    api::{
        DiscoverCoverage, DiscoverCustody, DiscoverPage, DiscoverSubject,
        harness::{QuotaEvidence, QuotaWindowBounds, QuotaWindowFacts, TieredQuotaWindows},
    },
};
use eliot_plugin::{
    DiscoverParams,
    quota::projection::{usage_bound, window_facts},
    session::decode,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use tokio::time::Instant;

pub(crate) async fn initialize(client: &NativeClient) -> Result<NativeInitializeResponse> {
    let response = client
        .call_unbounded(
            "initialize",
            json!({
                "clientInfo":{"name":"eliot","version":env!("CARGO_PKG_VERSION")},
                "capabilities":{"experimentalApi":true}
            }),
        )
        .await?;
    client.notify_unbounded("initialized", None).await?;
    decode(&response, "Invalid Codex initialize response")
}

pub(crate) struct Reader {
    process: NativeProcess,
    pub client: NativeClient,
    pub home: String,
}
impl Reader {
    pub async fn open(launch: NativeLaunch, secrets: &[String]) -> Result<Self> {
        let process = NativeProcess::spawn(launch, SecretPolicy::new(secrets.iter())).await?;
        let client = process.client();
        let home = initialize(&client).await?.codex_home;
        Ok(Self {
            process,
            client,
            home,
        })
    }
    pub async fn finish(mut self) -> Result<Vec<String>> {
        let until = Instant::now() + Duration::from_secs(5);
        self.process.terminate(false, until).await?;
        self.process.await_output_drained(until).await?;
        let mut frames = self.process.take_frames()?;
        let mut deleted = Vec::new();
        while let Some(frame) = frames.try_recv() {
            if let NativeFrame::Notification { method, params } = frame
                && method == "thread/deleted"
                && let Some(id) = params["threadId"].as_str()
            {
                deleted.push(id.to_owned());
            }
        }
        Ok(deleted)
    }
    pub async fn config(&self, cwd: &Path) -> Result<Value> {
        let response = self
            .client
            .call_unbounded("config/read", json!({"cwd":cwd}))
            .await?;
        Ok(response["config"].clone())
    }
    pub fn store(&self, config: &Value, env: &Value, cwd: &Path) -> Result<NativeStoreBinding> {
        let canonical = |path: &Path| {
            path.canonicalize()
                .map_err(|e| Error::new(ErrorCode::NativeScopeUnverified, e.to_string()))
        };
        let home = canonical(Path::new(&self.home))?;
        let root = match config["sqlite_home"]
            .as_str()
            .or_else(|| env["CODEX_SQLITE_HOME"].as_str())
        {
            Some(root) => canonical(&cwd.join(root))?,
            None => home.clone(),
        };
        let home = home.to_string_lossy().into_owned();
        let root = root.to_string_lossy().into_owned();
        // Scope is the stable key of existing sessions, including split SQLite homes.
        let native_scope = if home == root {
            native_scope(&home)
        } else {
            format!(
                "codex-store:v1:{}",
                fingerprint(
                    json!({"domain":"eliot/codex/discovery/store-scope/v1","home":home,"store":root})
                )?
            )
        };
        Ok(NativeStoreBinding {
            home,
            root,
            native_scope,
        })
    }
}

pub(crate) fn pinned_launch(launch: &NativeLaunch, root: &Path) -> Result<NativeLaunch> {
    let mut launch = launch.clone();
    let root = eliot_core::display_path(
        root.to_str()
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "Invalid Codex store path"))?,
    );
    launch.args.splice(
        ..0,
        ["-c".into(), format!("sqlite_home={}", json!(root)).into()],
    );
    Ok(launch)
}

pub(crate) fn pinned_launch_for_binding(
    launch: &NativeLaunch,
    binding: &NativeStoreBinding,
) -> Result<NativeLaunch> {
    let mut launch = pinned_launch(launch, Path::new(&binding.root))?;
    for (key, path) in [
        ("CODEX_HOME", &binding.home),
        ("CODEX_SQLITE_HOME", &binding.root),
    ] {
        launch
            .environment
            .retain(|(name, _)| !name.eq_ignore_ascii_case(std::ffi::OsStr::new(key)));
        launch
            .environment
            .push((key.into(), eliot_core::display_path(path).into()));
    }
    Ok(launch)
}

#[derive(Serialize, Deserialize)]
pub(crate) struct EffectiveMcpSurface {
    pub servers: Vec<crate::mcp::EffectiveMcpServer>,
    pub plugins: Vec<crate::mcp::EffectiveMcpPlugin>,
}
pub(crate) fn surface(config: &Value) -> EffectiveMcpSurface {
    let servers = config["mcp_servers"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, s)| crate::mcp::EffectiveMcpServer {
            name: name.clone(),
            command: s["command"].as_str().map(str::to_owned),
            url: s["url"].as_str().map(str::to_owned),
            args: serde_json::from_value(s["args"].clone()).ok(),
        })
        .collect();
    let plugins = config["plugins"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(id, p)| crate::mcp::EffectiveMcpPlugin {
            id: id.clone(),
            enabled: p["enabled"] == true,
        })
        .collect();
    EffectiveMcpSurface { servers, plugins }
}
pub(crate) async fn collect_model_pages(client: &NativeClient) -> Result<Vec<NativeModelEntry>> {
    let mut models = Vec::new();
    let mut cursor = None;
    loop {
        let reply = client
            .call_unbounded(
                "model/list",
                json!({"cursor":cursor,"limit":100,"includeHidden":true}),
            )
            .await?;
        let page: NativeModelListResponse = decode(&reply, "Invalid Codex model list")?;
        models.extend(page.data);
        cursor = page.next_cursor;
        if cursor.is_none() {
            return Ok(models);
        }
    }
}

pub(crate) async fn quota(client: &NativeClient) -> Result<Value> {
    let mut rates = client
        .call_unbounded("account/rateLimits/read", json!({}))
        .await?;
    if let Some(fields) = rates.as_object_mut() {
        fields.retain(|k, _| {
            matches!(
                k.as_str(),
                "rateLimits"
                    | "rateLimitsByLimitId"
                    | "rateLimitResetCredits"
                    | "ordinaryUsageAllowed"
            )
        });
    }
    if let Ok(usage) = client.call_unbounded("account/usage/read", json!({})).await
        && let Some(summary) = usage["summary"].as_object()
    {
        let mut tokens = json!({});
        for key in [
            "lifetimeTokens",
            "currentStreakDays",
            "longestStreakDays",
            "peakDailyTokens",
            "longestRunningTurnSec",
        ] {
            if let Some(value) = summary.get(key).and_then(Value::as_u64) {
                tokens[key] = json!(value);
            }
        }
        if let Some(days) = usage["dailyUsageBuckets"].as_array() {
            // Full account history can crowd the rate limits out of the 8 KiB quota reply.
            let recent = &days[days.len().saturating_sub(31)..];
            tokens["dailyUsageBuckets"] = json!(
                recent
                    .iter()
                    .map(|d| json!({"startDate":d["startDate"],"tokens":d["tokens"]}))
                    .collect::<Vec<_>>()
            );
        }
        rates["tokenUsage"] = tokens;
    }
    Ok(json!({"details":rates}))
}
pub(crate) async fn discover(
    client: &NativeClient,
    params: DiscoverParams,
    scope: String,
) -> Result<Value> {
    if params.native_scope.is_some_and(|s| s != scope) {
        return Err(Error::new(ErrorCode::ScopeMismatch, "Codex store changed"));
    }
    let response=client.call_unbounded("thread/list",json!({"cursor":params.cursor,"limit":params.limit,"sortKey":"updated_at","sortDirection":"desc",
    "sourceKinds":["cli","vscode","exec","appServer","subAgent","subAgentReview","subAgentCompact","subAgentThreadSpawn","subAgentOther","unknown"],
    "modelProviders":[],"archived":params.archived,"useStateDbOnly":true})).await?;
    let page: NativeThreadListResponse = decode(&response, "Invalid Codex thread list")?;
    let subjects = page
        .data
        .into_iter()
        .map(|thread| DiscoverSubject {
            native_ref: thread.id,
            workspace: None,
            custody: Some(DiscoverCustody::Unknown),
            state: observed_state(thread.status).into(),
            created_at: thread.created_at.checked_mul(1000),
            updated_at: thread.updated_at.checked_mul(1000),
            source: Some(source_label(&thread.source).into()),
            ephemeral: Some(thread.ephemeral),
        })
        .collect();
    Ok(json!(DiscoverPage {
        harness: "codex".into(),
        native_scope: scope,
        subjects,
        observed_at: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .map(|t| t.as_millis() as i64),
        coverage: DiscoverCoverage {
            kind: "state_db_only".into(),
            complete: page.next_cursor.is_none()
        },
        next_cursor: page.next_cursor
    }))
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

pub(crate) fn fingerprint(context: Value) -> Result<String> {
    let bytes = eliot_core::canonical_json_sha256(&context)
        .map_err(|_| Error::new(ErrorCode::Invalid, "Invalid native store scope"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}
pub(crate) fn quota_observation(
    notification: &Value,
    observed_at_ms: i64,
) -> Option<eliot_core::api::harness::QuotaObservation> {
    use eliot_core::api::harness::{QuotaObservation, QuotaWindow};
    let details = notification;
    let rates = &details["rateLimits"];
    // A notification describes one limit snapshot, not the reader's exact
    // model table. Only the account bucket identifies these two windows.
    if rates["normalModelSlug"].is_string()
        || rates
            .get("limitId")
            .is_some_and(|id| id.as_str() != Some("codex"))
    {
        return None;
    }
    let mut windows = Vec::new();
    for (key, label) in [("primary", "Primary"), ("secondary", "Secondary")] {
        if let Some(window) = rates.get(key).filter(|w| w.is_object()) {
            let resets_at_ms = match window.get("resetsAt").filter(|v| !v.is_null()) {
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
