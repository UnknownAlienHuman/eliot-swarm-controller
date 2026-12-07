//! First-use profile and route seeding through the unified settings writer.

use crate::harness_capabilities::HarnessCapabilities;
use eliot_core::{Result, SecretPolicy, api::SUPPORTED_HARNESSES};
use eliot_store::Store;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

/// Seed installed native-default profiles and initial default/worker routes via
/// the unified settings writer. Existing profile and routing choices survive.
///
/// Startup performs no project discovery: an automatic checkout
/// registration here would resurrect a project the Owner removed on every
/// restart. Explicit registration still runs on an Owner open, an Owner
/// launch workspace, or the desktop's workspace checkout.
pub(crate) async fn ensure_hot_start(
    data_root: &Path,
    store: &crate::rpc_latency::StoreLock,
    policy: &SecretPolicy,
) -> Result<()> {
    use crate::config::settings;
    use eliot_core::api::SettingsSection::{Profiles, Routing};

    {
        let snapshot = settings::read_snapshot(data_root, Some(&[Profiles, Routing]), policy)?;
        let needs = {
            let store = store.lock().await;
            bootstrap_needed(snapshot.into_response(&store)?)
        };
        let profiles = if needs {
            let deadline = std::time::Instant::now() + crate::adhoc::DISCOVERY_BUDGET;
            crate::adhoc::blocking_discovery(deadline, move || installed_default_profiles(deadline))
                .await?
        } else {
            serde_json::Map::new()
        };

        let snapshot = settings::read_snapshot(data_root, Some(&[Profiles, Routing]), policy)?;
        let mut store = store.lock().await;
        ensure_bootstrap_settings(data_root, &mut store, policy, profiles, snapshot)?;
    }
    Ok(())
}

fn bootstrap_needed(read: eliot_core::api::SettingsReadResponse) -> bool {
    use eliot_core::api::SettingsSection::Profiles;
    read.revision.is_none()
        && read
            .sections
            .get(&Profiles)
            .and_then(Value::as_object)
            .is_none_or(serde_json::Map::is_empty)
}

fn ensure_bootstrap_settings(
    data_root: &Path,
    store: &mut Store,
    policy: &SecretPolicy,
    mut profiles: serde_json::Map<String, Value>,
    snapshot: crate::config::settings::SettingsSnapshot,
) -> Result<()> {
    use crate::config::settings::{self, SettingsAuthor};
    use eliot_core::api::SettingsSection::{Profiles, Routing};

    let read = snapshot.into_response(&*store)?;
    let current_profiles = read
        .sections
        .get(&Profiles)
        .cloned()
        .unwrap_or_else(|| json!({}));
    let current_routing = read
        .sections
        .get(&Routing)
        .cloned()
        .unwrap_or_else(|| json!({"default": []}));
    let mut sections = BTreeMap::new();
    let mut profile_names = current_profiles
        .as_object()
        .map(|profiles| profiles.keys().cloned().collect::<Vec<_>>())
        .unwrap_or_default();

    if read.revision.is_none() && profile_names.is_empty() {
        profile_names = profiles.keys().cloned().collect();
        // Each manager can take the default route, so each one delegates
        // to the other installed profiles.
        for manager in bootstrap_managers(&profile_names) {
            let workers = bootstrap_worker_profiles(&profile_names, &manager);
            let Some(profile) = profiles.get_mut(&manager) else {
                continue;
            };
            // Record an explicit denial only when this harness can enforce it.
            // A Muse or Antigravity fallback keeps the field omitted, whose
            // capability default accurately preserves its native behavior.
            let can_deny_native_subagents = profile
                .get("harness")
                .and_then(Value::as_str)
                .and_then(crate::harness_capabilities::native_subagents_policy)
                .is_some_and(|policy| policy.can_deny);
            if can_deny_native_subagents {
                profile["native_subagents"] = json!("deny");
            }
            profile["child_profiles"] = json!(workers);
            profile["control"] = json!("tree");
        }
        if !profiles.is_empty() {
            sections.insert(Profiles, Value::Object(profiles));
        }
    }

    let default_candidates = current_routing
        .get("default")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if default_candidates.is_empty()
        && current_profiles
            .as_object()
            .is_none_or(|profiles| profiles.is_empty())
        && !profile_names.is_empty()
    {
        // Routing walks this list in order, so a manager that cannot take
        // the task (quota used up, provider hold) falls through to the next.
        let candidates = bootstrap_default_candidates(&profile_names);
        let workers = bootstrap_worker_profiles(&profile_names, &candidates[0]);
        // With only one installed harness the inherited profile still works.
        let workers = if workers.is_empty() {
            vec![candidates[0].clone()]
        } else {
            workers
        };
        let mut routing = current_routing.clone();
        routing["default"] = json!(candidates);
        if routing.get("worker").is_none() {
            routing["worker"] = json!(workers);
        }
        sections.insert(Routing, routing);
    }

    if sections.is_empty() {
        return Ok(());
    }
    settings::save_internal(
        data_root,
        store,
        read.revision.as_deref(),
        &sections,
        SettingsAuthor::Bootstrap,
        false,
        policy,
    )?;
    Ok(())
}

/// The hot-start managers, in native subagent-denial preference order.
fn bootstrap_managers(names: &[String]) -> Vec<String> {
    let mut ranked: Vec<(u8, String)> = names
        .iter()
        .filter_map(|name| {
            let rank = HarnessCapabilities::of(name).manager_preference?;
            Some((rank, name.clone()))
        })
        .collect();
    ranked.sort_by_key(|(rank, _)| *rank);
    let managers: Vec<String> = ranked.into_iter().map(|(_, name)| name).collect();
    if managers.is_empty() {
        names.first().cloned().into_iter().collect()
    } else {
        managers
    }
}

/// The default routing role: the managers, then the other installed
/// profiles in name order. `names` is nonempty, so the list is too.
fn bootstrap_default_candidates(names: &[String]) -> Vec<String> {
    let mut candidates = bootstrap_managers(names);
    let rest: Vec<String> = names
        .iter()
        .filter(|name| !candidates.contains(name))
        .cloned()
        .collect();
    candidates.extend(rest);
    candidates
}

/// A manager's workers in the default routing order, so the harnesses that
/// isolate a worker's MCP surface come before Muse and Antigravity.
fn bootstrap_worker_profiles(names: &[String], manager: &str) -> Vec<String> {
    bootstrap_default_candidates(names)
        .into_iter()
        .filter(|name| name.as_str() != manager)
        .collect()
}

fn installed_default_profiles(deadline: std::time::Instant) -> serde_json::Map<String, Value> {
    let mut profiles = serde_json::Map::new();
    for harness in SUPPORTED_HARNESSES {
        let discovered = crate::adhoc::harness_installation(harness, deadline);
        if discovered.get("installed").and_then(Value::as_bool) != Some(true) {
            continue;
        }
        let mut profile = serde_json::Map::new();
        profile.insert("harness".to_owned(), Value::String((*harness).to_owned()));
        let Some(defaults) = HarnessCapabilities::of(harness).adhoc_launch else {
            continue;
        };
        profile.insert(
            "mcp".to_owned(),
            Value::from(defaults.installed_profile_mcp.as_str()),
        );
        profiles.insert((*harness).to_owned(), Value::Object(profile));
    }
    profiles
}
