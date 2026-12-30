//! First-use profile and route seeding through the unified settings writer.

use crate::harness_capabilities::HarnessCapabilities;
use eliot_core::{
    Result, SecretPolicy,
    api::{SUPPORTED_HARNESSES, SettingsReadResponse, SettingsSection},
};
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
            let store = store.readers().snapshot()?;
            bootstrap_needed(snapshot.into_response(&store)?)
        };
        let profiles = if needs {
            let deadline = std::time::Instant::now() + crate::adhoc::discovery_budget();
            crate::adhoc::blocking_discovery(deadline, move || installed_default_profiles(deadline))
                .await?
        } else {
            serde_json::Map::new()
        };

        let snapshot = settings::read_snapshot(data_root, Some(&[Profiles, Routing]), policy)?;
        let _publication = store.settings.write().await;
        ensure_bootstrap_settings(data_root, store, policy, profiles, snapshot).await?;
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

async fn ensure_bootstrap_settings(
    data_root: &Path,
    store: &crate::rpc_latency::StoreLock,
    policy: &SecretPolicy,
    profiles: serde_json::Map<String, Value>,
    snapshot: crate::config::settings::SettingsSnapshot,
) -> Result<()> {
    use crate::config::settings::{self, SettingsAuthor};
    let read = store.read(|reader| snapshot.into_response(reader))?;
    let sections = bootstrap_sections(&read, profiles);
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
    )
    .await?;
    Ok(())
}

fn bootstrap_sections(
    read: &SettingsReadResponse,
    mut profiles: serde_json::Map<String, Value>,
) -> BTreeMap<SettingsSection, Value> {
    use SettingsSection::{Profiles, Routing};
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
        profile_names.sort_unstable();
        // Every installed profile can take the default route. Give each
        // the other installed profiles in that same ordinary name order.
        for (manager, profile) in &mut profiles {
            profile["child_profiles"] = json!(bootstrap_worker_profiles(&profile_names, manager));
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
        let workers = bootstrap_worker_profiles(&profile_names, &profile_names[0]);
        // With only one installed harness the inherited profile still works.
        let workers = if workers.is_empty() {
            vec![profile_names[0].clone()]
        } else {
            workers
        };
        let mut routing = current_routing.clone();
        routing["default"] = json!(profile_names);
        if routing.get("worker").is_none() {
            routing["worker"] = json!(workers);
        }
        sections.insert(Routing, routing);
    }

    sections
}

/// A manager's workers in ordinary profile name order.
fn bootstrap_worker_profiles(names: &[String], manager: &str) -> Vec<String> {
    names
        .iter()
        .filter(|name| name.as_str() != manager)
        .cloned()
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

#[cfg(test)]
mod bootstrap_tests {
    use super::*;
    use SettingsSection::{Profiles, Routing};

    fn read() -> SettingsReadResponse {
        SettingsReadResponse {
            revision: None,
            sections: BTreeMap::new(),
            issues: vec![],
            warnings: vec![],
            restart_required: vec![],
            history: vec![],
        }
    }

    fn installed(names: &[&str]) -> serde_json::Map<String, Value> {
        names
            .iter()
            .map(|name| {
                (
                    (*name).into(),
                    json!({
                        "harness": name, "mcp": "inherit"
                    }),
                )
            })
            .collect()
    }

    #[test]
    fn bootstrap_uses_all_installed_profiles_in_name_order_without_deny() {
        let expected = ["alpha", "bravo", "charlie", "delta", "echo"];
        let sections = bootstrap_sections(
            &read(),
            installed(&["delta", "charlie", "alpha", "echo", "bravo"]),
        );
        assert_eq!(sections[&Routing]["default"], json!(expected));
        assert_eq!(sections[&Routing]["worker"], json!(&expected[1..]));
        for manager in expected {
            let profile = &sections[&Profiles][manager];
            assert_eq!(profile["control"], "tree");
            assert_eq!(profile["mcp"], "inherit");
            assert!(profile.get("native_subagents").is_none());
            let workers: Vec<_> = expected
                .into_iter()
                .filter(|name| *name != manager)
                .collect();
            assert_eq!(profile["child_profiles"], json!(workers));
        }
    }

    #[test]
    fn bootstrap_keeps_the_single_worker_fallback_and_existing_settings() {
        assert!(bootstrap_sections(&read(), Default::default()).is_empty());
        let sections = bootstrap_sections(&read(), installed(&["echo"]));
        assert_eq!(
            sections[&Routing],
            json!({"default":["echo"],"worker":["echo"]})
        );
        assert_eq!(sections[&Profiles]["echo"]["child_profiles"], json!([]));

        let mut existing = read();
        existing.revision = Some("existing-revision".into());
        existing.sections = sections;
        existing.sections.get_mut(&Profiles).unwrap()["echo"]["native_subagents"] = json!("deny");
        assert!(bootstrap_sections(&existing, installed(&["delta"])).is_empty());

        let mut routing_only = read();
        routing_only
            .sections
            .insert(Routing, json!({"default":[],"worker":["owner-choice"]}));
        let filled = bootstrap_sections(&routing_only, installed(&["echo"]));
        assert_eq!(filled[&Routing]["worker"], json!(["owner-choice"]));
    }
}
