//! Only current problems. Do not run admission: it can reclaim disk or launch a reader.
use super::Router;
use eliot_core::{
    ErrorCode, Result,
    api::{DoctorHarnessEntry, HarnessDoctorResponse, HarnessEntry, SettingsSection},
};
use serde_json::Value;
use std::path::Path;

fn missing_project(id: &str, name: Option<&str>, path: &str) -> String {
    let folder = Path::new(path).file_name().and_then(|s| s.to_str());
    format!(
        "Project {}: folder {} is missing. Restore it or change the path in Settings > Projects.",
        name.or(folder).unwrap_or(id),
        eliot_core::display_path(path)
    )
}

impl Router {
    pub(crate) fn doctor_copy(
        root: &Path,
        store: &eliot_store::Store,
    ) -> Result<HarnessDoctorResponse> {
        let inventory =
            Self::installed_harnesses(std::time::Instant::now() + crate::adhoc::discovery_budget());
        let harnesses = Self::doctor_harnesses(store, &inventory, None)?;
        let mut issues = store_issues(root, store);
        for project in store.list_project_registrations("owner", None, super::PAGE_MAX)? {
            if crate::project_registration::missing_checkout(&project.checkout) {
                issues.push(missing_project(
                    &project.id,
                    project.name.as_deref(),
                    &project.checkout,
                ));
            }
        }
        Ok(HarnessDoctorResponse { harnesses, issues })
    }

    pub(super) fn doctor_issues(
        &self,
        store: &eliot_store::Store,
        inventory: &[HarnessEntry],
        harnesses: &[DoctorHarnessEntry],
    ) -> Result<Vec<String>> {
        let root = &self.inner.data_root;
        let policy = self.secret_policy_snapshot();
        let mut issues = store_issues(root, store);
        #[cfg(windows)]
        if inventory.iter().any(|h| {
            h.installed
                && eliot_core::api::HarnessCapabilities::of(&h.harness).windows_powershell_custody
        }) && let Err(error) = eliot_plugin::install::windows_command_path(
            &std::env::var_os("PATH").unwrap_or_default(),
            true,
        ) {
            issues.push(format!(
                "PowerShell: {}; repair PATH and restart Swarm.",
                error.message
            ));
        }
        let missing = crate::config::missing_profile_commands(root);
        for issue in self.profile_command_issues(missing, inventory) {
            let replacement = issue.replacement.map_or_else(
                || format!("install {}", issue.harness),
                |r| {
                    format!(
                        "use {} ({})",
                        r.cmd,
                        r.version.as_deref().unwrap_or("version unknown")
                    )
                },
            );
            issues.push(format!("Profile {}: {} is missing; {replacement} and remove profiles.{}.cmd in Settings > Profiles.", issue.profile, issue.configured_cmd, issue.profile));
        }
        if self.inner.store.last_write_faulted() {
            issues.push(
                "Store writes failed. Check disk space and permissions, then restart Swarm.".into(),
            );
        }
        let read = match crate::config::settings::read_internal(root, store, None, &policy) {
            Ok(read) => read,
            Err(error) => {
                issues.push(format!(
                    "{}; repair config.toml or restore it from backup.",
                    error.message
                ));
                return Ok(issues);
            }
        };
        for issue in read.issues {
            issues.push(format!(
                "{}; fix config.toml in Settings or restore it from backup.",
                issue.message
            ));
        }
        let section = |key| read.sections.get(&key).and_then(Value::as_object);
        if let Some(projects) = section(SettingsSection::Projects) {
            for (id, project) in projects {
                if let Some(path) = project["path"].as_str()
                    && crate::project_registration::missing_checkout(path)
                {
                    let name = store
                        .get_project_registration("owner", id)?
                        .and_then(|p| p.name);
                    issues.push(missing_project(id, name.as_deref(), path));
                }
            }
        }
        if let Some(routing) = section(SettingsSection::Routing) {
            for (role, candidates) in routing {
                let Some(names) = candidates.as_array() else {
                    continue;
                };
                for name in names.iter().filter_map(Value::as_str) {
                    if let Some(reason) = self.doctor_route_issue(store, harnesses, name)? {
                        issues.push(format!("[routing] {role}: {name} ({reason}); change the profile in Settings > Routing."));
                    }
                }
            }
        }
        Ok(issues)
    }

    fn doctor_route_issue(
        &self,
        store: &eliot_store::Store,
        harnesses: &[DoctorHarnessEntry],
        name: &str,
    ) -> Result<Option<String>> {
        let Ok(profile) = self.resolve_profile_cached(name) else {
            return Ok(Some("profile cannot be loaded".into()));
        };
        let Some(entry) = harnesses.iter().find(|e| profile["harness"] == e.harness) else {
            return Ok(Some("unknown harness".into()));
        };
        let harness = &entry.harness;
        if let Some(cmd) = crate::adhoc::explicit_profile_command(&profile, harness) {
            if !crate::adhoc::profile_command_exists(cmd) {
                return Ok(Some("executable missing".into()));
            }
        } else if !entry.installed || entry.failure_error.is_some() {
            return Ok(Some(format!(
                "{harness} {}",
                if entry.installed {
                    "starts fail"
                } else {
                    "not installed"
                }
            )));
        }
        if self.harness_auth_applies(harness, &profile) && store.harness_auth_held(harness)? {
            return Ok(Some("signed out".into()));
        }
        let refusal = match store.routing_refusal(name, harness, &profile) {
            Ok(reason) => reason,
            Err(error) => Some(error),
        };
        Ok(refusal
            .filter(|e| e.code != ErrorCode::CapacityUnavailable)
            .map(|e| {
                self.secret_policy_snapshot()
                    .redact_bounded(&e.message, 256)
            }))
    }
}

fn store_issues(root: &Path, store: &eliot_store::Store) -> Vec<String> {
    let mut issues = Vec::new();
    let reserve = super::disk_usage::accepted_disk_reserve(store);
    if let (Ok((free, total)), Ok(min)) = (crate::platform::disk_space(root), &reserve)
        && (free < *min || free < total / 20)
    {
        issues.push(format!("Low disk space: {} MiB free. Run swarm cleanup plan --scope all or free space on the Store volume.", free >> 20));
    }
    for result in [
        reserve.map(|_| ()),
        store.routes_definition().map(|_| ()),
        store.triggers_definition().map(|_| ()),
    ] {
        if let Err(error) = result {
            issues.push(format!(
                "{}; restore the affected definition in Settings or from backup.",
                error.message
            ));
        }
    }
    issues
}
