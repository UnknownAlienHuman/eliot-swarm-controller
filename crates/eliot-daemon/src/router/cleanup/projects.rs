//! Owner cleanup candidates derived from the revisioned settings source.
use super::*;
use crate::config::settings;
use eliot_core::ErrorCode;
use std::io::ErrorKind;

impl Router {
    pub(super) fn project_registrations(
        &self,
        request: &CleanupPlanRequest,
    ) -> Result<Vec<CleanupCandidate>> {
        // Settings entries have no creation timestamp for a cutoff.
        if request.scope == CleanupScope::SelfTree || request.older_than.is_some() {
            return Ok(Vec::new());
        }
        let policy = self.secret_policy_snapshot();
        let snapshot = settings::read_snapshot(
            &self.inner.data_root,
            Some(&[SettingsSection::Projects]),
            &policy,
        )?;
        let store = self.inner.store.readers().snapshot()?;
        let read = snapshot.into_response(&store)?;
        let Some(revision) = &read.revision else {
            return Ok(Vec::new());
        };
        let mut items = Vec::new();
        for (id, project) in project_entries(&read)? {
            if request
                .project
                .as_ref()
                .is_some_and(|project| project != id)
            {
                continue;
            }
            let path = project_path(project)?;
            let check = check_stale_project(&store, id, path);
            let (verdict, reason) = match check {
                Ok(()) => ("safe", "project_path_missing".to_owned()),
                Err(error) => ("keep", error.code.as_str().to_owned()),
            };
            items.push(CleanupCandidate {
                artifact: ArtifactView {
                    id: eliot_core::task_revision_digest(format!("{id}:{path}").as_bytes()),
                    agent: String::new(),
                    generation: 0,
                    project: id.clone(),
                    tree: Vec::new(),
                    path: path.to_owned(),
                    kind: ArtifactKind::ProjectRegistration,
                    purpose: "Project registration".to_owned(),
                    identity: revision.clone(),
                    created_at: 0,
                    expires_at: None,
                    state: "registered".to_owned(),
                    git: None,
                },
                bytes: None,
                verdict: verdict.to_owned(),
                reason,
                detail: None,
            });
        }
        Ok(items)
    }

    pub(super) async fn remove_project(&self, item: &ArtifactView) -> Result<()> {
        let _publication = self.inner.store.settings.write().await;
        let policy = self.secret_policy_snapshot();
        let (revision, entries) = self.inner.store.read(|store| {
            let read = settings::read_internal(
                &self.inner.data_root,
                store,
                Some(&[SettingsSection::Projects]),
                &policy,
            )?;
            let mut entries = project_entries(&read)?.clone();
            let entry = entries
                .remove(&item.project)
                .ok_or_else(|| Error::new(ErrorCode::NotFound, "project missing"))?;
            if project_path(&entry)? != item.path {
                return Err(Error::new(ErrorCode::Conflict, "project path changed"));
            }
            check_stale_project(store, &item.project, &item.path)?;
            Ok((read.revision.unwrap_or_default(), entries))
        })?;
        let result = settings::remove_stale_projects(
            &self.inner.data_root,
            &self.inner.store,
            &revision,
            entries,
            std::slice::from_ref(&item.project),
            &policy,
        )
        .await;
        self.signal_task_policy();
        result
    }
}

fn project_entries(read: &SettingsReadResponse) -> Result<&serde_json::Map<String, Value>> {
    read.sections
        .get(&SettingsSection::Projects)
        .and_then(Value::as_object)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "settings projects are not an object",
            )
        })
}

fn project_path(entry: &Value) -> Result<&str> {
    entry
        .get("path")
        .and_then(Value::as_str)
        .map(str::trim)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "project registration has no path",
            )
        })
}

fn check_stale_project(store: &eliot_store::Store, id: &str, path: &str) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => {
            return Err(Error::new(
                ErrorCode::ProjectPathPresent,
                "registered checkout still exists",
            ));
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(_) => {
            return Err(Error::new(
                ErrorCode::ProjectPathUnverified,
                "checkout absence could not be verified",
            ));
        }
    }
    settings::require_project_unused(store, id, path)
}
