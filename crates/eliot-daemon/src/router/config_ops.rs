//! Owner configuration screens' RPCs: the sanitized profile list, the
//! settings read and save, and accepted trigger configuration.
//!
//! Profiles resolve from `config.toml` at every launch admission against a
//! revision-keyed validated snapshot, so these reads report exactly what the
//! next launch will use; file validation runs once per content revision.
//! `profile.list` delegates to `config::profiles_edit`, which reuses the launch
//! parser and resolution.
use super::{Principal, Router, require_owner};
use super::{RpcParams, RpcReply};
use crate::common::now_ms;
use eliot_core::ErrorCode;
use eliot_core::api::{
    ConfigEditRequest, ConfigExtensionRequest, ConfigExtensionResponse, ConfigGetRequest,
    ConfigGetResponse,
};
use eliot_core::{
    Error, Result,
    api::{
        ProfileListRequest, RoutesEditRequest, RoutesGetRequest, RoutesGetResponse,
        SettingsReadRequest, SettingsSaveRequest, TriggersEditRequest, TriggersEditResponse,
        TriggersGetRequest, TriggersGetResponse, WorkflowEditRequest, WorkflowGetRequest,
        WorkflowGetResponse,
    },
};

impl Router {
    pub(super) async fn config_get(
        &self,
        params: RpcParams<'_, ConfigGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ConfigGetResponse>> {
        require_owner(principal)?;
        params.decode()?;
        let accepted = self
            .inner
            .store
            .read(|snapshot| snapshot.extension_config())?;
        crate::config::require_definition_safe(
            &accepted.definition,
            &self.secret_policy_snapshot(),
        )?;
        encode(accepted, "accepted extension configuration")
    }

    pub(super) async fn config_edit(
        &self,
        params: RpcParams<'_, ConfigEditRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ConfigGetResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        crate::config::require_definition_safe(
            &request.definition,
            &self.secret_policy_snapshot(),
        )?;
        let store = &self.inner.store;
        let _publication = store.settings.write().await;
        crate::config::validate_extension_environment(
            &self.inner.data_root,
            request.definition.process_profiles.values(),
        )?;
        let receipt = store.edit_extension_config(&request).await?;
        let export = store
            .read(eliot_store::Store::extension_config)
            .and_then(|accepted| {
                crate::config::settings::export_extension_config(
                    &self.inner.data_root,
                    &accepted.definition,
                )
            });
        if let Err(error) = export {
            return Err(Error::new(
                ErrorCode::Unknown,
                format!("extension configuration was accepted but export failed: {error}"),
            ));
        }
        encode(receipt, "accepted extension configuration")
    }

    pub(super) async fn config_extension(
        &self,
        params: RpcParams<'_, ConfigExtensionRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<ConfigExtensionResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        let store = self.inner.store.readers().snapshot()?;
        let accepted = store.extension_config()?;
        if accepted.config_rev != request.expected_rev {
            return Err(Error::new(
                ErrorCode::Conflict,
                "extension configuration changed before launch; rerun the command",
            ));
        }
        let mut definition = accepted.definition;
        let profile_id = definition.extensions.remove(&request.name).ok_or_else(|| {
            Error::new(
                ErrorCode::NotFound,
                "extension is absent from the accepted configuration",
            )
        })?;
        let profile = definition
            .process_profiles
            .remove(&profile_id)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "accepted extension process profile is missing",
                )
            })?;
        profile.validate_foreground()?;
        crate::config::require_definition_safe(&profile, &self.secret_policy_snapshot())?;
        crate::config::validate_extension_environment(&self.inner.data_root, [&profile])?;
        encode(
            ConfigExtensionResponse {
                config_rev: accepted.config_rev,
                name: request.name,
                profile_id,
                profile,
            },
            "extension launch projection",
        )
    }

    pub(super) async fn routes_get(
        &self,
        params: RpcParams<'_, RoutesGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<RoutesGetResponse>> {
        require_owner(principal)?;
        params.decode()?;
        encode(
            self.inner
                .store
                .read(|snapshot| snapshot.routes_definition())?,
            "accepted routes",
        )
    }

    pub(super) async fn routes_edit(
        &self,
        params: RpcParams<'_, RoutesEditRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<RoutesGetResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        crate::config::require_definition_safe(
            &request.definition,
            &self.secret_policy_snapshot(),
        )?;

        let _settings = self.inner.store.settings.read().await;
        let change = self.inner.store.edit_routes(&request).await?;
        self.publish_locked(&change.events);
        self.signal_launch_wake();
        self.signal_task_policy();
        encode(change.value, "accepted routes")
    }

    pub(super) async fn workflow_get(
        &self,
        params: RpcParams<'_, WorkflowGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<WorkflowGetResponse>> {
        require_owner(principal)?;
        params.decode()?;
        encode(
            self.inner
                .store
                .read(|snapshot| snapshot.workflow_definition())?,
            "accepted workflow",
        )
    }

    pub(super) async fn workflow_edit(
        &self,
        params: RpcParams<'_, WorkflowEditRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<WorkflowGetResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        crate::config::require_definition_safe(
            &request.definition,
            &self.secret_policy_snapshot(),
        )?;
        let response = self.inner.store.edit_workflow(&request).await?;
        self.inner.publication_wake.notify_one();
        self.signal_launch_wake();
        self.signal_task_policy();
        encode(response, "accepted workflow")
    }

    pub(super) async fn triggers_get(
        &self,
        params: RpcParams<'_, TriggersGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TriggersGetResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        let response = self
            .inner
            .store
            .read(|snapshot| snapshot.triggers_definition())?;
        request.validate_response(&response)?;
        encode(response, "accepted triggers")
    }

    pub(super) async fn triggers_edit(
        &self,
        params: RpcParams<'_, TriggersEditRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<TriggersEditResponse>> {
        require_owner(principal)?;
        let request = params.decode()?;
        request.validate()?;
        crate::config::require_definition_safe(
            &request.definition,
            &self.secret_policy_snapshot(),
        )?;
        for trigger in &request.definition.triggers {
            if let Some(cron) = &trigger.cron {
                let schedule =
                    crate::automation::schedule::parse_cron(&cron.expression, &cron.timezone)?;
                crate::automation::schedule::next_after(&schedule, now_ms())?;
            }
        }
        let response = self.inner.store.edit_triggers(&request).await?;
        request
            .validate_response(&response)
            .map_err(|error| post_write_validation("triggers.edit", error))?;
        encode(response, "accepted triggers")
    }

    fn apply_saved_log_level(data_root: &std::path::Path) {
        // Best effort: a read failure keeps the current level; the next
        // save or restart repairs it. Never fails the save itself.
        if let Ok(config) = crate::config::load_daemon_config(data_root)
            && let Ok(level) = crate::logging::LogLevel::parse(&config.log_level)
        {
            crate::logging::set_log_level(level);
        }
    }
}

/// A response produced after a mutation committed that fails local
/// validation: report `unknown`, never a pre-admission rejection code.
fn post_write_validation(what: &str, error: Error) -> Error {
    Error::new(
        ErrorCode::Unknown,
        format!("{what} applied but the response failed validation: {error}"),
    )
}

fn encode<T: serde::Serialize>(value: T, what: &str) -> Result<RpcReply<T>> {
    RpcReply::encode(value)
        .map_err(|_| Error::new(ErrorCode::Internal, format!("{what} could not be encoded")))
}

impl Router {
    pub(super) async fn profile_list(
        &self,
        params: RpcParams<'_, eliot_core::api::ProfileListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ProfileListResponse>> {
        require_owner(principal)?;
        let request: ProfileListRequest = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        let reply = crate::config::profiles_edit::list(&self.inner.data_root, &policy)?;
        request.validate_response(&reply)?;
        encode(reply, "profile list")
    }

    pub(super) async fn settings_read(
        &self,
        params: RpcParams<'_, eliot_core::api::SettingsReadRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::SettingsReadResponse>> {
        require_owner(principal)?;
        let request: SettingsReadRequest = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        // File read, parses and validation run before the Store lock; only
        // the author history is read under it.
        let snapshot = crate::config::settings::read_snapshot(
            &self.inner.data_root,
            request.sections.as_deref(),
            &policy,
        )?;
        let reply = self
            .inner
            .store
            .read(|reader| snapshot.into_response(reader))?;
        request.validate_response(&reply)?;
        encode(reply, "settings read")
    }

    pub(super) async fn settings_save(
        &self,
        params: RpcParams<'_, eliot_core::api::SettingsSaveRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::SettingsSaveResponse>> {
        require_owner(principal)?;
        let request: SettingsSaveRequest = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        // Resolve the candidate before publication, including dry runs. Keep
        // Git I/O outside the Store lock and bind its result to the source CAS.
        let projects = super::settings_repair::resolve_projects_for_save(
            &self.inner.data_root,
            &request,
            &policy,
        )
        .await?;
        let reply = self.publish_settings(&request, &policy, projects).await?;
        encode(reply, "settings save")
    }

    pub(super) async fn project_move(
        &self,
        params: RpcParams<'_, eliot_core::api::discovery::ProjectMoveRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::SettingsSaveResponse>> {
        require_owner(principal)?;
        let request: eliot_core::api::discovery::ProjectMoveRequest = params.decode()?;
        request.validate()?;
        let policy = self.secret_policy_snapshot();
        let (save, projects) = super::settings_repair::prepare_move(
            &self.inner.data_root,
            &self.inner.store,
            &request,
            &policy,
        )
        .await?;
        let reply = self
            .publish_settings(&save, &policy, Some(projects))
            .await?;
        request
            .validate_response(&reply)
            .map_err(|error| post_write_validation("project move", error))?;
        encode(reply, "project move")
    }

    async fn publish_settings(
        &self,
        request: &SettingsSaveRequest,
        policy: &eliot_core::SecretPolicy,
        projects: Option<super::settings_repair::PreparedProjects>,
    ) -> Result<eliot_core::api::SettingsSaveResponse> {
        let publication = self.inner.store.settings.write().await;
        let (reply, events, rearmed_cleanup) = super::settings_repair::save(
            &self.inner.data_root,
            &self.inner.store,
            request,
            policy,
            projects,
        )
        .await?;
        self.publish_locked(&events);
        if reply.saved
            && reply
                .changed_sections
                .contains(&eliot_core::api::SettingsSection::Projects)
        {
            self.inner.checkpoint_configuration_changed.notify_one();
        }
        if rearmed_cleanup {
            self.signal_progress();
        }
        let notices_changed = if reply.saved
            && !request.dry_run
            && request
                .sections
                .contains_key(&eliot_core::api::SettingsSection::Automation)
        {
            crate::config::load_automation_config_snapshot(&self.inner.data_root)
                .or_else(|_| {
                    crate::config::settings::automation_config_snapshot_for_settings(
                        &self.inner.data_root,
                    )
                })
                .and_then(|(revision, config)| {
                    if revision != reply.revision {
                        return Err(Error::new(
                            ErrorCode::Conflict,
                            "settings changed before the automation settings were applied",
                        ));
                    }
                    let notices = config.git_base_notices;
                    let changed = self.inner.monitoring.git_base_notice_config() != notices;
                    self.set_git_base_notice_config(notices);
                    Ok(changed)
                })
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Unknown,
                        "settings were saved but automation settings readback is uncertain",
                    )
                })?
        } else {
            false
        };
        // `[daemon] log_level` applies live: refresh it from the saved
        // file so standard/debug switches without a restart. Other daemon
        // keys still report through `restart_required`.
        if reply.saved {
            Self::apply_saved_log_level(&self.inner.data_root);
        }
        // Publication and application share the settings gate. A later
        // save cannot publish or apply a newer level before this one applies.
        drop(publication);
        // An automation save can flip automatic cleanup: re-arm the rows it
        // gates. A failed re-arm leaves them safely parked for the next
        // save or boot, so it logs instead of failing the saved reply.
        let mut rearmed = false;
        if reply.saved
            && !request.dry_run
            && request
                .sections
                .contains_key(&eliot_core::api::SettingsSection::Automation)
        {
            match self
                .inner
                .store
                .rearm_parked_git_resources(None, eliot_store::GitParkReason::NotAllowed)
                .await
            {
                Ok(_) => rearmed = true,
                Err(error) => {
                    let policy = self.secret_policy_snapshot();
                    let error = error.sanitized(&policy);
                    crate::logging::record(
                        &policy,
                        "resource.rearm_failed",
                        &[("parked", "not_allowed")],
                        Some(&error),
                    );
                }
            }
        }
        if notices_changed || !events.is_empty() || rearmed {
            self.signal_progress();
        }
        if reply.saved && !request.dry_run {
            use eliot_core::api::SettingsSection;
            self.signal_launch_wake();
            if reply.changed_sections.iter().any(|section| {
                matches!(
                    section,
                    SettingsSection::Profiles
                        | SettingsSection::Routing
                        | SettingsSection::Projects
                        | SettingsSection::Accounts
                        | SettingsSection::Daemon
                        | SettingsSection::Proxies
                        | SettingsSection::OwnerRules
                )
            }) {
                self.signal_task_policy();
            }
        }
        // The save committed above: a response that fails local validation
        // is an unknown effect, never a pre-admission rejection.
        request
            .validate_response(&reply)
            .map_err(|error| post_write_validation("settings save", error))?;
        Ok(reply)
    }
}
