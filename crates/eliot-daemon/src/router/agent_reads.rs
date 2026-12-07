//! Registered Agent and turn read handlers and their fleet projections.

use super::{
    EVENT_RESPONSE_ENTRIES_MAX_BYTES, Principal, Router, RpcParams, RpcReply, hierarchy,
    patch_digest, require_owner, task_card,
};
use crate::{
    common::now_ms,
    harness_capabilities::HarnessCapabilities,
    monitor::{Monitoring, ObservationFacts},
};
use eliot_core::{
    Agent, AgentOrigin, AgentState, Error, ErrorCode, Result, SessionUsage,
    api::{
        AgentConfigView, AgentEditsRequest, AgentEditsResponse, AgentGetRequest, AgentGetResponse,
        AgentGitRequest, AgentGitResponse, AgentHistoryRequest, AgentListRequest,
        AgentListResponse, AgentListRow, AgentProcessesRequest, AgentProcessesResponse,
        AgentResultRequest, AgentStatsRequest, AgentStatsResponse, AgentSummary, GitView,
        HeavySummaryView, MAX_OBSERVATION_PAGE_BYTES, ObservationPage, ObservationQuery,
        ObservationView, ProcessPageCursor, SourceState, TurnGetRequest, WorkSummaryView,
    },
};
use eliot_plugin::sync::LockExt;
use eliot_store::AgentListFilter;
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc};

type FleetObservationFacts = HashMap<String, Arc<ObservationFacts>>;

pub(super) struct FleetObservationCache {
    revision: (i64, u64),
    facts: Arc<FleetObservationFacts>,
}

struct ObservedFleetPage {
    rows: Vec<Value>,
    next: Option<String>,
    truncated: bool,
    facts: FleetObservationFacts,
}

struct EncodedFleetRow {
    value: Value,
    bytes: usize,
    cursor: String,
    facts: Option<Arc<ObservationFacts>>,
}

impl Router {
    pub(super) async fn agent_history(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentHistoryRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::ObservationPage>> {
        require_owner(principal)?;
        let request: AgentHistoryRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let generation = request.generation;
        let query = ObservationQuery {
            source: request.source,
            view: request.view,
            turn_id: request.turn_id,
            cursor: request.cursor,
            limit: request.limit,
        };
        query.validate()?;

        let agent = {
            let store = self.inner.store.lock().await;
            store.get_agent(id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
            })?
        };
        if generation.is_some_and(|generation| generation != agent.generation) {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "native history is bound to the current observer generation",
            ));
        }
        if !agent.observe_only || agent.own_identity {
            return Err(Error::new(
                ErrorCode::NotAllowed,
                "native history requires an external observer without control identity",
            ));
        }
        let native_scope = agent
            .native_scope
            .as_deref()
            .filter(|scope| !scope.is_empty())
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Agent has no native scope"))?;
        let native_ref = agent
            .native_ref
            .as_deref()
            .filter(|native_ref| !native_ref.is_empty())
            .ok_or_else(|| Error::new(ErrorCode::BadState, "Agent has no native reference"))?;

        if agent.origin == AgentOrigin::Native
            && let Some(message) =
                HarnessCapabilities::of(&agent.harness).native_child_history_refusal
        {
            return Err(Error::new(ErrorCode::Unsupported, message));
        }

        if query.source != "native"
            || query.view != "subject"
            || query.cursor.is_some()
            || query.turn_id.is_some()
        {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Live external history has retired. Use agent.result for retained records",
            ));
        }
        let raw = self
            .retained_observe_subject_page(&agent)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    "No retained observer subject for this generation",
                )
            })?;
        let object = raw.as_object().ok_or_else(|| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "observation page is not an object",
            )
        })?;
        const PAGE_FIELDS: &[&str] = &[
            "agent_id",
            "generation",
            "native_scope",
            "native_ref",
            "source",
            "view",
            "entries",
            "next_cursor",
            "coverage",
        ];
        if object
            .keys()
            .any(|key| !PAGE_FIELDS.contains(&key.as_str()))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "observation page contains unexpected fields",
            ));
        }
        let page: ObservationPage = serde_json::from_value(raw).map_err(|_| {
            Error::new(
                ErrorCode::SourceIntegrity,
                "plugin returned an invalid observation page",
            )
        })?;
        page.validate()?;
        if page.agent_id != agent.id
            || page.generation != agent.generation
            || page.native_scope != native_scope
            || page.native_ref != native_ref
            || page.source != query.source
            || page.view != query.view
            || page.entries.len() > query.limit
            || !page.coverage.is_object()
            || page
                .next_cursor
                .as_deref()
                .is_some_and(|cursor| query.cursor.as_deref() == Some(cursor))
        {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "observation page does not match its subject or query",
            ));
        }
        if serde_json::to_vec(&page)
            .map_err(|_| Error::new(ErrorCode::Internal, "observation page could not be encoded"))?
            .len()
            > MAX_OBSERVATION_PAGE_BYTES
        {
            return Err(Error::new(
                ErrorCode::FrameTooLarge,
                "observation page exceeds its byte bound",
            ));
        }
        let mut value = RpcReply::encode(page).map_err(|_| {
            Error::new(ErrorCode::Internal, "observation page could not be encoded")
        })?;
        self.redact_native_value(value.as_value_mut());
        Ok(value)
    }

    /// Native subject page from the retained applied attach outcome.
    ///
    /// Returns `None` when the current generation has no applied attach with
    /// subject metadata (including after a later detach).
    async fn retained_observe_subject_page(&self, agent: &Agent) -> Result<Option<Value>> {
        let subject = {
            let store = self.inner.store.lock().await;
            store.retained_observe_subject(&agent.id, agent.generation)?
        };
        let Some(subject) = subject else {
            return Ok(None);
        };
        let page = ObservationPage {
            agent_id: agent.id.clone(),
            generation: agent.generation,
            native_scope: agent.native_scope.clone().unwrap_or_default(),
            native_ref: agent.native_ref.clone().unwrap_or_default(),
            source: "native".to_owned(),
            view: "subject".to_owned(),
            entries: vec![subject],
            next_cursor: None,
            coverage: json!({"kind": "native_metadata", "complete": true, "live": false}),
        };
        page.validate()?;
        serde_json::to_value(page)
            .map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "retained observation page could not be encoded",
                )
            })
            .map(Some)
    }

    pub(super) async fn agent_patch_digest(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentPatchDigestRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentPatchDigestResponse>> {
        let request = params.decode()?;
        request.validate()?;
        let digest = patch_digest::read_agent_patch_digest(
            &self.inner.store,
            &self.inner.monitoring,
            &request,
            principal,
        )
        .await?;
        let mut reply = RpcReply::encode(digest)
            .map_err(|_| Error::new(ErrorCode::Internal, "patch digest could not be encoded"))?;
        self.secret_policy_snapshot()
            .redact_values(reply.as_value_mut());
        Ok(reply)
    }

    pub(super) async fn agent_get(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentGetResponse>> {
        let request: AgentGetRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        // Keep the Agent's Project and every Store-backed detail in one read.
        let store = self.inner.store.lock().await;
        self.reauthorize_remote_on(&store, principal, "agent.get", params.as_value())?;
        let (
            agent,
            source_states,
            provider_hold,
            native_notice,
            instruction_delivery,
            owner_rules_delivery,
            last_control_failure,
            last_resume_failure,
            first_owner_message,
            default_goal_objective,
        ) = {
            hierarchy::authorize_agent_status_read(&store, principal, id, None)?;
            let agent = store.get_agent(id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
            })?;
            let last_control_failure = match store.latest_owner_control_failure(&agent)? {
                Some(command) => {
                    match hierarchy::authorize_command_read(&store, principal, &command) {
                        Ok(()) => Some(eliot_core::api::AgentControlFailure::from_command(
                            &command,
                        )?),
                        Err(error) if error.code == ErrorCode::NotAllowed => None,
                        Err(error) => return Err(error),
                    }
                }
                None => None,
            };
            let last_resume_failure = match store.latest_owner_resume_failure(&agent)? {
                Some(command) => {
                    match hierarchy::authorize_command_read(&store, principal, &command) {
                        Ok(()) => {
                            Some(eliot_core::api::AgentResumeFailure::from_command(&command)?)
                        }
                        Err(error) if error.code == ErrorCode::NotAllowed => None,
                        Err(error) => return Err(error),
                    }
                }
                None => None,
            };
            let first_owner_message = match store.first_owner_message_command(id)? {
                Some(command) => {
                    match hierarchy::authorize_command_read(&store, principal, &command) {
                        Ok(()) => {
                            eliot_store::input_before_owner_rules(&command).map(str::to_owned)
                        }
                        Err(error) if error.code == ErrorCode::NotAllowed => None,
                        Err(error) => return Err(error),
                    }
                }
                None => None,
            };
            let (_, default_goal_objective) = task_card::goal_projection(&store, &agent)?;
            let (provider_hold, native_notice) = store.agent_status_projection(&agent)?;
            let instruction_delivery = store.get_agent_instruction_delivery(id)?;
            let owner_rules_delivery = store.get_agent_owner_rules_delivery(id)?;
            let mut source_states = store.list_source_states(id, agent.generation)?;
            if let Some(workspace) = store.get_workspace(id)?
                && workspace.target_generation != agent.generation
            {
                source_states.extend(store.list_source_states(id, workspace.target_generation)?);
            }
            let mut agent = agent;
            agent.state = store.agent_input_state(&agent)?;
            (
                agent,
                source_states,
                provider_hold,
                native_notice,
                instruction_delivery,
                owner_rules_delivery,
                last_control_failure,
                last_resume_failure,
                first_owner_message,
                default_goal_objective,
            )
        };
        if !agent.observe_only
            && matches!(
                agent.state,
                AgentState::Idle | AgentState::Busy | AgentState::Waiting
            )
            && !self
                .inner
                .plugin_host
                .controls_generation(&agent.id, agent.generation)
        {
            return Err(Error::new(
                ErrorCode::Unknown,
                "persisted Agent state has no live source owner",
            ));
        }
        let observation_facts = Monitoring::read_observation_facts(&store, &agent);
        let session_usage = match self
            .inner
            .monitoring
            .live_session_usage(&agent.id, agent.generation)
        {
            Some(usage) => Some(usage),
            None => store.get_session_usage(&agent.id, agent.generation)?,
        };
        let (heavy, work) = Self::advisory_agent_readbacks(&store, &agent);
        // Current model/effort overlay for `swarm show`: the latest
        // retained revision with its effective values plus the original
        // frozen profile values and provenance. `profile` repeats the
        // retained requested name, `profile_inherited` repeats the
        // launch-time freeze decision (verbatim parent-snapshot reuse),
        // and `provenance` distinguishes a direct `configure` from a
        // `resume` generation's `inherited_from` row. Absent when no
        // overlay ever applied to this generation.
        let (config, pending_background_wake) = {
            let pending_background_wake =
                store.pending_background_wake(&agent.id, agent.generation)?;
            let overlay = store.get_agent_config_current(&agent.id, agent.generation)?;
            let profile_inherited = agent.profile_inherited;
            let config = overlay.map(|overlay| AgentConfigView {
                revision: overlay.revision,
                application: overlay.application.clone(),
                provenance: overlay.provenance.clone(),
                profile: agent.profile.clone(),
                profile_inherited,
                requested_model: overlay.requested_model.clone(),
                requested_effort: overlay.requested_effort.clone(),
                model: overlay.model.clone(),
                effort: overlay.effort.clone(),
                original_model: agent
                    .profile_snapshot
                    .get("model")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned),
                original_effort: agent
                    .profile_snapshot
                    .get("effort")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned),
            });
            (config, pending_background_wake)
        };
        let work_truth = store
            .agent_work_truth(&agent.id, agent.generation)
            .unwrap_or(None);
        drop(store);
        let observation = match observation_facts {
            Ok(facts) => self.inner.monitoring.render_observation(&facts),
            Err(error) => ObservationView::unavailable(error.code.as_str().to_owned()),
        };
        let source_states = source_states
            .into_iter()
            .map(|value| {
                serde_json::from_value::<SourceState>(value)
                    .map_err(|_| Error::new(ErrorCode::Internal, "source state view is invalid"))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut response = AgentGetResponse {
            agent,
            observation,
            source_states,
            session_usage,
            config,
            heavy,
            work,
            provider_hold,
            native_notice,
            instruction_delivery,
            owner_rules_delivery,
            pending_background_wake,
            last_control_failure,
            last_resume_failure,
            work_truth,
            first_owner_message,
            default_goal_objective,
        };
        display_agent_get_response(&mut response);
        let mut value = RpcReply::encode(response)
            .map_err(|_| Error::new(ErrorCode::Internal, "Agent view could not be encoded"))?;
        if let Some(message) = value.as_value_mut().get_mut("first_owner_message") {
            self.redact_native_value(message);
        }
        Ok(value)
    }

    async fn session_usage(&self, agent: &Agent) -> Result<Option<SessionUsage>> {
        if let Some(usage) = self
            .inner
            .monitoring
            .live_session_usage(&agent.id, agent.generation)
        {
            return Ok(Some(usage));
        }
        let store = self.inner.store.lock().await;
        store.get_session_usage(&agent.id, agent.generation)
    }

    /// Heavy-process and work readbacks are advisory: a degraded
    /// journal yields `None` instead of failing the Agent view.
    fn advisory_agent_readbacks(
        store: &eliot_store::Store,
        agent: &Agent,
    ) -> (Option<HeavySummaryView>, Option<WorkSummaryView>) {
        (
            store
                .heavy_rollup(&agent.id, agent.generation)
                .unwrap_or(None),
            store
                .work_summary(
                    &agent.id,
                    agent.generation,
                    agent.workspace.as_deref(),
                    agent.active_turn.as_deref(),
                )
                .ok(),
        )
    }

    async fn observation_view(&self, agent: &Agent) -> ObservationView {
        match self.inner.monitoring.view(agent).await {
            Ok(value) => value,
            Err(error) => ObservationView::unavailable(error.code.as_str().to_owned()),
        }
    }

    pub(super) async fn agent_processes(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentProcessesRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentProcessesResponse>> {
        let request: AgentProcessesRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let generation = request.generation;
        let scope = request.effective_scope();
        let after = request.cursor()?;
        let limit = request.limit;
        let (generation, mut processes, child_counts) = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, id, generation)?;
            let agent = store.get_agent(id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
            })?;
            let workspace = if scope == "workspace" {
                store.get_workspace(id)?
            } else {
                None
            };
            let generation = match generation {
                Some(generation) => generation,
                None if scope == "workspace" => {
                    workspace
                        .as_ref()
                        .ok_or_else(|| {
                            Error::new(ErrorCode::NotFound, "Agent has no managed workspace")
                        })?
                        .target_generation
                }
                None => agent.generation,
            };
            if generation > agent.generation
                && (scope != "workspace"
                    || workspace.as_ref().map(|row| row.target_generation) != Some(generation))
            {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "process generation does not exist",
                ));
            }
            if scope == "workspace" {
                hierarchy::authorize_agent_read(&store, principal, id, Some(generation))?;
            }
            if let Some(cursor) = &after {
                cursor.validate_binding(id, generation, scope)?;
            }
            let owner = format!("{scope}:{id}#{generation}");
            (
                generation,
                store.list_processes(
                    &owner,
                    after.as_ref().map(|cursor| &cursor.identity),
                    limit,
                )?,
                store.child_process_counts(&owner)?,
            )
        };
        self.inner
            .monitoring
            .refresh_process_timestamps(id, generation, scope, &mut processes);
        let next = processes
            .last()
            .map(|process| {
                ProcessPageCursor {
                    agent: id.to_owned(),
                    generation,
                    scope: scope.to_owned(),
                    identity: process.identity.clone(),
                }
                .encode()
            })
            .transpose()?;
        RpcReply::encode(AgentProcessesResponse {
            agent: id.to_owned(),
            generation,
            processes,
            next,
            scope: (scope == "workspace").then(|| scope.to_owned()),
            child_counts: Some(child_counts),
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "process page could not be encoded"))
    }

    pub(super) async fn agent_git(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentGitRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentGitResponse>> {
        let request: AgentGitRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let expected = request.generation;
        let agent = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, id, expected)?;
            store.get_agent(id)?
        }
        .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("Agent {id} was not found")))?;
        if expected.is_some_and(|generation| generation != agent.generation) {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "Git view requires the current Agent generation",
            ));
        }
        let git = match self.inner.monitoring.git_view(&agent).await {
            Ok(value) => value,
            Err(error) => GitView::unavailable(error.code.as_str().to_owned()),
        };
        RpcReply::encode(AgentGitResponse {
            agent: agent.id,
            generation: agent.generation,
            git,
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "Git view could not be encoded"))
    }

    pub(super) async fn agent_edits(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentEditsRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentEditsResponse>> {
        let request: AgentEditsRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let generation = request.generation;
        let after = request.after.as_deref();
        let limit = request.limit;
        let (generation, edits) = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, id, generation)?;
            let agent = store.get_agent(id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
            })?;
            let generation = generation.unwrap_or(agent.generation);
            if generation > agent.generation {
                return Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "edit generation does not exist",
                ));
            }
            (
                generation,
                store.list_agent_edits(id, generation, after, limit)?,
            )
        };
        let next = edits.last().map(|edit| edit.path.clone());
        RpcReply::encode(AgentEditsResponse {
            agent: id.to_owned(),
            generation,
            edits,
            next,
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "edit page could not be encoded"))
    }

    pub(super) async fn agent_stats(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentStatsRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentStatsResponse>> {
        let request: AgentStatsRequest = params.decode()?;
        request.validate()?;
        let id = request.id.as_str();
        let expected = request.generation;
        let agent = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, id, expected)?;
            store.get_agent(id)?
        }
        .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("Agent {id} was not found")))?;
        if expected.is_some_and(|generation| generation != agent.generation) {
            return Err(Error::new(
                ErrorCode::StaleGeneration,
                "stats require the current Agent generation",
            ));
        }
        let observation = self.observation_view(&agent).await;
        let session_usage = self.session_usage(&agent).await?;
        let (heavy, work) = {
            let store = self.inner.store.lock().await;
            Self::advisory_agent_readbacks(&store, &agent)
        };
        RpcReply::encode(AgentStatsResponse {
            agent: agent.id,
            generation: agent.generation,
            observation,
            session_usage,
            heavy,
            work,
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "stats view could not be encoded"))
    }

    fn read_agent_list_page_from_store(
        store: &eliot_store::Store,
        agent_caller: Option<&str>,
        filter: &AgentListFilter,
        after: Option<&str>,
        limit: usize,
        now: i64,
    ) -> Result<eliot_store::AgentListPage> {
        match agent_caller {
            None => store.list_agent_summaries(filter, after, limit, now),
            Some(id) => {
                let caller = store.get_agent(id)?.ok_or_else(|| {
                    Error::new(ErrorCode::NotFound, format!("Agent {id} was not found"))
                })?;
                store.list_agent_summaries_scoped(&caller, filter, after, limit, now)
            }
        }
    }

    pub(super) async fn agent_list(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentListResponse>> {
        let request: AgentListRequest = params.decode()?;
        request.validate()?;
        let agent_caller = match principal {
            Principal::Owner | Principal::RemoteAccess(..) => None,
            Principal::Agent { id, .. } => Some(id.clone()),
            Principal::MemoryInference { .. } | Principal::Attempt(..) | Principal::Swarm(_) => {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "this principal cannot list Agents",
                ));
            }
        };
        let filter = AgentListFilter {
            archived: request.archived,
            order: request.order,
            state: request.state,
            states: request.states.clone(),
            project: request.project.clone(),
            project_scope: request.project_scope.clone(),
            harness: request.harness.clone(),
            parent: request.parent.clone(),
            root: request.root.clone(),
            query: request.query.clone(),
        };
        let limit = request.limit;
        let observations = request.observations;
        let after = request.after.clone();
        let remote_scope = matches!(principal, Principal::RemoteAccess(..))
            .then(|| Arc::new((principal.clone(), params.as_value().clone())));
        let router = self.clone();
        let page_scope = remote_scope.clone();
        let read_page = move |store: &eliot_store::Store| {
            if let Some((principal, params)) = page_scope.as_deref() {
                router.reauthorize_remote_on(store, principal, "agent.list", params)?;
            }
            Self::read_agent_list_page_from_store(
                store,
                agent_caller.as_deref(),
                &filter,
                after.as_deref(),
                limit,
                now_ms(),
            )
        };
        let page = if !observations {
            let permit = self
                .inner
                .agent_readers
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| Error::new(ErrorCode::Unavailable, "agent list readers are closed"))?;
            let readers = Arc::clone(&self.inner.projection_readers);
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                readers.read(read_page)
            })
            .await
            .map_err(|_| Error::new(ErrorCode::Internal, "agent list reader failed"))??
        } else {
            let store = self.inner.store.lock().await;
            read_page(&store)?
        };
        if !observations {
            return RpcReply::encode(AgentListResponse {
                state_totals: page.state_totals,
                agents: page
                    .summaries
                    .into_iter()
                    .map(display_agent_summary)
                    .map(|summary| AgentListRow {
                        summary,
                        observation: None,
                    })
                    .collect(),
                next: page.next,
                total: page.total,
                truncated: page.truncated,
            })
            .map_err(|_| Error::new(ErrorCode::Internal, "Agent list could not be encoded"));
        }
        let revision = if request.states.is_some() && matches!(principal, Principal::Owner) {
            self.inner.store.lock().await.projection_revision().ok()
        } else {
            None
        };
        let cached = self
            .inner
            .fleet_observations
            .lock_recover()
            .as_ref()
            .filter(|cache| Some(cache.revision) == revision)
            .map(|cache| Arc::clone(&cache.facts))
            .unwrap_or_default();
        let reused = !cached.is_empty();
        let mut observed = self
            .agent_list_observations(
                page.summaries.clone(),
                request.order,
                page.truncated,
                cached,
                remote_scope,
            )
            .await?;
        if let Some(revision) = revision {
            let current = self.inner.store.lock().await.projection_revision().ok();
            if current == Some(revision) {
                *self.inner.fleet_observations.lock_recover() = Some(FleetObservationCache {
                    revision,
                    facts: Arc::new(std::mem::take(&mut observed.facts)),
                });
            } else if reused {
                // A write raced a cached page. Fall through to snapshots so
                // the normal generation checks run against current rows.
                observed = self
                    .agent_list_observations(
                        page.summaries,
                        request.order,
                        page.truncated,
                        Arc::default(),
                        None,
                    )
                    .await?;
            }
        }
        let mut response = RpcReply::encode(AgentListResponse {
            state_totals: page.state_totals,
            agents: Vec::new(),
            next: observed.next,
            total: page.total,
            truncated: observed.truncated,
        })
        .map_err(|_| Error::new(ErrorCode::Internal, "Agent list could not be encoded"))?;
        response.as_value_mut()["agents"] = Value::Array(observed.rows);
        Ok(response)
    }

    /// Read observations in small ordered batches on the existing bounded
    /// reader pool. Each batch rechecks the Agent and generation captured by
    /// the summary page, and the wire byte limit still selects the same prefix.
    async fn agent_list_observations(
        &self,
        summaries: Vec<AgentSummary>,
        order: eliot_core::api::AgentListOrder,
        truncated: bool,
        cached: Arc<FleetObservationFacts>,
        remote_scope: Option<Arc<(Principal, Value)>>,
    ) -> Result<ObservedFleetPage> {
        use futures_util::{StreamExt, stream};

        let mut summaries = summaries.into_iter();
        let batches = std::iter::from_fn(move || {
            let batch: Vec<_> = summaries.by_ref().take(8).collect();
            (!batch.is_empty()).then_some(batch)
        });
        let reads = stream::iter(batches)
            .map(|batch| {
                let cached = Arc::clone(&cached);
                let remote_scope = remote_scope.clone();
                async move {
                    let permit = self
                        .inner
                        .agent_readers
                        .clone()
                        .acquire_owned()
                        .await
                        .map_err(|_| {
                            Error::new(ErrorCode::Unavailable, "agent list readers are closed")
                        })?;
                    let readers = Arc::clone(&self.inner.projection_readers);
                    let monitoring = self.inner.monitoring.clone();
                    let router = self.clone();
                    let mut read = tokio::task::JoinSet::new();
                    read.spawn_blocking(move || {
                        let _permit = permit;
                        let all_cached = batch
                            .iter()
                            .all(|summary| fleet_observation(&cached, summary).is_some());
                        if remote_scope.is_none() && all_cached {
                            Ok(Self::render_fleet_batch(
                                &monitoring,
                                None,
                                &cached,
                                batch,
                                order,
                            ))
                        } else {
                            readers.read(|store| {
                                if let Some((principal, params)) = remote_scope.as_deref() {
                                    router.reauthorize_remote_on(
                                        store,
                                        principal,
                                        "agent.list",
                                        params,
                                    )?;
                                    // A Project transfer can preserve the generation between reads.
                                    for summary in &batch {
                                        if store
                                            .get_agent(&summary.id)?
                                            .is_some_and(|agent| agent.project != summary.project)
                                        {
                                            return Err(Error::new(
                                                ErrorCode::NotAllowed,
                                                "Agent Project changed during read",
                                            ));
                                        }
                                    }
                                }
                                Ok(Self::render_fleet_batch(
                                    &monitoring,
                                    Some(store),
                                    &cached,
                                    batch,
                                    order,
                                ))
                            })
                        }
                    });
                    read.join_next()
                        .await
                        .and_then(std::result::Result::ok)
                        .ok_or_else(|| {
                            Error::new(ErrorCode::Internal, "agent list reader failed")
                        })?
                }
            })
            .buffered(4);
        futures_util::pin_mut!(reads);
        let mut page = ObservedFleetPage {
            rows: Vec::new(),
            next: None,
            truncated,
            facts: HashMap::new(),
        };
        let mut encoded_bytes = 0_usize;
        'page: while let Some(batch) = reads.next().await {
            for entry in batch? {
                let entry = entry?;
                // Keep at most one bounded page plus its first excluded row.
                if entry.bytes <= EVENT_RESPONSE_ENTRIES_MAX_BYTES
                    && let Some(facts) = entry.facts
                {
                    page.facts.insert(facts.id.clone(), facts);
                }
                if encoded_bytes.saturating_add(entry.bytes + 1) > EVENT_RESPONSE_ENTRIES_MAX_BYTES
                {
                    if page.rows.is_empty() {
                        return Err(Error::new(
                            ErrorCode::FrameTooLarge,
                            "Agent observation exceeds the page byte limit",
                        ));
                    }
                    page.truncated = true;
                    break 'page;
                }
                encoded_bytes += entry.bytes + 1;
                page.next = Some(entry.cursor);
                page.rows.push(entry.value);
            }
        }
        Ok(page)
    }

    fn render_fleet_batch(
        monitoring: &Monitoring,
        store: Option<&eliot_store::Store>,
        cached: &FleetObservationFacts,
        batch: Vec<AgentSummary>,
        order: eliot_core::api::AgentListOrder,
    ) -> Vec<Result<EncodedFleetRow>> {
        batch
            .into_iter()
            .map(|summary| Self::observe_agent_list_row(monitoring, store, cached, summary, order))
            .collect()
    }

    fn observe_agent_list_row(
        monitoring: &Monitoring,
        store: Option<&eliot_store::Store>,
        cached: &FleetObservationFacts,
        summary: AgentSummary,
        order: eliot_core::api::AgentListOrder,
    ) -> Result<EncodedFleetRow> {
        let facts = if let Some(facts) = fleet_observation(cached, &summary) {
            Ok(Arc::clone(facts))
        } else {
            let store = store
                .ok_or_else(|| Error::new(ErrorCode::Internal, "missing Agent list snapshot"))?;
            let agent = store.get_agent(&summary.id)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    format!("Agent {} was not found", summary.id),
                )
            })?;
            if agent.generation != summary.generation {
                Err(Error::new(
                    ErrorCode::StaleGeneration,
                    "Agent generation changed",
                ))
            } else {
                Monitoring::read_observation_facts(store, &agent).map(Arc::new)
            }
        };
        let mut observation = match &facts {
            Ok(facts) => monitoring.render_observation(facts),
            Err(error) => ObservationView::unavailable(error.code.as_str().to_owned()),
        };
        let retained = facts.ok().filter(|facts| facts.cacheable(&observation));
        display_observation(&mut observation);
        let row = AgentListRow {
            summary: display_agent_summary(summary),
            observation: Some(observation),
        };
        let bytes = serde_json::to_vec(&row)
            .map_err(|_| Error::new(ErrorCode::Internal, "cannot encode Agent observation"))?
            .len();
        let cursor = match order {
            eliot_core::api::AgentListOrder::Id => row.summary.id.clone(),
            eliot_core::api::AgentListOrder::Recent => {
                eliot_core::api::encode_recent_cursor(&row.summary.id, row.summary.updated_at)
            }
        };
        let value = serde_json::to_value(row)
            .map_err(|_| Error::new(ErrorCode::Internal, "Agent list could not be encoded"))?;
        Ok(EncodedFleetRow {
            value,
            bytes,
            cursor,
            facts: retained,
        })
    }

    pub(super) async fn agent_result(
        &self,
        params: RpcParams<'_, eliot_core::api::AgentResultRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::AgentResultResponse>> {
        let request: AgentResultRequest = params.decode()?;
        request.validate()?;
        let scope =
            matches!(principal, Principal::RemoteAccess(..)).then(|| params.as_value().clone());
        let principal = principal.clone();
        let router = self.clone();
        let readers = Arc::clone(&self.inner.projection_readers);
        let permit = self
            .inner
            .agent_readers
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::new(ErrorCode::Unavailable, "Agent readers are closed"))?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let response = readers.read(|store| {
                if let Some(scope) = scope.as_ref() {
                    router.reauthorize_remote_on(store, &principal, "agent.result", scope)?;
                }
                router.read_agent_result(store, &principal, &request)
            })?;
            request
                .validate_response(&response)
                .map_err(|_| Error::new(ErrorCode::Internal, "agent.result response is invalid"))?;
            RpcReply::encode(response).map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "agent.result response could not be encoded",
                )
            })
        })
        .await
        .map_err(|_| Error::new(ErrorCode::Internal, "Agent result reader failed"))?
    }

    fn read_agent_result(
        &self,
        store: &eliot_store::Store,
        principal: &Principal,
        request: &AgentResultRequest,
    ) -> Result<eliot_core::api::AgentResultResponse> {
        let id = request.id.as_str();
        let child_generation =
            hierarchy::authorize_agent_status_read(store, principal, id, request.generation)?;
        let agent = store
            .get_agent(id)?
            .ok_or_else(|| Error::new(ErrorCode::NotFound, format!("Agent {id} was not found")))?;
        let self_generation = match principal {
            Principal::Agent {
                id: caller_id,
                generation,
            } if caller_id == id => Some(*generation),
            _ => None,
        };
        let generation_filter = request.generation.or(self_generation).or(child_generation);
        let generation = generation_filter.unwrap_or(agent.generation);
        if let Some(before) = &request.before
            && (before.generation > generation
                || generation_filter.is_some_and(|filter| before.generation != filter))
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "result cursor generation is outside the requested generation scope",
            ));
        }
        let mut response = store.agent_result_page(&agent, generation_filter, request)?;
        self.mask_unknown_turns(store, id, &mut response.turns)?;
        Ok(response)
    }

    pub(super) async fn turn_get(
        &self,
        params: RpcParams<'_, eliot_core::api::TurnGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::Turn>> {
        let request: TurnGetRequest = params.decode()?;
        request.validate()?;
        let agent = request.agent.as_str();
        let generation = request.generation;
        let turn_id = request.turn_id.as_str();
        let turn = {
            let store = self.inner.store.lock().await;
            hierarchy::authorize_agent_read(&store, principal, agent, Some(generation))?;
            let agent_row = store.get_agent(agent)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("Agent {agent} was not found"))
            })?;
            let mut turn = store.get_turn(agent, generation, turn_id)?.ok_or_else(|| {
                Error::new(ErrorCode::NotFound, format!("turn {turn_id} was not found"))
            })?;
            // Historical configuration from the turn's exact retained
            // generation and revision, never the current overlay.
            store.fill_turn_readback(&agent_row, &mut turn)?;
            self.mask_unknown_turns(&store, agent, std::slice::from_mut(&mut turn))?;
            turn
        };
        RpcReply::encode(turn)
            .map_err(|error| Error::new(ErrorCode::Internal, format!("encode turn: {error}")))
    }
}

fn fleet_observation<'a>(
    facts: &'a FleetObservationFacts,
    summary: &AgentSummary,
) -> Option<&'a Arc<ObservationFacts>> {
    facts
        .get(&summary.id)
        .filter(|facts| facts.generation == summary.generation)
}

/// Format display paths in an `agent.list` row. Project and scope are exact
/// filter keys, including when a legacy Agent uses a path as its project.
pub(crate) fn display_agent_summary(mut summary: AgentSummary) -> AgentSummary {
    if let Some(workspace) = summary.workspace.as_deref() {
        summary.workspace = Some(eliot_core::display_path(workspace));
    }
    if let Some(repo_common_dir) = summary.repo_common_dir.as_deref() {
        summary.repo_common_dir = Some(eliot_core::display_path(repo_common_dir));
    }
    summary
}

/// The joined Git observation names the workspace it read; it renders like
/// the Agent's own workspace.
fn display_observation(observation: &mut ObservationView) {
    if let ObservationView::Data(data) = observation
        && let GitView::Data(git) = &mut data.git
    {
        git.workspace = eliot_core::display_path(&git.workspace);
    }
}

/// Format display paths in an `agent.get` view using the same spelling as the
/// summary. Keep its project and scope usable as exact `agent.list` filters.
fn display_agent_get_response(response: &mut AgentGetResponse) {
    if let Some(workspace) = response.agent.workspace.as_deref() {
        response.agent.workspace = Some(eliot_core::display_path(workspace));
    }
    display_observation(&mut response.observation);
    if let Some(facts) = &mut response.instruction_delivery
        && let Some(workspace) = facts.source_workspace.as_deref()
    {
        facts.source_workspace = Some(eliot_core::display_path(workspace));
    }
}
