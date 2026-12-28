use super::*;
use crate::rpc_latency::StoreChecks as _;
use eliot_core::ErrorCode;
use eliot_core::api::LaunchWaitReason;
use eliot_core::api::{LaunchIntentGetRequest, LaunchQueueListRequest, LaunchQueueRequest};
use eliot_store::{PendingLaunch, account_wait};

pub(super) const PLAIN_AGENT_LAUNCH: &str = "plain_agent_launch";

enum LaunchRetry {
    Continue,
    Stop,
    Disk(disk_usage::ReserveSample),
    Moved(String),
}

struct LaunchPass {
    group: LaunchGroup,
    moved: HashSet<String>,
    blocked: Vec<(String, disk_usage::ReserveSample)>,
}

/// One active FIFO per Account and reserve class. A racing wake requests
/// one fresh read after the current pass, never a concurrent second head.
#[derive(Default)]
pub(crate) struct LaunchDrains {
    active: HashMap<LaunchGroup, bool>,
    tasks: tokio::task::JoinSet<Result<LaunchPass>>,
    disks: disk_usage::LaunchDiskWaits,
}

impl LaunchDrains {
    pub(crate) fn wake_account(&mut self, router: &Router, account: &str) {
        for interactive in [false, true] {
            self.wake(
                router,
                (format!("account:{account}"), interactive),
                None,
                None,
            );
        }
    }

    pub(crate) async fn reconcile(&mut self, router: &Router) -> Result<()> {
        let groups = router
            .read_snapshot(eliot_store::Store::launch_accounts)
            .await?;
        let mut previous = self.disks.take_all();
        for (group, ids) in groups {
            let sample = previous.remove(&group);
            self.wake(router, group, Some(ids), sample);
        }
        Ok(())
    }

    pub(crate) async fn recheck_disks(&mut self, router: &Router) -> Result<()> {
        for (group, sample) in router.ready_launch_disks(&mut self.disks).await? {
            self.wake(router, group, None, Some(sample));
        }
        Ok(())
    }

    fn wake(
        &mut self,
        router: &Router,
        group: LaunchGroup,
        snapshot: Option<Vec<String>>,
        previous: Option<disk_usage::ReserveSample>,
    ) {
        if let Some(again) = self.active.get_mut(&group) {
            *again = true;
            return;
        }
        self.active.insert(group.clone(), false);
        let router = router.clone();
        self.tasks
            .spawn(async move { router.drain_launch_group(group, snapshot, previous).await });
    }

    pub(crate) async fn join_next(&mut self, router: &Router) -> Option<Result<()>> {
        let pass = match self.tasks.join_next().await? {
            Ok(Ok(pass)) => pass,
            Ok(Err(error)) => return Some(Err(error)),
            Err(_) => {
                return Some(Err(Error::new(
                    ErrorCode::WorkerTaskFailed,
                    "launch drain failed",
                )));
            }
        };
        let interactive = pass.group.1;
        let again = self.active.remove(&pass.group) == Some(true);
        let mut previous = None;
        for (id, sample) in pass.blocked {
            // Disk waits become singleton groups, even if the refusal
            // originated in an Account FIFO. Keep their reserve class.
            if again && id == pass.group.0 {
                previous = Some(sample);
            } else {
                self.disks.track((id, interactive), sample);
            }
        }
        if again {
            self.wake(router, pass.group, None, previous);
        }
        for scope in pass.moved {
            self.wake(router, (scope, interactive), None, None);
        }
        Some(Ok(()))
    }
}

pub(super) fn reject_launch_derived_keys(args: &Value) -> Result<()> {
    let args = args
        .as_object()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "launch args must be an object"))?;
    if args.contains_key("profile_snapshot") {
        return Err(Error::new(
            ErrorCode::Invalid,
            "omit profile_snapshot for launch; the daemon freezes it from the named profile (Agent children reuse the parent snapshot or name a child_profiles entry)",
        ));
    }
    for reserved in [
        "registered_project",
        eliot_core::PROJECT_POLICY_APPLIED_ARG,
        "admission_mode",
        "auto_worktree",
        PLAIN_AGENT_LAUNCH,
        "project_assignment_launch",
        eliot_core::api::PROJECT_MANAGER_TASK_AUTHORITY_ARG,
        eliot_core::api::PROJECT_MANAGER_DECISIONS_ARG,
        "project_transfer_launch",
        "profile_choice",
        "instruction_sources",
        sources::RETAINED_SOURCE_SNAPSHOT,
        sources::LAUNCH_OWNER_RULES,
        eliot_store::STAND_CHAT_PARENT_IDENTITY_ARG,
        "source_plan",
        "target_environment",
        "workspace_preparation",
        "repo_common_dir",
        "base_oid",
        "worktree_path",
        "frozen_setup",
        "setup",
        "target_generation",
        "switch_reuse_source_checkout",
        // Switch-only markers the worker sets after preparation; a launch
        // caller can never carry a verified target revision or a retained
        // blank scope past admission.
        SWITCH_PROJECT_REVISION_ARG,
        SWITCH_BLANK_SCOPE_ARG,
    ] {
        if args.contains_key(reserved) {
            return Err(Error::new(
                ErrorCode::Invalid,
                format!("launch field {reserved} is resolved by the daemon"),
            ));
        }
    }
    Ok(())
}

impl Router {
    pub(super) async fn defer_direct_launch(
        &self,
        original: &SubmitCommand,
        principal: &Principal,
        context: SubmissionContext<'_>,
        reason: LaunchWaitReason,
    ) -> Result<Value> {
        reject_launch_derived_keys(&original.args)?;
        self.reject_secret_command_args(original)?;
        original.validate()?;
        if original.selector.is_some() {
            return Err(Error::new(ErrorCode::Invalid, "launch takes no selector"));
        }
        if let Some(text) = original.args.get("text").and_then(Value::as_str) {
            eliot_core::validate_persisted_command_text_len(text.len())?;
        }
        let result = self
            .persist_launch_intent(principal, original, original.clone(), context, true, reason)
            .await;
        match result {
            Ok(view) => self.direct_launch_result(view).await,
            Err(error) => {
                // A concurrent fast admission can win during project discovery.
                let mut retry = original.clone();
                let replay = self
                    .replay_command_submission(&mut retry, principal, context.remote)
                    .await;
                super::command_admission::settle_admission_reply(error, replay)
            }
        }
    }

    pub(super) async fn direct_launch_result(
        &self,
        view: eliot_core::api::LaunchIntentView,
    ) -> Result<Value> {
        use eliot_core::api::LaunchIntentState;
        let state = match view.state {
            LaunchIntentState::Admitted => {
                let store = self.inner.store.readers().snapshot()?;
                let command = store.get_command(&view.id)?.ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotFound,
                        "retained launch command is no longer available",
                    )
                })?;
                return self.retained_command_result(Admission {
                    command,
                    linked_command: store.get_linked_send(&view.id)?,
                    is_new: false,
                    events: Vec::new(),
                });
            }
            LaunchIntentState::Queued => CommandState::Queued,
            LaunchIntentState::Rejected => CommandState::Rejected,
        };
        Ok(json!(CommandSubmitResponse {
            command_id: view.id.clone(),
            agent: None,
            generation: None,
            state,
            outcome: Some(json!({"launch_intent": view})),
            linked_command: None,
        }))
    }

    pub(super) async fn enqueue_launch(
        &self,
        params: RpcParams<'_, eliot_core::api::LaunchQueueRequest>,
        principal: &Principal,
        context: SubmissionContext<'_>,
    ) -> Result<RpcReply<eliot_core::api::LaunchIntentView>> {
        let mut original: LaunchQueueRequest = params.decode()?;
        original.validate()?;
        // The intake flag selects the scheduler. Strip it from the
        // retained request so an old Agent intent still replays exactly.
        let task_intake = take_task_launch_intake(&mut original.args, principal);
        let mut request = original.command();
        let caller = principal_name(principal);
        // A matching Task admission already exists in both branches below.
        let task_intent_reply = |store: &eliot_store::Store| {
            store
                .launch_intent(&caller, &original.id)
                .and_then(encode)
                .map_err(|error| error.with_code(ErrorCode::AdmissionUnknown))
        };
        {
            let store = self.inner.store.readers().snapshot()?;
            if task_intake && store.launch_task_receipt(&request)?.is_some() {
                return task_intent_reply(&store);
            }
            if let Some(view) = store.replay_launch_intent(&caller, &original)? {
                return encode(view);
            }
            hierarchy::authorize_agent_submit(&store, principal)?;
        }
        authorize_command(principal, &mut request)?;
        self.check_command_admission_mode("launch")?;
        reject_launch_derived_keys(&request.args)?;
        super::goals::launch::validate_launch_inputs(
            &request.args,
            matches!(principal, Principal::Owner),
        )?;
        if contains_known_secret_including_keys(&request.args, &self.inner.secrets) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "queued launch contains a known credential",
            ));
        }
        self.authorize_submission_scope(&mut request, principal)
            .await?;
        if self
            .admit_managed_goal_launch(&request, principal, task_intake)
            .await?
            .is_some()
        {
            let store = self.inner.store.readers().snapshot()?;
            return task_intent_reply(&store);
        }
        let attempt = async {
            let prepared = self
                .prepare_queued_launch(
                    request.clone(),
                    principal,
                    context.owner_automation,
                    SubmissionScope::Verify,
                )
                .await?;
            let _settings = self.inner.store.settings.read().await;
            let mut store = self.inner.store.admission().await;
            check_binding(&store)?;
            self.check_queued_launch(&store, &prepared.request)?;
            let (view, admission) = store.admit_enqueued_launch(
                &caller,
                &original,
                CommandSubmission::from(prepared.request)
                    .with_launch_inputs(prepared.owner_rules, prepared.disk_available),
                prepared.workspace,
                context,
                now_ms(),
            )?;
            if let Some(admission) = admission {
                self.publish_locked(&admission.events);
                drop(store);
                self.schedule_admission(&admission);
                self.signal_progress();
            }
            Ok::<_, Error>(view)
        }
        .await;
        match attempt {
            Ok(view) => encode(view),
            Err(error) if let Some(reason) = account_wait(&error) => encode(
                self.persist_launch_intent(
                    principal,
                    &original.command(),
                    request,
                    context,
                    false,
                    reason,
                )
                .await?,
            ),
            Err(error) => {
                if let Some(view) = self
                    .inner
                    .store
                    .read(|snapshot| snapshot.replay_launch_intent(&caller, &original))?
                {
                    return encode(view);
                }
                Err(error)
            }
        }
    }

    fn check_queued_launch(
        &self,
        store: &impl crate::rpc_latency::StoreChecks,
        request: &SubmitCommand,
    ) -> Result<()> {
        self.check_command_admission_mode("launch")?;
        let snapshot = &request.args["profile_snapshot"];
        if let Some(harness) = snapshot["harness"].as_str()
            && self.harness_auth_applies(harness, snapshot)
            && store.harness_auth_held(harness)?
        {
            return Err(Error::new(
                ErrorCode::AuthRequired,
                "vendor sign-in is pending",
            ));
        }
        Ok(())
    }

    async fn persist_launch_intent(
        &self,
        principal: &Principal,
        original: &SubmitCommand,
        mut request: SubmitCommand,
        context: SubmissionContext<'_>,
        direct: bool,
        reason: LaunchWaitReason,
    ) -> Result<eliot_core::api::LaunchIntentView> {
        let caller = principal_name(principal);
        if request.args.get("chat") != Some(&Value::Bool(true)) {
            let store = self.inner.store.readers().snapshot()?;
            hierarchy::default_child_workspace(&store, &mut request)?;
            drop(store);
            normalize_launch(&mut request, principal)?;
        } else {
            require_owner(principal)?;
        }
        let project = self.queued_launch_project(&request).await?;
        // Task classification was made at admission. A Project policy edit
        // while this waits must not reinterpret the request at dispatch.
        request.args[PLAIN_AGENT_LAUNCH] = Value::Bool(true);
        let view = {
            let _settings = self.inner.store.settings.read().await;
            let mut store = self.inner.store.admission().await;
            check_binding(&store)?;
            self.check_command_admission_mode("launch")?;
            store.enqueue_launch(
                &caller,
                original,
                request,
                &project,
                context,
                direct,
                reason,
                now_ms(),
            )?
        };
        self.signal_progress();
        self.signal_launch_wake();
        Ok(view)
    }

    pub(super) async fn read_launch_intent(
        &self,
        params: RpcParams<'_, eliot_core::api::LaunchIntentGetRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::LaunchIntentView>> {
        let request: LaunchIntentGetRequest = params.decode()?;
        request.validate()?;
        let name = principal_name(principal);
        encode(
            self.read_snapshot(move |store| store.launch_intent(&name, &request.id))
                .await?,
        )
    }

    pub(super) async fn read_launch_queue(
        &self,
        params: RpcParams<'_, eliot_core::api::LaunchQueueListRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::LaunchQueueView>> {
        let request: LaunchQueueListRequest = params.decode()?;
        request.validate()?;
        let name = principal_name(principal);
        encode(
            self.read_snapshot(move |store| store.launch_queue(&name, &request))
                .await?,
        )
    }

    async fn queued_launch_project(&self, request: &SubmitCommand) -> Result<String> {
        if let Some(parent) = request.args.get("parent").and_then(Value::as_str) {
            return self
                .inner
                .store
                .read(|snapshot| snapshot.get_agent(parent))?
                .map(|agent| agent.project)
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::StaleGeneration,
                        "queued launch parent disappeared",
                    )
                });
        }
        if request.args.get("chat") == Some(&Value::Bool(true)) {
            return Ok(String::new());
        }
        let workspace = std::path::Path::new(required_text(&request.args, "workspace")?);
        let workspace = std::fs::canonicalize(workspace).map_err(|_| {
            Error::new(
                ErrorCode::WorkspaceUnavailable,
                "queued launch workspace is unavailable",
            )
        })?;
        let (resolved, rearmed_cleanup) = super::project_discovery::discover_project(
            &self.inner.data_root,
            &self.inner.store,
            &workspace,
            &self.secret_policy_snapshot(),
        )
        .await?;
        if rearmed_cleanup {
            self.signal_progress();
        }
        // Match the normal launch identity for unregistered workspaces.
        Ok(resolved
            .project
            .map(|p| p.id)
            .unwrap_or_else(|| workspace.to_string_lossy().into_owned()))
    }

    async fn drain_launch_group(
        &self,
        group: LaunchGroup,
        snapshot: Option<Vec<String>>,
        mut previous: Option<disk_usage::ReserveSample>,
    ) -> Result<LaunchPass> {
        let (scope, interactive) = &group;
        let ids = match snapshot {
            Some(ids) => ids,
            None if scope.starts_with("account:") => {
                let (scope, interactive) = group.clone();
                self.read_snapshot(move |store| store.launch_account_ids(&scope, interactive))
                    .await?
            }
            None => vec![scope.clone()],
        };
        let rows = ids.len() as u64;
        let mut preparations = 0;
        let mut moved = HashSet::new();
        let mut blocked = Vec::new();
        for id in ids {
            match self.retry_launch(&id, scope, &mut preparations).await {
                Ok(LaunchRetry::Stop) => break,
                Ok(LaunchRetry::Continue) => {}
                Ok(LaunchRetry::Moved(next)) => {
                    moved.insert(next);
                }
                Ok(LaunchRetry::Disk(sample)) => blocked.push((id, sample)),
                Err(error) => {
                    crate::logging::record(
                        &self.secret_policy_snapshot(),
                        "launch.retry_failed",
                        &[("intent", &id)],
                        Some(&error),
                    );
                    if let Some(sample) = previous.take() {
                        blocked.push((id, sample));
                    }
                }
            }
        }
        if crate::logging::is_debug() {
            crate::logging::record_debug(
                &self.secret_policy_snapshot(),
                "launch.drain",
                &[("source", scope)],
                &[
                    ("interactive", u64::from(*interactive)),
                    ("queue_rows", rows),
                    ("preparations", preparations),
                ],
            );
        }
        Ok(LaunchPass {
            group,
            moved,
            blocked,
        })
    }

    async fn prepare_queued_launch(
        &self,
        mut request: SubmitCommand,
        principal: &Principal,
        owner_automation: bool,
        scope: SubmissionScope<'_>,
    ) -> Result<PreparedSubmission> {
        if request
            .args
            .get("workspace")
            .and_then(Value::as_str)
            .is_some_and(|path| !std::path::Path::new(path).is_dir())
        {
            return Err(Error::new(
                ErrorCode::WorkspaceUnavailable,
                "queued launch workspace is unavailable",
            ));
        }
        if let Some(args) = request.args.as_object_mut() {
            args.remove(PLAIN_AGENT_LAUNCH);
        }
        self.prepare_submission_with_routing(
            request,
            principal,
            false,
            scope,
            routing::LaunchRouting {
                owner_automation,
                ..Default::default()
            },
        )
        .await
    }

    async fn prepare_launch_intent(
        &self,
        intent: &PendingLaunch,
        mut frozen_request: SubmitCommand,
        limiting: &mut Option<disk_usage::ReserveSample>,
    ) -> Result<PreparedSubmission> {
        let principal = if intent.principal == "owner" {
            Principal::Owner
        } else {
            let (id, generation) = intent
                .principal
                .strip_prefix("agent:")
                .and_then(|value| value.split_once(':'))
                .and_then(|(id, generation)| Some((id, generation.parse().ok()?)))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::SourceIntegrity,
                        "queued launch principal is malformed",
                    )
                })?;
            Principal::Agent {
                id: id.to_owned(),
                generation,
            }
        };
        if intent.direct
            && let Some(args) = frozen_request.args.as_object_mut()
        {
            args.remove("admission_mode");
        }
        if frozen_request.args.get("sources").is_some()
            && frozen_request
                .args
                .get(super::sources::RETAINED_SOURCE_SNAPSHOT)
                .is_none()
        {
            let candidate = self
                .capture_queued_source_snapshot(&frozen_request)
                .await?
                .ok_or_else(|| {
                    Error::new(ErrorCode::SourceIntegrity, "source snapshot is missing")
                })?
                .to_value()?;
            if self
                .secret_policy_snapshot()
                .contains_payload_secret(&candidate)
            {
                return Err(Error::new(
                    ErrorCode::SecretInPayload,
                    "queued source contains a known credential",
                ));
            }
            let retained = self
                .inner
                .store
                .retain_launch_source_snapshot(&intent.view.id, &candidate)
                .await?;
            frozen_request.args[super::sources::RETAINED_SOURCE_SNAPSHOT] = retained;
        }
        let prepared = self
            .prepare_queued_launch(
                frozen_request,
                &principal,
                intent.owner_automation,
                SubmissionScope::Queued(limiting),
            )
            .await?;
        let project = if prepared.request.args.get("parent").is_some() {
            self.queued_launch_project(&prepared.request).await?
        } else {
            prepared.request.args["registered_project"]
                .as_str()
                .or_else(|| prepared.request.args["project"].as_str())
                .unwrap_or_default()
                .to_owned()
        };
        if project != intent.view.project {
            return Err(Error::new(
                ErrorCode::BadState,
                "queued launch project identity changed",
            ));
        }
        Ok(prepared)
    }

    /// Stop this group only while its own Account is still full.
    async fn retry_launch(
        &self,
        id: &str,
        scope: &str,
        preparations: &mut u64,
    ) -> Result<LaunchRetry> {
        let id = id.to_owned();
        let Some((intent, request)) = self
            .read_snapshot(move |store| store.pending_launch(&id))
            .await?
        else {
            return Ok(LaunchRetry::Continue);
        };
        let current = intent
            .view
            .reason
            .as_ref()
            .map(|r| r.scope.as_str())
            .filter(|s| s.starts_with("account:"))
            .unwrap_or(&intent.view.id);
        if current != scope {
            return Ok(LaunchRetry::Continue);
        }
        let mut route = intent.route.clone();
        let automatic = intent.owner_automation || intent.principal.starts_with("agent:");
        let mut limiting = None;
        let outcome = async {
            *preparations += 1;
            let prepared = self
                .prepare_launch_intent(&intent, request, &mut limiting)
                .await?;
            route = checked_route(&prepared.request, route.as_deref(), automatic)?;
            let _settings = self.inner.store.settings.read().await;
            let mut store = self.inner.store.admission().await;
            self.check_queued_launch(&store, &prepared.request)?;
            let admission = store.admit_launch_intent(
                &intent,
                CommandSubmission::from(prepared.request)
                    .with_launch_inputs(prepared.owner_rules, prepared.disk_available),
                prepared.workspace,
                now_ms(),
            )?;
            self.publish_locked(&admission.events);
            Ok::<_, Error>(admission)
        }
        .await;
        let error = match outcome {
            Ok(admission) => {
                self.schedule_admission(&admission);
                self.signal_progress();
                return Ok(LaunchRetry::Continue);
            }
            Err(error)
                if error.code == ErrorCode::DaemonUpdateInProgress
                    || self.inner.mode.load(Ordering::SeqCst) != super::MODE_OPEN =>
            {
                return Ok(LaunchRetry::Stop);
            }
            Err(error) => error,
        };
        let wait = account_wait(&error);
        let retry = match &wait {
            Some(next) if next.scope == scope => LaunchRetry::Stop,
            // A release can race persisting the new Account. Read it once
            // after the move so that an earlier empty wake cannot strand it.
            Some(next) => LaunchRetry::Moved(next.scope.clone()),
            None => LaunchRetry::Continue,
        };
        let transient = error.code.is_transient();
        let rejected = wait.is_none()
            && !transient
            && eliot_core::is_deterministic_pre_admission_rejection(error.code.as_str());
        let reason = wait.unwrap_or_else(|| {
            let (changed_by, scope) = match error.code {
                _ if rejected => ("caller", "launch"),
                _ if !transient => ("owner", "launch"),
                ErrorCode::AuthRequired | ErrorCode::ProviderRouteWithheld => {
                    ("automatic", "provider.hold_cleared")
                }
                _ => ("automatic", "launch_wake"),
            };
            LaunchWaitReason {
                code: error.code.as_str().to_owned(),
                scope: scope.into(),
                changed_by: changed_by.into(),
            }
        });
        if rejected || intent.view.reason.as_ref() != Some(&reason) || intent.route != route {
            let mut store = self.inner.store.admission().await;
            if store.is_write_faulted() {
                return Err(error);
            }
            store.note_launch_wait(&intent, reason, route.as_deref(), rejected)?;
            if rejected {
                self.signal_progress();
            }
        }
        Ok(match limiting {
            Some(sample) if error.code == ErrorCode::InsufficientDiskSpace => {
                LaunchRetry::Disk(sample)
            }
            _ => retry,
        })
    }
}

fn checked_route(
    request: &SubmitCommand,
    previous: Option<&str>,
    automatic: bool,
) -> Result<Option<String>> {
    if automatic && request.args.get("profile_choice").is_some() {
        return Ok(None);
    }
    let mut snapshot = request.args["profile_snapshot"].clone();
    if let Some(scopes) = snapshot["capacity_scopes"].as_array_mut() {
        for scope in scopes {
            if let Some(object) = scope.as_object_mut() {
                object.remove("max_live");
            }
        }
    }
    let mut workspace = request.args.get("workspace_preparation").cloned();
    if let Some(object) = workspace.as_mut().and_then(Value::as_object_mut) {
        // Preparation chooses a fresh unused destination on each probe.
        // The repository, frozen base, naming inputs and setup must still match.
        object.remove("worktree_path");
        if object
            .get("generated")
            .and_then(|generated| generated.get("branch"))
            .and_then(Value::as_str)
            .is_none()
        {
            object.remove("requested_branch");
        }
    }
    let digest_for = |snapshot: &Value| {
        eliot_core::api::profile_metadata_digest(&json!({
            "profile":request.args["profile"],"snapshot":snapshot,"workspace":workspace,
        }))
    };
    let digest = digest_for(&snapshot)?;
    let profile = request
        .args
        .get("profile_choice")
        .and_then(|_| request.args["profile"].as_str());
    let route = profile.map_or_else(|| digest.clone(), |profile| format!("{profile}:{digest}"));
    if let Some(previous) = previous
        && previous != route
        && previous != digest
    {
        // Older waits hashed the profile and proxy labels, without their limits.
        // Reproduce that digest only for readback. Never accept other drift.
        if snapshot.get("capacity_scopes").is_none()
            && let Some(name) = request.args["profile"].as_str()
        {
            let mut labels = vec![json!({"scope":format!("profile:{name}")})];
            if let Some(proxy) = snapshot["proxy"].as_str() {
                labels.push(json!({"scope":format!("proxy:{proxy}")}));
            }
            snapshot["capacity_scopes"] = Value::Array(labels);
            let legacy = digest_for(&snapshot)?;
            if previous == legacy
                || profile.is_some_and(|name| previous == format!("{name}:{legacy}"))
            {
                return Ok(Some(previous.to_owned()));
            }
        }
        return Err(Error::new(
            ErrorCode::BadState,
            "queued launch route changed; submit a new intent",
        ));
    }
    Ok(Some(route))
}

fn encode<T: serde::Serialize>(value: T) -> Result<RpcReply<T>> {
    RpcReply::encode_internal(value, "cannot encode launch readback")
}
