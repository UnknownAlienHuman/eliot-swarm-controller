use super::*;
use crate::rpc_latency::StoreChecks as _;

pub(super) const PREFLIGHT_UNMEASURED: &str = "preflight_unmeasured";

pub(super) fn empty_cleanup_plan() -> CleanupPlan {
    CleanupPlan {
        plan_id: ulid::Ulid::generate().to_string(),
        created_at: now_ms(),
        items: Vec::new(),
        worktree_caches: Vec::new(),
        held_worktrees: Vec::new(),
        inventory_issues: Vec::new(),
        truncated: false,
        continuation: None,
    }
}

impl Router {
    pub(in crate::router) async fn cleanup_plan(
        &self,
        params: RpcParams<'_, CleanupPlanRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<CleanupPlan>> {
        let request = params.decode_with(|raw| {
            coordination::decode_coordination_request(
                raw,
                &self.inner.secrets,
                "cleanup.plan",
                CleanupPlanRequest::validate,
            )
        })?;
        if request.refresh_inventory {
            require_owner(principal)?;
        }
        if let Some(cutoff) = request.stopped_older_than {
            require_owner(principal)?;
            return cleanup_reply(self.stopped_retirement_plan(&request, cutoff).await?);
        }
        if request.stopped_worktree_holds {
            if !matches!(principal, Principal::Owner) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "stopped worktree diagnostics require the Owner",
                ));
            }
            #[cfg(windows)]
            return cleanup_reply(self.stopped_worktree_holds_page(&request).await?);
            #[cfg(not(windows))]
            return Err(Error::new(
                ErrorCode::Unsupported,
                "tagged worktree cache diagnostics require Windows",
            ));
        }
        if let Some(agent) = &request.retire_native_store {
            if !matches!(principal, Principal::Owner) {
                return Err(Error::new(
                    ErrorCode::NotAllowed,
                    "only the Owner can nominate a retired native store",
                ));
            }
            self.register_retired_opencode_store(agent).await?;
        }
        cleanup_reply(
            self.cleanup_plan_page(request, principal, None, false, None)
                .await?,
        )
    }

    pub(super) async fn auto_cleanup_plan(
        &self,
        params: &Value,
        retention_ms: i64,
        retain_for_apply: bool,
    ) -> Result<CleanupPlan> {
        let request = coordination::decode_coordination_request(
            params,
            &self.inner.secrets,
            "cleanup.plan",
            CleanupPlanRequest::validate,
        )?;
        self.cleanup_plan_page(
            request,
            &Principal::Owner,
            Some(retention_ms),
            retain_for_apply,
            None,
        )
        .await
    }

    pub(super) async fn cleanup_plan_page(
        &self,
        mut request: CleanupPlanRequest,
        principal: &Principal,
        auto_cleanup_after_ms: Option<i64>,
        retain_automatic_plan: bool,
        bulk_tally: Option<&mut CleanupTally>,
    ) -> Result<CleanupPlan> {
        let bulk = bulk_tally.is_some();
        let auto_cleanup = auto_cleanup_after_ms.is_some();
        let manual_listing = !auto_cleanup && !bulk;
        let owner = matches!(principal, Principal::Owner);
        let refresh = manual_listing && owner && request.refresh_inventory;
        let call_deadline = Instant::now() + Duration::from_secs(25);
        request.validate()?;
        if request.scope == CleanupScope::Default {
            request.scope = if owner {
                CleanupScope::All
            } else {
                CleanupScope::SelfTree
            };
        }
        if !cfg!(windows)
            || auto_cleanup
            || bulk
            || !matches!(principal, Principal::Owner)
            || !matches!(request.scope, CleanupScope::All | CleanupScope::Project)
            || request.older_than.is_some()
        {
            request.worktree_cache_boot = None;
        }
        let name = principal_name(principal);
        let mut page = request
            .continuation
            .as_deref()
            .map(PlanContinuation::decode)
            .transpose()?
            .unwrap_or_default();
        let mut plan = empty_cleanup_plan();
        let age_order = manual_listing && request.older_than.is_some();
        let binding = cleanup_plan_request_binding(&name, &request, bulk, age_order)?;
        #[cfg(windows)]
        if let Some(boot) = &request.worktree_cache_boot {
            let current = eliot_client::daemon_info(&self.inner.data_root)?;
            if current
                .as_ref()
                .map(eliot_client::DaemonInfo::instance_id)
                .as_ref()
                != Some(boot)
            {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "cleanup preview daemon changed",
                ));
            }
        }
        if (age_order && page.snapshot_seq.is_some() && page.request_binding.is_none())
            || (request.continuation.is_some()
                && page.worktree_cache_boot != request.worktree_cache_boot)
            || page
                .request_binding
                .as_deref()
                .is_some_and(|saved| saved != binding.as_str())
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "cleanup continuation is stale",
            ));
        }
        let lookup_deadline = call_deadline - CLEANUP_PLAN_MAX_PREFLIGHT;
        let lookup_timeout = || {
            Error::new(
                ErrorCode::InventoryTimeout,
                "cleanup inventory exceeded its lookup budget",
            )
        };
        if (!manual_listing || refresh)
            && page.snapshot_seq.is_none()
            && (page.owned_backfill_after != Some(0) || page.owned_root_scan.is_some())
            && self
                .backfill_owned_cleanup_children(
                    &mut page,
                    &name,
                    request.project.as_deref(),
                    &mut plan.inventory_issues,
                )
                .await?
        {
            page.request_binding = Some(binding);
            plan.truncated = true;
            plan.continuation = Some(page.encode()?);
            return Ok(plan);
        }
        if (bulk || refresh) && page.snapshot_seq.is_none() {
            // Backfill within one slice, then freeze the inventory on the
            // first candidate page. Large or slow fleets resume the backfill.
            page.backfill_after = match self
                .backfill_cleanup_inventory(
                    &name,
                    &request,
                    page.backfill_after,
                    &mut plan.inventory_issues,
                )
                .await
            {
                Ok(after) => after,
                Err(error) => match bulk_tally {
                    Some(tally) => {
                        jobs::record_page_error(tally, &error);
                        None
                    }
                    None => return Err(error),
                },
            };
            if page.backfill_after.is_some() {
                page.request_binding = Some(binding);
                plan.truncated = true;
                plan.continuation = Some(page.encode()?);
                return Ok(plan);
            }
        }
        if manual_listing && (owner || request.scope == CleanupScope::SelfTree) {
            let (snapshot, issues) = timeout_at(lookup_deadline, self.inner.store.admission())
                .await
                .map_err(|_| lookup_timeout())?
                .cleanup_listing_snapshot(page.snapshot_seq, owner)?;
            page.snapshot_seq = Some(snapshot);
            plan.inventory_issues.extend(issues);
        }
        let (safe_projects, kept_projects, regs_revision): (Vec<_>, Vec<_>, Option<String>) =
            if auto_cleanup || bulk {
                if page.safe_skipped != 0
                    || page.kept_skipped != 0
                    || page.regs_revision.is_some()
                    || page.safe_ids.is_some()
                    || page.kept_ids.is_some()
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "cleanup continuation is stale",
                    ));
                }
                (Vec::new(), Vec::new(), None)
            } else if owner {
                let (registrations, revision) =
                    timeout_at(lookup_deadline, self.plan_project_registrations(&request))
                        .await
                        .map_err(|_| lookup_timeout())??;
                let (safe, kept): (Vec<_>, Vec<_>) = registrations
                    .into_iter()
                    .partition(|item| item.verdict == "safe");
                if page.safe_skipped != 0
                    || page.kept_skipped != 0
                    || page.regs_revision.is_some()
                    || page.safe_ids.is_some()
                    || page.kept_ids.is_some()
                {
                    // Offsets index a project set by position: a changed
                    // settings revision restarts the whole listing instead
                    // of skipping into a different set.
                    if page.regs_revision != revision {
                        return Err(Error::new(
                            ErrorCode::Invalid,
                            "cleanup continuation is stale",
                        ));
                    }
                    // Verdicts move without touching the settings revision:
                    // a checkout appearing or disappearing reclassifies its
                    // project between kept and safe. The saved offsets would
                    // then skip or repeat a registration, so the ordered ids
                    // and verdict bands must still match exactly.
                    if !continuation_order_valid(&page, &revision, &safe, &kept) {
                        return Err(Error::new(
                            ErrorCode::Invalid,
                            "cleanup continuation is stale",
                        ));
                    }
                }
                (safe, kept, revision)
            } else {
                // The backfill cursor is not project state: Agents page the
                // fleet scan with it while carrying no registration offsets.
                if page.safe_skipped != 0
                    || page.kept_skipped != 0
                    || page.regs_revision.is_some()
                    || page.safe_ids.is_some()
                    || page.kept_ids.is_some()
                {
                    return Err(Error::new(
                        ErrorCode::Invalid,
                        "cleanup continuation is stale",
                    ));
                }
                (Vec::new(), Vec::new(), None)
            };
        // The token pins the full ordered traversal behind the offsets, so
        // a reclassified project is detected on the next page instead of
        // skipping or repeating a registration. Non-owners never carry
        // project state: any such token in their hands is stale.
        let (safe_ids, kept_ids): (Option<Vec<String>>, Option<Vec<String>>) =
            if matches!(principal, Principal::Owner) && !auto_cleanup && !bulk {
                (
                    Some(project_ids(&safe_projects)),
                    Some(project_ids(&kept_projects)),
                )
            } else {
                (None, None)
            };
        let safe_total = safe_projects.len();
        let kept_total = kept_projects.len();
        let mut shown_safe = Vec::new();
        for item in safe_projects
            .into_iter()
            .skip(page.safe_skipped)
            .take(MAX_CLEANUP_ITEMS)
        {
            shown_safe.push(item);
        }
        let artifact_limit = MAX_CLEANUP_ITEMS - shown_safe.len();
        let mut inventory_cursor = page.clone();
        let eliot_store::CleanupInventoryPage {
            artifacts,
            inventory_issues,
            truncated: artifacts_truncated,
            snapshot_seq,
            next,
        } = loop {
            let inventory = if manual_listing {
                let readers = self.inner.projection_readers.clone();
                let name = name.clone();
                let request = request.clone();
                let cursor = inventory_cursor.clone();
                timeout_at(
                    lookup_deadline,
                    tokio::task::spawn_blocking(move || {
                        readers.snapshot()?.cleanup_manual_inventory(
                            &name,
                            &request,
                            &cursor,
                            artifact_limit,
                            lookup_deadline.into_std(),
                        )
                    }),
                )
                .await
                .map_err(|_| lookup_timeout())?
                .map_err(|_| Error::new(ErrorCode::Internal, "cleanup inventory reader failed"))??
            } else {
                self.inner.store.read(|reader| {
                    reader.cleanup_inventory(
                        &name,
                        &request,
                        &inventory_cursor,
                        artifact_limit,
                        auto_cleanup,
                        bulk,
                    )
                })?
            };
            if !manual_listing
                || !inventory.truncated
                || !inventory.artifacts.is_empty()
                || artifact_limit == 0
            {
                break inventory;
            }
            // A scoped listing can cross a slice with no authorized rows.
            // Continue inside the request against the same watermark.
            inventory_cursor.snapshot_seq = Some(inventory.snapshot_seq);
            inventory_cursor.inventory_key = Some(inventory.next);
            self.check_cleanup_worker_shutdown()?;
            tokio::task::yield_now().await;
        };
        plan.inventory_issues.extend(inventory_issues);
        // The Store page is also the durable plan/receipt boundary. Start all
        // its read-only probes together and restore ledger order for the cursor.
        let deadline = (Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT).min(call_deadline);
        let middle = futures_util::future::try_join_all(artifacts.into_iter().map(|item| async {
            if manual_listing {
                self.classify_manual_cleanup(item.artifact, deadline, &name)
                    .await
            } else {
                self.classify_cleanup_candidate(
                    item.artifact,
                    auto_cleanup_after_ms,
                    bulk,
                    call_deadline,
                )
                .await
            }
        }))
        .await?;
        let (items, safe_shown, kept_shown) =
            merge_cleanup_page(shown_safe, middle, kept_projects, page.kept_skipped);
        plan.items = items;
        for item in &mut plan.items {
            if item.verdict == "safe"
                && item
                    .native_cascade
                    .iter()
                    .flatten()
                    .filter_map(|child| child.artifact.as_ref())
                    .any(|row| {
                        request
                            .older_than
                            .is_some_and(|cutoff| row.created_at >= cutoff)
                            || row
                                .expires_at
                                .is_some_and(|expiry| expiry > plan.created_at)
                            || request
                                .project
                                .as_ref()
                                .is_some_and(|project| &row.project != project)
                    })
            {
                item.verdict = "keep".to_owned();
                item.reason = ErrorCode::NativeDeleteRefused.as_str().to_owned();
            }
        }
        // Project rows consume page slots: when they displace artifact rows
        // off a full Store page, the listing continues even though the
        // Store reported no truncation of its own.
        plan.truncated = artifacts_truncated
            || page.safe_skipped + safe_shown < safe_total
            || page.kept_skipped + kept_shown < kept_total;
        #[cfg(windows)]
        self.attach_worktree_cache_preview(&request, &mut page, &mut plan, &binding, call_deadline)
            .await;
        let listing = manual_listing.then(|| {
            format!(
                "{binding}:{snapshot_seq}:{}",
                regs_revision.as_deref().unwrap_or_default()
            )
        });
        if plan.truncated {
            plan.continuation = Some(
                PlanContinuation {
                    artifact_after: None,
                    safe_skipped: page.safe_skipped + safe_shown,
                    kept_skipped: page.kept_skipped + kept_shown,
                    regs_revision,
                    snapshot_seq: Some(snapshot_seq),
                    safe_ids,
                    kept_ids,
                    backfill_after: None,
                    owned_backfill_after: None,
                    owned_root_scan: None,
                    worktree_cache_scan: page.worktree_cache_scan,
                    worktree_cache_boot: page.worktree_cache_boot,
                    inventory_rank: None,
                    inventory_seq_after: None,
                    inventory_key: Some(next),
                    request_binding: Some(binding),
                }
                .encode()?,
            );
        }
        let retain_plan = if bulk {
            false
        } else if auto_cleanup {
            retain_automatic_plan && plan.items.iter().any(|item| item.verdict == "safe")
        } else {
            !plan.items.is_empty() || !plan.truncated
        };
        if retain_plan {
            self.inner
                .store
                .retain_cleanup_plan_page(&name, &plan, listing.as_deref())
                .await?;
        }
        Ok(plan)
    }

    async fn classify_cleanup_candidate(
        &self,
        artifact: ArtifactView,
        auto_cleanup_after_ms: Option<i64>,
        bulk: bool,
        call_deadline: Instant,
    ) -> Result<CleanupCandidate> {
        let auto_cleanup = auto_cleanup_after_ms.is_some();
        let mut candidate = cleanup_candidate(artifact);
        let ownership_root = auto_cleanup
            && candidate.artifact.kind == ArtifactKind::Other
            && candidate.artifact.state == "ownership_root"
            && candidate.artifact.purpose == SWARM_ARTIFACT_ROOT_PURPOSE;
        if candidate.artifact.state != "registered" && !ownership_root {
            return Ok(candidate);
        }
        if let Err(error) = self.require_cleanup_ownership(&candidate.artifact).await {
            cleanup_plan_refusal(&mut candidate, bulk, error);
            return Ok(candidate);
        }
        let mut retention_reason = None;
        if let Some(retention_ms) = auto_cleanup_after_ms {
            match self
                .automatic_cleanup_keep_reason(&candidate.artifact, retention_ms, now_ms(), false)
                .await
            {
                Ok(Some(reason)) => {
                    if auto_cleanup
                        && candidate.artifact.kind == ArtifactKind::Worktree
                        && reason == ErrorCode::RetentionAge
                    {
                        // Classify age-ineligible worktrees too, so dirty
                        // and unmerged work remains visible with its size.
                        retention_reason = Some(reason);
                    } else {
                        candidate.reason = reason.as_str().to_owned();
                        return Ok(candidate);
                    }
                }
                Err(error) => {
                    candidate.reason = error.code.as_str().to_owned();
                    return Ok(candidate);
                }
                Ok(None) => {}
            }
        }
        if auto_cleanup
            && matches!(
                candidate.artifact.kind,
                ArtifactKind::Branch | ArtifactKind::NativeSession
            )
        {
            candidate.reason = "manual_only".to_owned();
            return Ok(candidate);
        }
        if candidate.artifact.kind == ArtifactKind::Worktree {
            self.classify_worktree(
                &mut candidate,
                auto_cleanup,
                true,
                retention_reason.is_some(),
                Instant::now() + CLEANUP_PLAN_MAX_PREFLIGHT,
            )
            .await;
            if bulk && cleanup_operation_failed(&candidate.reason) {
                candidate.verdict = "failed".to_owned();
            }
            if candidate.verdict == "safe"
                && candidate.reason != EARLY_RECLAIM
                && let Some(reason) = retention_reason
            {
                candidate.verdict = "keep".to_owned();
                candidate.reason = reason.as_str().to_owned();
            }
        } else if candidate.artifact.kind == ArtifactKind::Branch {
            if !self.cleanup_plan_agent_gate(&mut candidate, bulk).await? {
                return Ok(candidate);
            }
            if let Err(error) = self.classify_cleanup_branch(&mut candidate).await {
                cleanup_plan_refusal(&mut candidate, bulk, error);
            }
        } else if candidate.artifact.kind == ArtifactKind::NativeSession {
            if self.cleanup_plan_agent_gate(&mut candidate, bulk).await? {
                match self.prepare_native_cleanup("owner", &mut candidate).await {
                    Ok(()) => candidate.verdict = "safe".to_owned(),
                    Err(error) => {
                        candidate.verdict = "failed".to_owned();
                        cleanup_plan_refusal(&mut candidate, bulk, error);
                    }
                }
            }
        } else if self.cleanup_plan_agent_gate(&mut candidate, bulk).await? {
            let scan_budget = if bulk {
                Duration::from_secs(120)
            } else {
                call_deadline.saturating_duration_since(Instant::now())
            };
            match self
                .cleanup_preflight(&candidate.artifact, scan_budget)
                .await
            {
                Ok((bytes, absent)) => {
                    candidate.bytes = Some(bytes);
                    // Absence bypasses the normal root check, but cannot release
                    // descendant custody. Admission still rechecks every removal.
                    if ownership_root && absent {
                        let root = candidate.artifact.clone();
                        match self
                            .read_snapshot(move |s| s.cleanup_root_has_descendants(&root))
                            .await
                        {
                            Ok(false) => {}
                            Ok(true) => {
                                candidate.reason = "registered_descendants".to_owned();
                                return Ok(candidate);
                            }
                            Err(error) => {
                                cleanup_plan_refusal(&mut candidate, bulk, error);
                                return Ok(candidate);
                            }
                        }
                    }
                    candidate.verdict = "safe".to_owned();
                    candidate.reason = if absent {
                        "already_absent"
                    } else if ownership_root {
                        "terminal_owned_artifact_root"
                    } else if is_stand_artifact(&candidate.artifact) {
                        "expired_stand"
                    } else {
                        "terminal_owned_artifact"
                    }
                    .to_owned();
                }
                Err(error) => cleanup_plan_refusal(&mut candidate, bulk, error),
            }
        }
        Ok(candidate)
    }

    async fn classify_manual_cleanup(
        &self,
        artifact: ArtifactView,
        deadline: Instant,
        principal: &str,
    ) -> Result<CleanupCandidate> {
        let mut candidate = cleanup_candidate(artifact);
        if candidate.artifact.state != "registered" {
            if candidate.artifact.kind == ArtifactKind::NativeSession
                && matches!(candidate.artifact.state.as_str(), "unknown" | "removed")
                && let Some((author, request, outcome)) = self
                    .read_snapshot({
                        let id = candidate.artifact.id.clone();
                        move |store| store.pending_native_cleanup(&id)
                    })
                    .await?
                && (principal == "owner" || principal == author)
            {
                candidate.native_cascade = outcome.native_cascade.map(|mut children| {
                    children.retain(|child| {
                        !child.already_removed()
                            && !outcome.native_effects.contains(&child.native_ref)
                    });
                    children
                });
                if candidate.artifact.state == "removed" {
                    candidate.reason = "native_cascade_unproved".to_owned();
                }
                candidate.detail = Some(format!(
                    "Unsettled cleanup.apply {} on plan {}",
                    request.id, request.plan_id
                ));
            }
            return Ok(candidate);
        }
        let Ok(eligible) = timeout_at(
            deadline,
            self.cleanup_plan_agent_gate(&mut candidate, false),
        )
        .await
        else {
            candidate.verdict = "unmeasured".to_owned();
            candidate.reason = PREFLIGHT_UNMEASURED.to_owned();
            return Ok(candidate);
        };
        if !eligible? {
            return Ok(candidate);
        }
        let classify = async {
            if candidate.artifact.kind != ArtifactKind::Worktree {
                self.require_cleanup_ownership(&candidate.artifact).await?;
            }
            match candidate.artifact.kind {
                ArtifactKind::Worktree => {
                    self.classify_worktree(&mut candidate, false, true, false, deadline)
                        .await;
                }
                ArtifactKind::Branch => {
                    self.classify_cleanup_branch(&mut candidate).await?;
                }
                ArtifactKind::NativeSession => {
                    self.prepare_native_cleanup(principal, &mut candidate)
                        .await?;
                    candidate.verdict = "safe".to_owned();
                }
                _ => {
                    let (bytes, absent) = self
                        .cleanup_preflight_inner(&candidate.artifact, None)
                        .await?;
                    candidate.verdict = "safe".to_owned();
                    candidate.reason = if absent {
                        "already_absent"
                    } else if is_stand_artifact(&candidate.artifact) {
                        "expired_stand"
                    } else {
                        "terminal_owned_artifact"
                    }
                    .to_owned();
                    candidate.bytes = absent.then_some(bytes);
                }
            }
            Ok(())
        };
        match timeout_at(deadline, classify).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => cleanup_plan_refusal(&mut candidate, false, error),
            Err(_) => {
                candidate.verdict = "unmeasured".to_owned();
                candidate.reason = PREFLIGHT_UNMEASURED.to_owned();
            }
        }
        Ok(candidate)
    }

    async fn cleanup_plan_agent_gate(
        &self,
        candidate: &mut CleanupCandidate,
        bulk: bool,
    ) -> Result<bool> {
        let eligible = self.inner.store.read(|store| {
            if candidate.artifact.kind == ArtifactKind::NativeSession {
                let agent = store.get_agent(&candidate.artifact.agent)?;
                let supported = agent.as_ref().is_some_and(|agent| {
                    swarm_created_session_agent(agent)
                        && (native_archive_supported(&candidate.artifact.purpose)
                            || (agent.state.is_terminal()
                                && native_delete_supported(&candidate.artifact.purpose)))
                });
                if !supported {
                    candidate.reason = "no_native_archive".to_owned();
                    return Ok(false);
                }
                if agent.as_ref().is_some_and(needs_owner_native_subtree) {
                    candidate.verdict = "failed".to_owned();
                    candidate.reason = ErrorCode::NativeDeleteRefused.as_str().to_owned();
                    candidate.detail = Some(
                        "Use the explicit Owner Agent delete with native subtree authorization."
                            .to_owned(),
                    );
                    return Ok(false);
                }
                candidate.reason = if agent.is_some_and(|agent| {
                    agent.state.is_terminal() && native_delete_supported(&agent.harness)
                }) {
                    "native_delete_pending"
                } else {
                    "native_archive_pending"
                }
                .to_owned();
            }
            if let Some(reason) = store.cleanup_agent_hold(&candidate.artifact)? {
                candidate.reason =
                    if store.cleanup_has_retained_unknown_turn(&candidate.artifact)? {
                        "retained_unknown_turn".to_owned()
                    } else {
                        reason
                    };
                return Ok(false);
            }
            Ok(true)
        });
        match eligible {
            Err(error) if bulk && !self.inner.store.admission().await.is_write_faulted() => {
                candidate.verdict = "failed".to_owned();
                candidate.reason = error.code.as_str().to_owned();
                Ok(false)
            }
            result => result,
        }
    }
}

/// Ordered project ids of one verdict band, in traversal order. The
/// continuation pins these so a reclassified project (same settings
/// revision, different verdict) is detected instead of skipped or repeated.
fn project_ids(candidates: &[CleanupCandidate]) -> Vec<String> {
    candidates
        .iter()
        .map(|item| item.artifact.project.clone())
        .collect()
}

pub(super) fn cleanup_plan_request_binding(
    principal: &str,
    request: &CleanupPlanRequest,
    bulk: bool,
    age_order: bool,
) -> Result<String> {
    #[derive(serde::Serialize)]
    struct PlanBinding<'a> {
        principal: &'a str,
        scope: CleanupScope,
        project: Option<&'a str>,
        older_than: Option<i64>,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        bulk: bool,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        age_order: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        worktree_cache_boot: Option<&'a str>,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        refresh_inventory: bool,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        stopped_worktree_holds: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        stopped_older_than: Option<i64>,
    }
    let value = serde_json::to_value(PlanBinding {
        principal,
        scope: request.scope,
        project: request.project.as_deref(),
        older_than: request.older_than,
        bulk,
        age_order,
        worktree_cache_boot: request.worktree_cache_boot.as_deref(),
        refresh_inventory: request.refresh_inventory,
        stopped_worktree_holds: request.stopped_worktree_holds,
        stopped_older_than: request.stopped_older_than,
    })
    .map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "cleanup request binding could not encode",
        )
    })?;
    let digest = eliot_core::canonical_json_sha256(&value).map_err(|_| {
        Error::new(
            ErrorCode::Internal,
            "cleanup request binding could not encode",
        )
    })?;
    let mut binding = String::with_capacity(64);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in digest {
        binding.push(HEX[(byte >> 4) as usize] as char);
        binding.push(HEX[(byte & 0x0f) as usize] as char);
    }
    Ok(binding)
}

/// Whether a continued page may reuse its offsets: the settings revision
/// matches and the ordered project ids and verdict bands are unchanged. A
/// checkout appearing or disappearing reclassifies its project without
/// moving the revision; the saved positional offsets would then skip or
/// repeat a registration, so the page is stale instead.
fn continuation_order_valid(
    page: &PlanContinuation,
    revision: &Option<String>,
    safe: &[CleanupCandidate],
    kept: &[CleanupCandidate],
) -> bool {
    page.regs_revision == *revision
        && page.safe_ids.as_ref() == Some(&project_ids(safe))
        && page.kept_ids.as_ref() == Some(&project_ids(kept))
}

/// Splice one listing page in final candidate order: the already-offset
/// safe project rows, the classified artifact page, then the kept rows.
/// Caps the merged page at `MAX_CLEANUP_ITEMS` and reports how many
/// project rows each side contributed, so the continuation skips exactly
/// the rows already emitted (registration ids are minted fresh per plan
/// and can never serve as cursors).
fn merge_cleanup_page(
    safe: Vec<CleanupCandidate>,
    middle: Vec<CleanupCandidate>,
    kept: Vec<CleanupCandidate>,
    kept_skipped: usize,
) -> (Vec<CleanupCandidate>, usize, usize) {
    let safe_shown = safe.len();
    let mut items = safe;
    let room = MAX_CLEANUP_ITEMS - items.len();
    items.extend(middle.into_iter().take(room));
    let mut kept_shown = 0_usize;
    for item in kept
        .into_iter()
        .skip(kept_skipped)
        .take(MAX_CLEANUP_ITEMS - items.len())
    {
        items.push(item);
        kept_shown += 1;
    }
    (items, safe_shown, kept_shown)
}

fn cleanup_candidate(artifact: ArtifactView) -> CleanupCandidate {
    CleanupCandidate {
        reason: artifact.state.clone(),
        artifact,
        verdict: "keep".to_owned(),
        bytes: None,
        native_cascade: None,
        stopped_retirement: None,
        detail: None,
    }
}

pub(super) fn cleanup_plan_refusal(candidate: &mut CleanupCandidate, bulk: bool, error: Error) {
    if bulk && cleanup_operation_failed(error.code.as_str()) {
        candidate.verdict = "failed".to_owned();
    }
    candidate.reason = error.code.as_str().to_owned();
}

#[cfg(test)]
#[test]
fn legacy_refresh_binds_to_the_preview_continuation() {
    let mut request: CleanupPlanRequest =
        serde_json::from_value(serde_json::json!({"scope": "all"})).unwrap();
    assert!(!request.refresh_inventory);
    let ordinary = cleanup_plan_request_binding("owner", &request, false, false).unwrap();
    request.refresh_inventory = true;
    request.validate().unwrap();
    assert_ne!(
        ordinary,
        cleanup_plan_request_binding("owner", &request, false, false).unwrap()
    );
    request.scope = CleanupScope::SelfTree;
    assert!(request.validate().is_err());
}
