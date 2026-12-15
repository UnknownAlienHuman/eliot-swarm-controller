use super::*;

impl OpenCodePlugin {
    /// Resume: reattach to the exact retained native session in this new
    /// generation. No prompt is ever replayed: the new server serves the
    /// same per-Agent store, the preflight proves the retained session
    /// exists, then proves the realignment target in the live catalogue
    /// and the effective MCP proof before checking the native pending legs.
    /// The model/agent realign to the frozen profile with effective readback,
    /// and readiness adopts the live edge.
    pub(super) async fn resume_start_session(
        &mut self,
        parsed: ParsedStart,
        mut session: AgentSession,
        envelope: Instant,
    ) -> Result<Value> {
        let resume = parsed.resume.as_ref().expect("resume subject admitted");
        if session.server.native_scope() != resume.native_scope {
            return self.fail_unstarted(
                &parsed.params,
                session,
                StartPhase::ResumeRefused,
                Error::new(
                    ErrorCode::ProfileError,
                    "OpenCode resume subject is outside the authenticated native scope",
                ),
            );
        }
        // The resumed serve merges the current project layer again, so the
        // same owner-identity scan runs before the retained session is
        // touched: a project entry added since launch refuses the resume.
        if parsed.local_provider.is_none()
            && let Err(error) = refuse_owner_project_mcp(
                &parsed.workspace,
                &parsed.swarm_executable,
                parsed.mcp_cloud_hostname.as_deref(),
            )
        {
            return self.fail_unstarted(&parsed.params, session, StartPhase::ResumeRefused, error);
        }
        // The scope matched. Keep the previously bound ID even when the
        // native read loses its reply.
        session.session_id = Some(resume.native_ref.clone());
        let deadline = phase_deadline(envelope, RPC_TIMEOUT);
        let retained =
            match Self::resume_read_retained(&session, &resume.native_ref, deadline).await {
                Ok(retained) => retained,
                // Proven absent: the retained session no longer exists, so
                // there is nothing to resume and this generation created
                // nothing. Any other read failure stays unknown: the retained
                // session may still exist.
                Err(error) if error.code == ErrorCode::NotFound => {
                    return self.fail_unstarted(
                        &parsed.params,
                        session,
                        StartPhase::ResumeRefused,
                        error,
                    );
                }
                Err(error) => {
                    return self.report_start_failure(
                        &parsed.params,
                        &session,
                        "resume",
                        StartPoint::AfterDispatch,
                        error,
                    );
                }
            };
        // Read model metadata before any retained-session configuration write.
        let model_catalogue =
            match Self::resume_validate_catalogue(&parsed, &session, &retained, deadline).await {
                Ok(limits) => limits,
                Err(error) => {
                    return self.fail_unstarted(
                        &parsed.params,
                        session,
                        StartPhase::ResumeRefused,
                        error,
                    );
                }
            };
        // Prove effective MCP configuration before any retained-session
        // write, so a refusal here has proven no effect.
        let (mcp_servers, mcp_servers_verified) =
            match Self::prove_agent_mcp(&parsed, &session, deadline).await {
                Ok(proof) => proof,
                Err(error) => {
                    return self.fail_unstarted(
                        &parsed.params,
                        session,
                        StartPhase::ResumeRefused,
                        error,
                    );
                }
            };
        if let Err(error) = Self::resume_verify_idle(&session, &retained.id, deadline).await {
            return self.report_start_failure(
                &parsed.params,
                &session,
                "resume",
                StartPoint::AfterDispatch,
                error,
            );
        }
        let effective = match Self::resume_configure(
            &parsed,
            &session,
            &retained.id,
            mcp_servers,
            mcp_servers_verified,
            model_catalogue,
            deadline,
        )
        .await
        {
            Ok(effective) => effective,
            Err(error) if error.code == ErrorCode::Unknown => {
                return self.report_start_failure(
                    &parsed.params,
                    &session,
                    "resume",
                    StartPoint::AfterDispatch,
                    error,
                );
            }
            Err(error) => {
                return self.fail_unstarted(
                    &parsed.params,
                    session,
                    StartPhase::ResumeRefused,
                    error,
                );
            }
        };
        if let Err(error) = session
            .events
            .resume_ready(
                session.server.native_scope().to_owned(),
                retained.id.clone(),
                effective.clone(),
            )
            .await
        {
            return self.report_start_failure(
                &parsed.params,
                &session,
                "resume",
                StartPoint::AfterDispatch,
                error,
            );
        }
        session.phase = SessionPhase::Ready;
        let requested = start_requested_plan(StartRequestedPlan {
            model: parsed.requested_model.clone(),
            effort: parsed.requested_effort.clone(),
            cwd: parsed.workspace.to_string_lossy().into_owned(),
            ..Default::default()
        });
        let result = start_ready_result(
            &parsed.params,
            session.server.native_scope(),
            &retained.id,
            requested,
            effective,
        );
        self.session = Some(session);
        Ok(result)
    }

    /// Resume read: the retained session must still exist under its exact
    /// id. Proven absence is `not_found` (the retained session no longer exists
    /// in the store — there is nothing to resume); anything ambiguous is `unknown`.
    async fn resume_read_retained(
        session: &AgentSession,
        native_ref: &str,
        deadline: Instant,
    ) -> Result<SessionInfo> {
        let retained = session
            .server
            .http()
            .get_retained_session(native_ref, deadline)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "OpenCode retained session read is unresolved ({})",
                        error.message
                    ),
                )
            })?
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NotFound,
                    "OpenCode retained session no longer exists",
                )
            })?;
        if retained.id != native_ref {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "OpenCode retained session answered with another identity",
            ));
        }
        Ok(retained)
    }

    /// Resume idle legs: the inbox, permission and form lists must all be
    /// empty. Anything pending means a retained execution that this
    /// generation must not adopt.
    async fn resume_verify_idle(
        session: &AgentSession,
        session_id: &str,
        deadline: Instant,
    ) -> Result<()> {
        let (inbox, permissions, forms) =
            Self::resume_leg_counts(session, session_id, deadline).await?;
        if inbox > 0 {
            return Err(Error::new(
                ErrorCode::Unknown,
                "OpenCode retained session still has queued input",
            ));
        }
        if permissions > 0 {
            return Err(Error::new(
                ErrorCode::Unknown,
                "OpenCode retained session still has pending permission requests",
            ));
        }
        if forms > 0 {
            return Err(Error::new(
                ErrorCode::Unknown,
                "OpenCode retained session still has pending forms",
            ));
        }
        Ok(())
    }

    /// Read the three idle legs as pending counts. Any read failure is
    /// unknown: the preflight cannot prove the retained session idle.
    async fn resume_leg_counts(
        session: &AgentSession,
        session_id: &str,
        deadline: Instant,
    ) -> Result<(usize, usize, usize)> {
        let inbox = session
            .server
            .http()
            .list_inbox(session_id, deadline)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "OpenCode resume inbox read is unresolved ({})",
                        error.message
                    ),
                )
            })?;
        let permissions = session
            .server
            .http()
            .list_permissions(session_id, deadline)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "OpenCode resume permission read is unresolved ({})",
                        error.message
                    ),
                )
            })?;
        let forms = session
            .server
            .http()
            .list_forms(session_id, deadline)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "OpenCode resume form read is unresolved ({})",
                        error.message
                    ),
                )
            })?;
        Ok((inbox.len(), permissions.len(), forms.len()))
    }

    /// Read metadata for the resume target before any interrupt or setter.
    /// An unreadable catalogue or an unsupported listed variant settles with
    /// proven no effect. An omitted model row only contributes a diagnostic.
    async fn resume_validate_catalogue(
        parsed: &ParsedStart,
        session: &AgentSession,
        retained: &SessionInfo,
        deadline: Instant,
    ) -> Result<ModelCatalogueReadback> {
        // The realignment target is the inherited overlay's effective
        // model and effort when a resume carries them (the retained
        // session already runs them), else the frozen request. An omitted
        // request keeps the retained server-selected model and variant. A
        // carried model without an effort means the server default.
        let target_model = parsed
            .override_model
            .as_deref()
            .or(parsed.requested_model.as_deref());
        let target_variant = if parsed.override_model.is_some() {
            parsed.override_effort.as_deref()
        } else {
            parsed
                .override_effort
                .as_deref()
                .or(parsed.requested_effort.as_deref())
        };
        // The fragment membership rule matches the create path before any
        // write: a model outside the fragment refuses here. Without scanning
        // workspace files, the resumed serve regenerates its configuration
        // under the same native project-config disable switch, so workspace
        // project layers stay unloaded for the session lifetime.
        if let (Some(provider), Some(target)) = (parsed.local_provider.as_ref(), target_model)
            && !local_provider_contains(provider, target)
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode local provider does not declare the retained model",
            ));
        }
        if target_model.is_none() && target_variant.is_none() {
            return Ok(ModelCatalogueReadback::default());
        }
        let catalogue = session
            .server
            .http()
            .list_native_models(deadline)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::NativeReadback,
                    format!(
                        "OpenCode resume catalogue readback failed ({})",
                        error.message
                    ),
                )
            })?;
        let target_ref = parsed
            .override_model_ref
            .as_ref()
            .or(parsed.model_ref.as_ref());
        let validation_ref = if target_model.is_some() {
            target_ref.ok_or_else(|| {
                Error::new(
                    ErrorCode::SourceIntegrity,
                    "OpenCode resume model is missing its native ref",
                )
            })?
        } else {
            target_ref.or(retained.model.as_ref()).ok_or_else(|| {
                Error::new(
                    ErrorCode::ProfileError,
                    "OpenCode resume configure effort needs a session model",
                )
            })?
        };
        if let (Some(provider), Some(effort)) = (parsed.local_provider.as_ref(), target_variant)
            && !provider.declares_effort(&validation_ref.provider_id, &validation_ref.id, effort)
        {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode local provider model does not declare the retained effort",
            ));
        }
        let id = format!("{}/{}", validation_ref.provider_id, validation_ref.id);
        let selection = ModelSelection::new(
            &id,
            catalogue_entry_for(&catalogue, &validation_ref.provider_id, &validation_ref.id),
        );
        validate_catalogue_effort(&selection, target_variant)?;
        Ok(ModelCatalogueReadback::from_selection(&selection))
    }

    /// Resume configure: realign the retained session's model and agent
    /// to the frozen profile, then prove the effective values with a fresh
    /// `session.get`. The location must be the workspace; the requested
    /// agent must be installed (the switch validates nothing itself).
    /// Catalogue metadata and MCP proof come from the preflight reads.
    async fn resume_configure(
        parsed: &ParsedStart,
        session: &AgentSession,
        session_id: &str,
        mcp_servers: Value,
        mcp_servers_verified: bool,
        model_catalogue: ModelCatalogueReadback,
        deadline: Instant,
    ) -> Result<Value> {
        let current = session
            .server
            .http()
            .get_session(session_id, deadline)
            .await
            .map_err(|error| {
                Error::new(
                    ErrorCode::Unknown,
                    format!(
                        "OpenCode resume configure read is unresolved ({})",
                        error.message
                    ),
                )
            })?;
        let location_ok = current
            .location
            .as_ref()
            .and_then(|location| {
                if location.directory.trim().is_empty() {
                    None
                } else {
                    Some(paths_equal(
                        Path::new(&location.directory),
                        &parsed.workspace,
                    ))
                }
            })
            .unwrap_or(false);
        if !location_ok {
            return Err(Error::new(
                ErrorCode::ProfileError,
                "OpenCode retained session directory is not the frozen workspace",
            ));
        }
        // `deny` profiles prove the retained session still carries the
        // wildcard deny as the last rule of its entire ruleset: a location
        // reload never clears stored session rules, but a session created
        // before the launch path set them is repaired here by preserving the
        // stored rules and appending the deny as the final entry, then
        // re-read. The verification flag below comes from the exact
        // session's final readback, so an already-correct retained session
        // reports true without a repair. An unrepairable, unreadable or
        // contradicted denial fails the resume: the session must not run
        // without it.
        let deny_native_subagents = parsed.native_subagents.as_deref() != Some("allow");
        let repair_needed =
            deny_native_subagents && !OpenCodeHttp::session_subagent_deny_verified(&current);
        if repair_needed {
            let existing = current.permissions.clone().unwrap_or_default();
            Self::resume_repair_subagent_deny(
                session.server.http(),
                session_id,
                &existing,
                deadline,
            )
            .await?;
            let repaired = session
                .server
                .http()
                .get_session(session_id, deadline)
                .await
                .map_err(|error| {
                    Error::new(
                        ErrorCode::Unknown,
                        format!(
                            "OpenCode resume subagent denial readback is unresolved ({})",
                            error.message
                        ),
                    )
                })?;
            if !OpenCodeHttp::session_subagent_deny_verified(&repaired) {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "OpenCode retained session contradicts the applied subagent denial",
                ));
            }
        }
        // The realignment target is the inherited overlay's effective
        // model and effort when a resume carries them (the retained
        // session already runs them), else the frozen request. An omitted
        // request keeps the retained server-selected model and variant. A
        // carried model without an effort means the server default.
        let target_model = parsed
            .override_model
            .as_deref()
            .or(parsed.requested_model.as_deref());
        let target_variant = if parsed.override_model.is_some() {
            parsed.override_effort.as_deref()
        } else {
            parsed
                .override_effort
                .as_deref()
                .or(parsed.requested_effort.as_deref())
        };
        let target_ref = parsed
            .override_model_ref
            .as_ref()
            .or(parsed.model_ref.as_ref());
        let model_needed = target_model.is_some_and(|target| {
            current
                .model
                .as_ref()
                .is_none_or(|model| !model_ref_is(target, model))
        });
        let variant_needed = target_variant.is_some_and(|target| {
            current
                .model
                .as_ref()
                .and_then(|model| model.variant.as_deref())
                != Some(target)
        });
        let agent_needed = parsed
            .requested_agent
            .as_ref()
            .is_some_and(|agent| current.agent.as_ref() != Some(agent));
        if agent_needed {
            let wanted = parsed.requested_agent.clone().expect("agent needed");
            let installed = session
                .server
                .http()
                .list_agents(deadline)
                .await
                .map_err(|error| {
                    Error::new(
                        ErrorCode::Unknown,
                        format!(
                            "OpenCode resume agent read is unresolved ({})",
                            error.message
                        ),
                    )
                })?;
            if !installed.iter().any(|agent| agent == &wanted) {
                return Err(Self::resume_configure_error(
                    Error::new(
                        ErrorCode::ProfileError,
                        format!("OpenCode profile agent {wanted} is not installed"),
                    ),
                    repair_needed,
                ));
            }
            Self::resume_switch(
                session
                    .server
                    .http()
                    .switch_agent(session_id, &wanted, deadline)
                    .await,
                "agent",
            )
            .map_err(|error| Self::resume_configure_error(error, repair_needed))?;
        }
        // Reaching this point proves each requested earlier setter returned success.
        let earlier_write = repair_needed || agent_needed;
        let switch_model = model_needed || variant_needed;
        if switch_model {
            let mut model_ref = match target_ref.cloned() {
                Some(model_ref) => model_ref,
                // An effort-only overlay on a session the server started
                // without reporting a model keeps the retained model and
                // only selects the variant.
                None => current.model.clone().ok_or_else(|| {
                    Self::resume_configure_error(
                        Error::new(
                            ErrorCode::SourceIntegrity,
                            "OpenCode resume needs a model ref for its retained target model",
                        ),
                        earlier_write,
                    )
                })?,
            };
            model_ref.variant = target_variant.map(str::to_owned);
            Self::resume_switch(
                session
                    .server
                    .http()
                    .switch_model(session_id, &model_ref, deadline)
                    .await,
                "model",
            )
            .map_err(|error| Self::resume_configure_error(error, earlier_write))?;
        }
        // The single shared echo verification proves the session runs
        // the realignment target (overlay or frozen), never a reverted
        // value. An omitted request keeps the server default and only
        // re-reads.
        let effective = match target_ref {
            Some(target) => {
                Self::readback_session_model(
                    session.server.http(),
                    session_id,
                    target,
                    target_variant,
                    deadline,
                    "resume configure",
                )
                .await?
            }
            None => session
                .server
                .http()
                .get_session(session_id, deadline)
                .await
                .map_err(|error| {
                    Error::new(
                        ErrorCode::Unknown,
                        format!(
                            "OpenCode resume configure readback is unresolved ({})",
                            error.message
                        ),
                    )
                })?,
        };
        let model_verified = effective.model.is_some();
        let agent_verified = parsed
            .requested_agent
            .as_ref()
            .is_none_or(|agent| effective.agent.as_ref() == Some(agent));
        if !agent_verified {
            return Err(Error::new(
                ErrorCode::Unknown,
                "OpenCode effective agent contradicts the applied configuration",
            ));
        }
        let effective_variant = effective
            .model
            .as_ref()
            .and_then(|model| model.variant.clone());
        let effort_verified = target_variant.is_none_or(|target| {
            effective_variant
                .as_deref()
                .is_some_and(|variant| variant == target)
        });
        if target_variant.is_some() && !effort_verified {
            return Err(Error::new(
                ErrorCode::Unknown,
                "OpenCode effective effort contradicts the applied configuration",
            ));
        }
        // The verification flag comes from this exact session's final
        // readback: the switches above never clear stored permissions, so a
        // repaired or already-correct denial still verifies here, and a
        // denial the switches somehow lost fails closed before readiness.
        let subagents_verified = if deny_native_subagents {
            let verified = OpenCodeHttp::session_subagent_deny_verified(&effective);
            if !verified {
                return Err(Error::new(
                    ErrorCode::Unknown,
                    "OpenCode retained session contradicts the applied subagent denial",
                ));
            }
            true
        } else {
            true
        };
        let (context_limit, output_limit, catalogue_omits_model) = model_catalogue.parts();
        // The regenerated provider fragment still bounds the retained model.
        if let Some(provider) = parsed.local_provider.as_ref()
            && let Some(model) = effective.model.as_ref()
            && !provider.contains_model(&model.provider_id, &model.id)
        {
            return Err(Self::resume_configure_error(
                Error::new(
                    ErrorCode::ProfileError,
                    "OpenCode local provider does not declare the retained model",
                ),
                earlier_write || switch_model,
            ));
        }
        // Keep the effective MCP proof read before the setters.
        Ok(start_effective_readback(StartEffectiveReadback {
            model: effective
                .model
                .as_ref()
                .map(|model| format!("{}/{}", model.provider_id, model.id)),
            model_verified: Some(model_verified),
            effort: effective_variant.clone(),
            effort_verified,
            cwd: Some(
                effective
                    .location
                    .as_ref()
                    .map(|location| location.directory.clone()),
            ),
            mcp_servers: Some((mcp_servers, mcp_servers_verified)),
            mcp_policy: Some(parsed.requested_mcp_policy.as_str().to_owned()),
            catalogue_omits_model,
            context_points: vec![InjectPoint::NextInput],
            extra: vec![
                ("model_variant".to_owned(), json!(effective_variant)),
                ("agent".to_owned(), json!(effective.agent.clone())),
                ("agent_verified".to_owned(), json!(agent_verified)),
                ("context_limit".to_owned(), json!(context_limit)),
                ("output_limit".to_owned(), json!(output_limit)),
                (
                    "native_subagents".to_owned(),
                    json!(if deny_native_subagents {
                        "deny"
                    } else {
                        "allow"
                    }),
                ),
                (
                    "native_subagents_verified".to_owned(),
                    json!(subagents_verified),
                ),
            ],
            ..Default::default()
        }))
    }

    fn resume_configure_error(error: Error, earlier_write: bool) -> Error {
        if !earlier_write || error.code == ErrorCode::Unknown {
            return error;
        }
        let message = format!(
            "OpenCode resume stopped after an accepted retained-session write ({})",
            error.message
        );
        error.with_code(ErrorCode::Unknown).with_message(message)
    }

    /// Repair a retained session that predates the per-session deny ruleset:
    /// `PATCH` the preserved stored rules with the wildcard deny appended as
    /// the final entry, then the caller re-reads. Preserving keeps unrelated
    /// session restrictions; appending as final keeps the deny winning under
    /// last-match-wins evaluation. A refusal proves the installed server
    /// cannot establish the denial, so `deny` profiles fail closed; anything
    /// ambiguous after the write is `unknown` (the ruleset may have been
    /// stored).
    async fn resume_repair_subagent_deny(
        http: &OpenCodeHttp,
        session_id: &str,
        existing: &[PermissionRule],
        deadline: Instant,
    ) -> Result<()> {
        let deny = OpenCodeHttp::with_subagent_deny(existing);
        match http
            .update_session_permissions(session_id, &deny, deadline)
            .await
        {
            Ok(()) => Ok(()),
            Err(HttpOutcome::Rejected { reason, .. }) => Err(Error::new(
                ErrorCode::ProfileError,
                format!("OpenCode retained session cannot carry the subagent denial ({reason})"),
            )),
            Err(HttpOutcome::Unknown { reason }) | Err(HttpOutcome::NotDispatched { reason }) => {
                Err(Error::new(
                    ErrorCode::Unknown,
                    format!("OpenCode resume subagent denial repair is unresolved ({reason})"),
                ))
            }
        }
    }

    /// One resume setter: a 204 admits the write for readback. An
    /// authoritative model refusal preserves the native error.
    fn resume_switch(outcome: std::result::Result<(), HttpOutcome>, what: &str) -> Result<()> {
        match outcome {
            Ok(()) => Ok(()),
            Err(HttpOutcome::Rejected { reason, .. }) if what == "model" => {
                Err(Error::new(ErrorCode::NativeRejected, reason)
                    .with_where("plugin.opencode.start.resume_model")
                    .with_origin(
                        FailureOrigin::Harness,
                        "OpenCode resume model switch returned a native error",
                    ))
            }
            Err(HttpOutcome::Rejected { reason, .. })
            | Err(HttpOutcome::Unknown { reason })
            | Err(HttpOutcome::NotDispatched { reason }) => Err(Error::new(
                ErrorCode::Unknown,
                format!("OpenCode resume {what} switch is unresolved ({reason})"),
            )),
        }
    }
}
