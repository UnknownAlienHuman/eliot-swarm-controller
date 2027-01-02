use super::*;
use crate::discovery::{self, Reader};

impl CodexPlugin {
    pub(super) async fn reader(&self, method: &str, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.task_session.is_some(),
            "Codex",
            method,
        )?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Codex"))?;
        let profile = &raw["profile"];
        ensure_reader_harness(profile, "codex", "Codex", method)?;
        let route = CodexRoute::from_profile(profile)?;
        let env = raw
            .get(if method == "quota.read" {
                "environment"
            } else {
                "target_environment"
            })
            .filter(|e| e.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));
        let mut target = target_environment(Some(&env), profile.get("pass_env"))?;
        route.capture_client_secret(
            &target.variables,
            &mut target.secrets,
            &mut target.metadata_secrets,
            false,
        )?;
        route.strip_client_key(&mut target.variables);
        target.variables.retain(|(k, _)| {
            !k.to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("ELIOT_")
        });
        if !initialized.credential.is_empty() {
            target.secrets.push(initialized.credential.clone());
        }
        let cwd = PathBuf::from(
            raw["workspace"]
                .as_str()
                .unwrap_or(&initialized.instance_dir),
        );
        let mut launch = NativeLaunch {
            program: profile["cmd"]
                .as_str()
                .unwrap_or(&crate::settings::load_or_defaults().install.default_program)
                .into(),
            args: route.args_with_native_subagents(profile["native_subagents"].as_str())?,
            cwd: cwd.clone(),
            environment: target.variables,
        };
        let bound = matches!(
            method,
            "native.archive"
                | "native.delete"
                | "native.session_presence"
                | "native.session_history"
                | "task.turn_evidence"
        );
        if bound {
            let store: NativeStoreBinding =
                decode(&profile["native_store_binding"], "Missing Codex store")?;
            if raw["native_scope"]
                .as_str()
                .is_some_and(|s| s != store.native_scope)
            {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "Codex store does not match thread scope",
                ));
            }
            launch = discovery::pinned_launch_for_binding(&launch, &store)?;
        } else if profile["stand_native_store"] == true {
            let path = env[&crate::settings::load_or_defaults().files.sqlite_home_env]
                .as_str()
                .ok_or_else(|| Error::new(ErrorCode::ProfileError, "Missing stand store"))?;
            launch = discovery::pinned_launch(&launch, Path::new(path))?;
        }
        let reader = Reader::open(launch, &target.secrets)
            .await
            .map_err(|mut error| {
                if error.code == ErrorCode::NativeSpawnRefused
                    && let Some(id) = raw["native_ref"].as_str()
                {
                    *error.message = format!("Codex session {id}: {}", error.message);
                }
                error
            })?;
        let client = &reader.client;
        let thread = &raw["native_ref"];
        let mut result = match method {
            "profile.store" | "discover" => {
                let config = reader.config(&cwd).await?;
                let store = reader.store(&config, &env, &cwd)?;
                if method == "discover" {
                    let params: DiscoverParams = decode(raw, "Invalid discovery request")?;
                    discovery::discover(client, params, store.native_scope).await?
                } else {
                    json!(store)
                }
            }
            "model.list" => {
                Self::models(client, profile, raw["qualify_cyber_access_program"] == true).await?
            }
            "quota.read" => discovery::quota(client).await?,
            "native.archive" => {
                client
                    .call_unbounded(
                        &crate::settings::load_or_defaults()
                            .protocol
                            .thread_archive_method,
                        json!({"threadId":thread}),
                    )
                    .await?;
                json!({"archived":true})
            }
            "native.delete" => {
                match client
                    .call_unbounded(
                        &crate::settings::load_or_defaults()
                            .protocol
                            .thread_delete_method,
                        json!({"threadId":thread}),
                    )
                    .await
                {
                    Ok(_) => {}
                    Err(e)
                        if e.code == ErrorCode::NativeRejected
                            && e.message.starts_with(
                                &crate::settings::load_or_defaults().errors.no_rollout_prefix,
                            ) => {}
                    Err(e) => return Err(e),
                }
                json!({"deleted":true})
            }
            "native.session_presence" => {
                let id: String = decode(thread, "Missing Codex thread ID")?;
                let t = read_owned_thread(client, &id).await?;
                if t["id"] != id {
                    return Err(Error::new(
                        ErrorCode::Unknown,
                        "Codex did not return this thread",
                    ));
                }
                json!({"native_scope":raw["native_scope"],"native_ref":id,"present":t["archived"]!=true})
            }
            _ => {
                let r: NativeTurnEvidenceRequest =
                    decode(raw, "Invalid Codex turn evidence request")?;
                let mut reply = json!({"native_scope":r.native_scope,"native_ref":r.native_ref,"turn_id":r.turn_id,"outcome":null});
                if let Some(op) = r.detector_op_id {
                    reply["detector_op_id"] = json!(op);
                    reply["matched_turn_id"] = json!(
                        find_task_detector_turn(client, &r.native_ref, &op, &r.turn_id).await?
                    );
                } else if let Some(turn) = find_owned_turn(
                    client,
                    &r.native_ref,
                    &r.turn_id,
                    r.command_id.as_deref(),
                    Instant::now() + rpc_timeout(),
                )
                .await?
                {
                    if method == "native.session_history" {
                        reply["turn_id"] = turn["id"].clone();
                        let status = serde_json::from_value(turn["status"].clone())
                            .unwrap_or(crate::native::types::NativeTurnStatus::Other);
                        reply["outcome"] = json!(crate::events::turn_outcome(&status));
                        if let Some(message) = turn["items"].as_array().and_then(|items| {
                            items.iter().rfind(|item| {
                                item["type"] == "agentMessage"
                                    && matches!(item["phase"].as_str(), Some("final_answer") | None)
                            })
                        }) {
                            reply["final_text"] = message["text"].clone();
                        }
                    } else if matches!(
                        turn["status"].as_str(),
                        Some("completed" | "interrupted" | "failed")
                    ) {
                        reply["outcome"] = turn["status"].clone();
                    }
                } else {
                    reply["turn_id"] = Value::Null;
                }
                reply
            }
        };
        let mut deleted = reader.finish().await?;
        if method == "native.delete" {
            if let Some(id) = thread.as_str()
                && !deleted.iter().any(|d| d == id)
            {
                deleted.push(id.into());
            }
            result["deleted_native_refs"] = json!(deleted);
        }
        if SecretPolicy::new(target.metadata_secrets.iter()).contains_value(&result) {
            return Err(Error::new(
                ErrorCode::SecretInPayload,
                "Secret in Codex metadata",
            ));
        }
        Ok(result)
    }
    async fn models(client: &NativeClient, snapshot: &Value, qualify: bool) -> Result<Value> {
        let entries = discover_models(client).await?;
        if qualify
            && let Some(program) =
                profile_cyber_access_program(snapshot.get("cyber_access_program"))?
        {
            require_cyber_access_program(&entries, snapshot["model"].as_str(), program)?;
        }
        let default = entries
            .iter()
            .find(|entry| entry.is_default)
            .map(|entry| entry.id.clone());
        let models: Vec<Value> = entries
            .into_iter()
            .map(|entry| {
                json!({
                    "id": entry.id,
                    "display_name": eliot_core::api::harness::native_model_display_name(&entry.display_name),
                    "default": entry.is_default,
                    "efforts": entry.supported_reasoning_efforts.into_iter().map(|effort| effort.reasoning_effort).collect::<Vec<_>>(),
                    "default_effort": entry.default_reasoning_effort,
                })
            })
            .collect();
        Ok(json!({"models": models, "default": default}))
    }
}
