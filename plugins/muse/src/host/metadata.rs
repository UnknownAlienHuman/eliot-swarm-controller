#[cfg(windows)]
use super::history::{latest_native_turn_in_events, read_backward_page};
use super::*;
use eliot_core::api::TurnResolveStatus;
use eliot_plugin::protocol::NativeTurnEvidenceRequest;
use eliot_plugin::session::{
    ensure_dedicated_reader, ensure_reader_harness, model_catalogue_profile, required_native_cmd,
};
use std::io::{BufRead, BufReader, Read};
use std::path::PathBuf;

fn project_model_catalog(
    models: Vec<crate::native::types::NativeModelCatalogEntry>,
) -> (Vec<serde_json::Value>, Option<String>) {
    let default_id = models
        .iter()
        .find(|entry| entry.is_default == Some(true))
        .map(|entry| entry.model_id.clone());
    let projected = models
        .into_iter()
        .map(|entry| {
            let efforts = match entry.variants {
                Some(crate::native::types::NativeModelEffortVariants::Known(variants)) => {
                    Some(variants)
                }
                _ => None,
            };
            let is_default = entry.is_default == Some(true);
            let display_name = entry
                .model_id
                .strip_suffix("-contributor")
                .map(|id| format!("{id} (Contributor)"))
                .or(entry.display_label);
            serde_json::json!({
                "id": entry.model_id,
                "display_name": display_name.as_deref().and_then(eliot_core::api::harness::native_model_display_name),
                "default": is_default,
                "efforts": efforts,
            })
        })
        .collect();
    (projected, default_id)
}

impl MusePlugin {
    /// Recover only a terminal record for the retained native session and run.
    /// A fresh metadata host never resumes the session or sends a turn.
    pub(super) async fn historical_turn_evidence(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some(),
            "Muse",
            "native.turn_evidence",
        )?;
        let request: NativeTurnEvidenceRequest =
            decode(raw, "Muse native turn evidence binding is invalid")?;
        ensure_reader_harness(&request.profile, "muse", "Muse", "native.turn_evidence")?;
        if request.detector_op_id.is_some()
            || !eliot_plugin::turn_readback::is_native_uuid(&request.native_ref)
            || !eliot_plugin::turn_readback::is_native_uuid(&request.turn_id)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "Muse historical turn requires native session and run IDs",
            ));
        }
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Muse"))?;
        let program = required_native_cmd(
            &request.profile,
            "Muse native turn evidence requires a discovered native cmd",
        )?;
        let environment = target_environment(
            Some(&request.target_environment),
            request.profile.get("pass_env"),
            "Muse",
        )?;
        let launch = NativeLaunch {
            program: OsString::from(program),
            args: vec![OsString::from("serve")],
            cwd: Path::new(&initialized.instance_dir).to_path_buf(),
            environment: environment.variables,
        };
        let policy = SecretPolicy::new(environment.secrets.iter());
        let mut native = NativeProcess::spawn(launch, policy).await?;
        let client = native.client();
        let deadline = Instant::now() + std::time::Duration::from_secs(20);
        let read = async {
            let identity_value = client
                .call(
                    "initialize",
                    serde_json::to_value(native_initialize_params(true, None)).map_err(|_| {
                        Error::new(
                            ErrorCode::Internal,
                            "Muse initialize params could not be encoded",
                        )
                    })?,
                    deadline,
                )
                .await?;
            let identity: crate::native::types::NativeInitializeResult =
                serde_json::from_value(identity_value.clone()).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse initialize response was invalid",
                    )
                })?;
            let release_qualified = identity_value
                .pointer("/serverInfo/version")
                .and_then(Value::as_str)
                == Some("1.4.25");
            let durable_protocol = identity_value
                .get("sessionDurability")
                .and_then(Value::as_str)
                == Some("durable");
            let native_scope_matches = muse_scope(&identity.muse_home) == request.native_scope;
            if !release_qualified || !durable_protocol || !native_scope_matches {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "Muse history reader did not prove the retained native scope and durable protocol",
                ));
            }
            client.notify("initialized", None, deadline).await?;
            // A persisted view can synthesize a failed completion from an
            // unfinished run prefix. Only the raw durable run terminal is
            // sufficient for historical settlement.
            let home = PathBuf::from(identity.muse_home);
            let session_id = request.native_ref.clone();
            let run_id = request.turn_id.clone();
            let outcome = tokio::task::spawn_blocking(move || {
                read_durable_muse_terminal(&home, &session_id, &run_id, deadline)
            })
            .await
            .map_err(|_| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse history reader stopped unexpectedly",
                )
            })??;
            Ok(json!({"native_scope":request.native_scope,
                "native_ref":request.native_ref,"turn_id":request.turn_id,"outcome":outcome}))
        };
        let result = tokio::time::timeout_at(deadline, read)
            .await
            .unwrap_or_else(|_| {
                Err(Error::new(
                    ErrorCode::Unavailable,
                    "Muse history reader exceeded its deadline",
                ))
            });
        let close = native
            .terminate(false, Instant::now() + std::time::Duration::from_secs(3))
            .await;
        close?;
        result
    }

    /// Read-only native model catalogue for `harness.models`. A dedicated
    /// reader instance queries `model/list` on a transient `muse serve`
    /// and refreshes only an empty snapshot. No session, no turn, no input
    /// and no inference. The native `isDefault` marker (when the installed
    /// host supplies it) projects as the catalogue default; absent or
    /// all-false stays unknown and is never invented by list order.
    pub(super) async fn model_list(&self, raw: &Value) -> Result<Value> {
        let snapshot = model_catalogue_profile(
            raw,
            self.session.is_some() || self.failed_start.is_some(),
            "muse",
            "Muse",
            false,
        )?;
        let program =
            required_native_cmd(snapshot, "Muse model.list requires a discovered native cmd")?;
        let cwd = std::env::current_dir().map_err(|_| {
            Error::new(
                ErrorCode::Internal,
                "Muse model.list could not read its cwd",
            )
        })?;
        let initialized = self
            .initialized
            .as_ref()
            .ok_or_else(|| not_initialized("Muse"))?;
        let environment = target_environment(
            raw.get("target_environment"),
            snapshot.get("pass_env"),
            "Muse",
        )?;
        let launch = NativeLaunch {
            program: OsString::from(program),
            args: vec![OsString::from("serve")],
            cwd,
            environment: environment.variables,
        };
        let policy = SecretPolicy::new(environment.secrets.iter().chain([&initialized.credential]));
        let mut host = catalogue::CatalogueHost::open(
            &launch,
            Path::new(&initialized.instance_dir),
            &policy,
            false,
            true,
        )
        .await?;
        host.close().await?;
        if host.catalogue.models.is_empty() && host.refresh_failed() {
            return Err(host.catalogue_error(Error::new(
                ErrorCode::NativeModelUnavailable,
                "Muse model/list still returned an empty catalogue",
            )));
        }
        catalogue::include_cached_contributors(
            &mut host.catalogue,
            Path::new(&host.identity.muse_home),
        );
        let (models, default_id) = project_model_catalog(host.catalogue.models);
        Ok(json!({"models": models, "default": default_id}))
    }

    /// Read-only proof of the exact external session and its released native lease.
    pub(super) async fn task_external_probe(&self, raw: &Value) -> Result<Value> {
        #[cfg(not(windows))]
        {
            let _ = raw;
            Err(Error::new(
                ErrorCode::Unsupported,
                "Muse external Task adoption is supported only on Windows",
            ))
        }
        #[cfg(windows)]
        {
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Probe {
                profile: Value,
                target_environment: Value,
                workspace: String,
                native: eliot_core::TaskNativeSession,
                model: String,
            }
            let probe: Probe = decode(raw, "Muse external Task probe params are invalid")?;
            probe.native.validate()?;
            let initialized = self
                .initialized
                .as_ref()
                .filter(|instance| instance.credential.is_empty())
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NotAllowed,
                        "Muse external Task probe requires a credentialless reader",
                    )
                })?;
            let workspace = Path::new(&probe.workspace).canonicalize().map_err(|_| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse external Task workspace could not be canonicalized",
                )
            })?;
            if !workspace.is_dir() {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Muse external Task workspace is not a directory",
                ));
            }
            let snapshot = model_catalogue_profile(&probe.profile, false, "muse", "Muse", false)?;
            let program = required_native_cmd(
                snapshot,
                "Muse external Task probe requires a discovered native cmd",
            )?;
            let environment = target_environment(
                Some(&probe.target_environment),
                snapshot.get("pass_env"),
                "Muse",
            )?;
            let policy =
                SecretPolicy::new(environment.secrets.iter().chain([&initialized.credential]));
            let launch = NativeLaunch {
                program: OsString::from(program),
                args: vec![OsString::from("serve")],
                cwd: workspace.clone(),
                environment: environment.variables,
            };
            let mut native = NativeProcess::spawn(launch, policy).await?;
            let client = native.client();
            let deadline = Instant::now() + RPC_TIMEOUT;
            let result = async {
                let identity_value = client
                    .call(
                        "initialize",
                        serde_json::to_value(native_initialize_params(true, Some("userShell"))).map_err(|_| {
                            Error::new(
                                ErrorCode::Internal,
                                "Muse initialize params could not be encoded",
                            )
                        })?,
                        deadline,
                    )
                    .await?;
                let identity: crate::native::types::NativeInitializeResult =
                    serde_json::from_value(identity_value.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse initialize response was invalid",
                        )
                    })?;
                let release_qualified = identity_value
                    .pointer("/serverInfo/version")
                    .and_then(Value::as_str)
                    == Some("1.4.25");
                let experimental_api_enabled = identity_value
                    .get("experimentalApi")
                    .and_then(Value::as_bool)
                    == Some(true);
                let durable_protocol = identity_value
                    .get("sessionDurability")
                    .and_then(Value::as_str)
                    == Some("durable");
                let user_shell_granted = identity
                    .granted_capabilities
                    .iter()
                    .any(|capability| capability == "userShell");
                if !release_qualified
                    || !experimental_api_enabled
                    || !durable_protocol
                    || !user_shell_granted
                {
                    return Err(Error::new(
                        ErrorCode::Unsupported,
                        "Muse did not negotiate the qualified external adoption protocol and capabilities",
                    ));
                }
                if probe.native.native_scope != muse_scope(&identity.muse_home) {
                    return Err(Error::new(ErrorCode::NativeScopeUnverified, "Muse external session scope differs from the qualified route's native store"));
                }
                client.notify("initialized", None, deadline).await?;
                let read_value =
                    read_owned_session_value(&client, &probe.native.native_ref, deadline).await?;
                let session_path = read_value
                    .pointer("/session/path")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse session/read omitted the durable session path",
                        )
                    })?;
                let reported_session_path = Path::new(session_path);
                let session_path = reported_session_path.canonicalize().map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session path could not be canonicalized",
                    )
                })?;
                let muse_home = Path::new(&identity.muse_home).canonicalize().map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse native data root could not be canonicalized",
                    )
                })?;
                if !session_path.starts_with(&muse_home) || !session_path.is_file() {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session path is outside the native data root",
                    ));
                }
                if path_has_reparse_component(reported_session_path, &muse_home) {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session path contains a reparse point",
                    ));
                }
                let reported_lease_path = session_path.with_file_name(".session.lock");
                let lease_path = reported_lease_path.canonicalize().map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session lease path could not be canonicalized",
                    )
                })?;
                if !lease_path.starts_with(&muse_home)
                    || !lease_path.is_file()
                    || path_has_reparse_component(&reported_lease_path, &muse_home)
                {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session lease path is outside the trusted native data root",
                    ));
                }
                let lease = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&lease_path)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse external session lease file could not be opened",
                        )
                    })?;
                lease.try_lock().map_err(|error| {
                    let detail = match error {
                        std::fs::TryLockError::WouldBlock => {
                            "Muse external session writer lease is still held"
                        }
                        _ => "Muse external session writer lease could not be verified",
                    };
                    Error::new(ErrorCode::CustodyUnproven, detail)
                })?;
                let locked_view = read_owned_session_value(&client, &probe.native.native_ref, deadline).await?;
                if locked_view.pointer("/session/path").and_then(Value::as_str)
                    .is_none_or(|path| Path::new(path) != reported_session_path)
                {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session path changed during the lease probe",
                    ));
                }
                let read: NativeSessionReadResult =
                    serde_json::from_value(locked_view).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse external session readback was invalid",
                        )
                    })?;
                if read.session.session_id != probe.native.native_ref
                    || !matches!(read.session.provider_id.as_deref(), Some("meta" | "muse"))
                    || read.session.model_id.as_deref() != Some(probe.model.as_str())
                    || !read
                        .session
                        .workspace_root
                        .as_deref()
                        .is_some_and(|root| paths_equal(Path::new(root), &workspace))
                    || read.history.unavailable_reason().is_some()
                    || !matches!(read.session.status.as_str(), "idle" | "notLoaded")
                    || read.session.active_turn_id.is_some()
                {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session does not match the exact idle Workspace and model",
                    ));
                }
                if read.session.turn_count != Some(0) {
                    let page = read_backward_page(&client, &probe.native.native_ref, None).await?;
                    if !latest_native_turn_in_events(&page.events, &probe.native.native_ref)?
                        .is_some_and(|(_, terminal)| terminal)
                    {
                        return Err(Error::new(
                            ErrorCode::NativeReadback,
                            "Muse external session has no proven terminal turn",
                        ));
                    }
                }
                let pending: NativeApprovalListPendingResult = serde_json::from_value(
                    client
                        .call(
                            "approval/listPending",
                            serde_json::to_value(NativeApprovalListPendingParams {
                                session_id: probe.native.native_ref.clone(),
                            })
                            .map_err(|_| {
                                Error::new(
                                    ErrorCode::Internal,
                                    "Muse pending request params could not be encoded",
                                )
                            })?,
                            deadline,
                        )
                        .await?,
                )
                .map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse pending request readback was invalid",
                    )
                })?;
                if !pending.approvals.is_empty() || !pending.user_inputs.is_empty() {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse external session has pending native requests",
                    ));
                }
                Ok(Value::Null)
            }
            .await;
            let close = native
                .terminate(false, Instant::now() + std::time::Duration::from_secs(3))
                .await;
            result?;
            close?;
            Ok(json!({"released": true, "native": probe.native}))
        }
    }

    /// Read the subscription allowance through the dedicated metadata reader.
    pub(super) async fn quota_read(&self, raw: &Value) -> Result<Value> {
        ensure_dedicated_reader(
            self.session.is_some() || self.failed_start.is_some(),
            "Muse",
            "quota.read",
        )?;
        let params = eliot_plugin::quota::decode(raw)?;
        ensure_reader_harness(&params.profile, "muse", "Muse", "quota.read")?;
        crate::quota::read(params).await
    }
}

/// Read only the exact durable run terminal in Muse's retained session log.
/// The projected view is deliberately excluded: it can synthesize failure.
fn read_durable_muse_terminal(
    home: &Path,
    session_id: &str,
    run_id: &str,
    deadline: Instant,
) -> Result<Option<TurnResolveStatus>> {
    const MAX_BYTES: u64 = 128 * 1024 * 1024;
    const MAX_LINE: u64 = 4 * 1024 * 1024;
    const MAX_LINES: usize = 100_000;
    let unavailable = || {
        Error::new(
            ErrorCode::NativeReadback,
            "Muse durable history could not be verified",
        )
    };
    let bytes = session_id.as_bytes();
    if bytes.get(14) != Some(&b'7') {
        return Err(unavailable());
    }
    let prefix = format!("{}{}", &session_id[..8], &session_id[9..13]);
    let milliseconds = u64::from_str_radix(&prefix, 16).map_err(|_| unavailable())?;
    let date = time::OffsetDateTime::from_unix_timestamp((milliseconds / 1000) as i64)
        .map_err(|_| unavailable())?
        .date();
    let canonical_home = home.canonicalize().map_err(|_| unavailable())?;
    let mut found = None;
    for candidate_date in [date.previous_day(), Some(date), date.next_day()]
        .into_iter()
        .flatten()
    {
        if Instant::now() >= deadline {
            return Err(unavailable());
        }
        let path = home
            .join("sessions")
            .join(format!("{:04}", candidate_date.year()))
            .join(format!("{:02}", u8::from(candidate_date.month())))
            .join(format!("{:02}", candidate_date.day()))
            .join(session_id)
            .join("session.jsonl");
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return Err(unavailable()),
        };
        if !metadata.is_file() || found.replace(path).is_some() {
            return Err(unavailable());
        }
    }
    let Some(path) = found else {
        return Ok(None);
    };
    #[cfg(windows)]
    if path_has_reparse_component(&path, &canonical_home) {
        return Err(unavailable());
    }
    #[cfg(not(windows))]
    {
        let mut component = path.as_path();
        while component != canonical_home {
            if std::fs::symlink_metadata(component)
                .map_err(|_| unavailable())?
                .file_type()
                .is_symlink()
            {
                return Err(unavailable());
            }
            component = component.parent().ok_or_else(unavailable)?;
        }
    }
    let file = std::fs::File::open(&path).map_err(|_| unavailable())?;
    let metadata = file.metadata().map_err(|_| unavailable())?;
    let final_path = eliot_plugin::file_final_path(&file).map_err(|_| unavailable())?;
    if !metadata.is_file() || metadata.len() > MAX_BYTES || !final_path.starts_with(&canonical_home)
    {
        return Err(unavailable());
    }
    let mut reader = BufReader::new((&file).take(metadata.len()));
    let mut line = Vec::new();
    let mut outcome = None;
    for _ in 0..MAX_LINES {
        if Instant::now() >= deadline {
            return Err(unavailable());
        }
        line.clear();
        let size = (&mut reader)
            .take(MAX_LINE + 1)
            .read_until(b'\n', &mut line)
            .map_err(|_| unavailable())?;
        if size == 0 {
            let latest = file.metadata().map_err(|_| unavailable())?;
            if latest.len() != metadata.len() || latest.modified().ok() != metadata.modified().ok()
            {
                return Err(unavailable());
            }
            return Ok(outcome);
        }
        if size as u64 > MAX_LINE || !line.ends_with(b"\n") {
            return Err(unavailable());
        }
        if !line
            .windows(run_id.len())
            .any(|part| part == run_id.as_bytes())
        {
            continue;
        }
        let value: Value = serde_json::from_slice(&line).map_err(|_| unavailable())?;
        if value.get("record_type").and_then(Value::as_str) != Some("event")
            || value.get("durability").and_then(Value::as_str) != Some("durable")
            || value.pointer("/stream/kind").and_then(Value::as_str) != Some("session")
            || value.pointer("/stream/id").and_then(Value::as_str) != Some(session_id)
            || value.get("payload_type").and_then(Value::as_str) != Some("runtime.session")
            || value.pointer("/payload/kind").and_then(Value::as_str) != Some("run")
            || value.pointer("/payload/run_id").and_then(Value::as_str) != Some(run_id)
            || value.pointer("/payload/event/kind").and_then(Value::as_str) != Some("terminal")
        {
            continue;
        }
        let terminal = match value
            .pointer("/payload/event/terminal")
            .and_then(Value::as_str)
        {
            Some("completed") => TurnResolveStatus::Completed,
            Some("failed") => TurnResolveStatus::Failed,
            Some("cancelled") => TurnResolveStatus::Interrupted,
            _ => return Err(unavailable()),
        };
        if outcome.replace(terminal).is_some() {
            return Err(unavailable());
        }
    }
    Err(unavailable())
}

#[cfg(windows)]
fn path_has_reparse_component(path: &Path, root: &Path) -> bool {
    use std::os::windows::fs::MetadataExt;
    let mut current = Some(path);
    while let Some(component) = current {
        let Ok(metadata) = std::fs::symlink_metadata(component) else {
            return true;
        };
        if metadata.file_attributes() & 0x400 != 0 {
            return true;
        }
        if component.canonicalize().ok().as_deref() == Some(root) {
            return false;
        }
        current = component.parent();
    }
    true
}
