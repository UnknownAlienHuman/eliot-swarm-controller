use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    time::Duration,
};

use eliot_core::{Error, ErrorCode, Result, SecretPolicy};
use eliot_plugin::{
    InitializeParams,
    native_transport::NativeLaunch,
    protocol::NativeArchiveParams,
    session::{decode, ensure_reader_harness, required_native_cmd, target_environment},
};
use serde_json::{Value, json};
use tokio::time::Instant;

const ARCHIVE_ENVELOPE: Duration = Duration::from_secs(18);

use crate::native::{login::SessionStore, models::ReaderContext, server::stable_store_dir};
use eliot_plugin::session::paths_equal as same_path;

/// Prove the retained OpenCode store and directory through one ACP process,
/// then inventory or reconcile exactly the authorized subtree.
pub(crate) async fn archive(
    init: &InitializeParams,
    raw: &Value,
    read_only: bool,
) -> Result<Value> {
    let params: NativeArchiveParams = decode(raw, "OpenCode native.archive params are invalid")?;
    ensure_reader_harness(&params.profile, "opencode", "OpenCode", "native.archive")?;
    if invalid_id(&params.native_ref) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "OpenCode native.archive needs a native session reference",
        ));
    }
    let agent_id = required_text(params.agent_id.as_deref(), "retained Agent id")?;
    let native_scope = required_text(params.native_scope.as_deref(), "retained native scope")?;
    let workspace = required_text(params.workspace.as_deref(), "retained Agent workspace")?;
    let store_root = required_text(init.store_root.as_deref(), "initialized store root")?;
    let store_root = Path::new(store_root);
    let workspace = std::fs::canonicalize(workspace).map_err(|_| {
        Error::new(
            ErrorCode::NativeScopeUnverified,
            "OpenCode retained workspace is unavailable",
        )
    })?;
    let data_dir = stable_store_dir(store_root, agent_id)?;
    let store = SessionStore::retained(native_scope, &data_dir)?;
    let database = store.legacy_database(store_root)?;

    let program = required_native_cmd(
        &params.profile,
        "OpenCode native.archive requires a discovered native cmd",
    )?;
    let environment = target_environment(
        params.target_environment.as_ref(),
        params.profile.get("pass_env"),
        "OpenCode",
    )?;
    let envelope = Instant::now() + ARCHIVE_ENVELOPE;
    let config_root = Path::new(&init.instance_dir).join("config");
    let context = ReaderContext {
        workspace: &workspace,
        environment: &environment.variables,
        config_home: Some(&config_root),
        data_home: store.data_home(&data_dir),
        database: database.as_deref(),
        local_provider: false,
    };
    let resolved_database = store
        .presence_database(
            OsStr::new(program),
            &context,
            &data_dir,
            native_scope,
            envelope,
        )
        .await?;
    let retired = if params.verify_retired_store {
        let (path, shared) =
            retired_store_candidate(&params.profile, store, store_root, &data_dir)?;
        if !path_is_within(&path, &resolved_database) {
            return Err(retired_store_unverified());
        }
        let owner = ReaderContext {
            config_home: None,
            data_home: None,
            database: None,
            ..context
        };
        let default =
            SessionStore::resolved_database(OsStr::new(program), &owner, envelope).await?;
        if path_is_within(&path, &canonicalize_owner_database(&default)?) {
            return Err(retired_store_unverified());
        }
        Some((path, shared))
    } else {
        None
    };
    let mut variables = environment.variables;
    set_environment(&mut variables, "XDG_CONFIG_HOME", config_root.as_os_str());
    if let Some(data_home) = store.data_home(&data_dir) {
        set_environment(&mut variables, "XDG_DATA_HOME", data_home.as_os_str());
    }
    // Pin ACP to the exact database proven by presence_database. No session
    // listing or delete is allowed to select a different retained store.
    set_environment(&mut variables, "OPENCODE_DB", resolved_database.as_os_str());
    let mut secrets = environment.secrets;
    secrets.push(init.credential.clone());
    let policy = SecretPolicy::new(secrets);
    let launch = NativeLaunch {
        program: PathBuf::from(program).into_os_string(),
        args: vec![OsString::from("acp")],
        cwd: eliot_plugin::acp::env::without_verbatim_prefix(&workspace),
        environment: variables,
    };
    let mut reader = eliot_plugin::acp::probe::connect(launch, policy, envelope).await?;
    let outcome = async {
        if read_only {
            let initial = inventory(&mut reader, envelope).await?;
            if initial.sessions.is_empty() {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "An empty OpenCode store cannot prove retained session absence",
                ));
            }
            if initial
                .sessions
                .get(&params.native_ref)
                .is_some_and(|row| !same_path(&row.cwd, &workspace))
            {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "OpenCode target session belongs to a different directory",
                ));
            }
            let mut response = json!({
                "native_scope": native_scope,
                "native_ref": params.native_ref,
                "present": initial.sessions.contains_key(&params.native_ref),
            });
            if params.subtree_inventory {
                response["descendants"] = json!(subtree_descendants(
                    &params.native_ref,
                    &initial.sessions,
                    &BTreeSet::new(),
                    &workspace,
                )?);
            }
            return Ok(response);
        }
        if let Some((path, shared)) = retired {
            if !inventory(&mut reader, envelope).await?.sessions.is_empty() {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "OpenCode retired store still contains a session; no mutation",
                ));
            }
            return Ok(json!({
                "archived": true,
                "retired_store": {
                    "path": path.to_string_lossy(),
                    "shared": shared,
                }
            }));
        }
        let expected: BTreeSet<String> = params
            .expected_descendants
            .iter()
            .flatten()
            .cloned()
            .collect();
        if params.expected_descendants.is_none()
            || expected.len() != params.expected_descendants.as_ref().map_or(0, Vec::len)
            || expected
                .iter()
                .any(|id| id == &params.native_ref || invalid_id(id))
        {
            return Err(Error::new(
                ErrorCode::NativeArchiveRefused,
                "OpenCode native.archive requires an exact valid subtree authorization",
            ));
        }
        reconcile(
            &mut reader,
            &workspace,
            &params.native_ref,
            &expected,
            &params.confirmed_absent,
            envelope,
        )
        .await
    }
    .await;
    let closed = reader.close(envelope).await;
    match (outcome, closed) {
        (Ok(value), Ok(())) => Ok(value),
        (Ok(_), Err(error)) => Err(Error::new(
            ErrorCode::Unknown,
            format!(
                "OpenCode ACP archive reader shutdown is unconfirmed ({})",
                error.message
            ),
        )),
        (Err(error), _) => Err(error),
    }
}

#[derive(Clone)]
struct SessionRow {
    id: String,
    parent: Option<String>,
    cwd: PathBuf,
}

async fn inventory(
    reader: &mut eliot_plugin::acp::probe::Reader,
    deadline: Instant,
) -> Result<Inventory> {
    let mut cursor: Option<String> = None;
    let mut sessions = BTreeMap::new();
    let mut cursors = HashSet::new();
    loop {
        // Do not pass ACP's optional cwd filter: session/list must prove the
        // entire retained store, including sessions outside the target tree.
        let mut params = json!({});
        if let Some(value) = cursor.as_ref() {
            params["cursor"] = json!(value);
        }
        let page = reader.call("session/list", params, deadline).await?;
        let rows = page
            .get("sessions")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "OpenCode ACP session/list is malformed",
                )
            })?;
        for value in rows {
            let id = value
                .get("sessionId")
                .and_then(Value::as_str)
                .filter(|id| !invalid_id(id))
                .ok_or_else(|| {
                    Error::new(
                        ErrorCode::NativeScopeUnverified,
                        "OpenCode ACP session identity is invalid",
                    )
                })?;
            let row_cwd = value.get("cwd").and_then(Value::as_str).ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "OpenCode ACP session directory is missing",
                )
            })?;
            let row_cwd = PathBuf::from(row_cwd);
            if !row_cwd.is_absolute() {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "OpenCode ACP session directory is not absolute",
                ));
            }
            let child = value
                .get("_meta")
                .and_then(|meta| meta.get("opencode/child-session"));
            let parent = child
                .map(|meta| {
                    if meta["id"] != id {
                        return Err(retired_store_unverified());
                    }
                    meta["parentID"]
                        .as_str()
                        .filter(|p| !invalid_id(p) && *p != id)
                        .map(str::to_owned)
                        .ok_or_else(retired_store_unverified)
                })
                .transpose()?;
            let row = SessionRow {
                id: id.to_owned(),
                parent,
                cwd: row_cwd,
            };
            if sessions.insert(id.to_owned(), row).is_some() {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "OpenCode ACP session/list repeated an identity",
                ));
            }
        }
        cursor = match page.get("nextCursor") {
            None | Some(Value::Null) => None,
            Some(Value::String(next)) => Some(next.clone()),
            _ => return Err(retired_store_unverified()),
        };
        let Some(next) = cursor.as_ref() else { break };
        if next.is_empty() || !cursors.insert(next.clone()) {
            return Err(Error::new(
                ErrorCode::NativeScopeUnverified,
                "OpenCode ACP session/list cursor did not advance",
            ));
        }
    }
    Ok(Inventory { sessions })
}

struct Inventory {
    sessions: BTreeMap<String, SessionRow>,
}

fn subtree_descendants(
    root: &str,
    sessions: &BTreeMap<String, SessionRow>,
    authorized: &BTreeSet<String>,
    cwd: &Path,
) -> Result<BTreeSet<String>> {
    if let Some(row) = sessions.get(root)
        && !same_path(&row.cwd, cwd)
    {
        return Err(Error::new(
            ErrorCode::NativeScopeUnverified,
            "OpenCode target session belongs to a different directory",
        ));
    }
    let mut children = BTreeMap::<String, Vec<String>>::new();
    for row in sessions.values() {
        if let Some(parent) = row.parent.as_ref() {
            children
                .entry(parent.clone())
                .or_default()
                .push(row.id.clone());
        }
    }
    let mut pending = vec![root.to_owned()];
    pending.extend(
        authorized
            .iter()
            .filter(|id| !sessions.contains_key(*id))
            .cloned(),
    );
    let mut descendants = BTreeSet::new();
    while let Some(parent) = pending.pop() {
        for child in children.remove(&parent).unwrap_or_default() {
            let row = sessions.get(&child).ok_or_else(|| {
                Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "OpenCode child session disappeared from the complete listing",
                )
            })?;
            if child == root || !same_path(&row.cwd, cwd) || !descendants.insert(child.clone()) {
                return Err(Error::new(
                    ErrorCode::NativeScopeUnverified,
                    "OpenCode subtree relationship or directory is unverified",
                ));
            }
            pending.push(child);
        }
    }
    Ok(descendants)
}

async fn reconcile(
    reader: &mut eliot_plugin::acp::probe::Reader,
    cwd: &Path,
    root: &str,
    expected: &BTreeSet<String>,
    confirmed_absent: &[String],
    deadline: Instant,
) -> Result<Value> {
    let mut absent: BTreeSet<String> = confirmed_absent.iter().cloned().collect();
    if absent.len() != confirmed_absent.len()
        || absent
            .iter()
            .any(|id| id != root && !expected.contains(id) || invalid_id(id))
    {
        return Err(Error::new(
            ErrorCode::Invalid,
            "OpenCode confirmed-absent subtree identities are invalid",
        ));
    }
    let mut dispatched = false;
    let mut last_target = None;
    loop {
        let inventory = inventory(reader, deadline).await?;
        let present: BTreeSet<_> = inventory.sessions.keys().cloned().collect();
        let descendants = subtree_descendants(root, &inventory.sessions, expected, cwd);
        let in_scope = descendants.is_ok_and(|found| {
            found.iter().all(|id| expected.contains(id))
                && expected
                    .iter()
                    .all(|id| !present.contains(id) || found.contains(id))
        }) && absent.iter().all(|id| !present.contains(id));
        if !in_scope {
            if !dispatched {
                return Err(Error::new(
                    ErrorCode::NativeArchiveRefused,
                    "OpenCode subtree or ownership changed",
                ));
            }
            break;
        }
        absent.extend(
            std::iter::once(root.to_owned())
                .chain(expected.iter().cloned())
                .filter(|id| !present.contains(id)),
        );
        if absent.len() == expected.len() + 1 {
            return Ok(json!({"archived":true,"deleted_native_refs":absent}));
        }
        if last_target
            .as_ref()
            .is_some_and(|id: &String| present.contains(id))
        {
            break;
        }
        let target = inventory.sessions.values().find(|row| {
            (row.id == root || expected.contains(&row.id))
                && !inventory
                    .sessions
                    .values()
                    .any(|candidate| candidate.parent.as_deref() == Some(row.id.as_str()))
        });
        let Some(target) = target else { break };
        dispatched = true;
        last_target = Some(target.id.clone());
        // A lost acknowledgement is settled only by the next complete list;
        // this target is never resent in this invocation.
        let _ = reader
            .call("session/delete", json!({"sessionId":target.id}), deadline)
            .await;
    }
    Ok(json!({"archived":false,"deleted_native_refs":absent}))
}

fn set_environment(
    environment: &mut Vec<(OsString, OsString)>,
    key: &str,
    value: &std::ffi::OsStr,
) {
    let same = |candidate: &OsString| {
        if cfg!(windows) {
            candidate.to_string_lossy().eq_ignore_ascii_case(key)
        } else {
            candidate == key
        }
    };
    if let Some((_, current)) = environment.iter_mut().find(|(name, _)| same(name)) {
        *current = value.to_owned();
    } else {
        environment.push((OsString::from(key), value.to_owned()));
    }
}

fn required_text<'a>(value: Option<&'a str>, name: &str) -> Result<&'a str> {
    value.filter(|value| !value.is_empty()).ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            format!("OpenCode native.archive needs the {name}"),
        )
    })
}

fn invalid_id(id: &str) -> bool {
    id.is_empty() || id.len() > 512 || id.chars().any(char::is_control)
}

fn retired_store_candidate(
    profile: &Value,
    store: SessionStore,
    store_root: &Path,
    data_dir: &Path,
) -> Result<(PathBuf, bool)> {
    let has_historical_selector = profile
        .get("auth_integration")
        .and_then(Value::as_str)
        .is_some_and(|selector| !selector.trim().is_empty());
    let no_pass_env = match profile.get("pass_env") {
        None => true,
        Some(Value::Array(values)) => values.is_empty(),
        _ => false,
    };
    if !has_historical_selector || !no_pass_env || profile.get("local_provider").is_some() {
        return Err(retired_store_unverified());
    }

    let (candidate, shared) = match store {
        SessionStore::LegacyLogin => (
            store_root
                .parent()
                .ok_or_else(retired_store_unverified)?
                .join("native-login/opencode"),
            true,
        ),
        SessionStore::Isolated => (data_dir.to_owned(), false),
        _ => return Err(retired_store_unverified()),
    };
    Ok((
        std::fs::canonicalize(candidate).map_err(|_| retired_store_unverified())?,
        shared,
    ))
}

fn canonicalize_owner_database(path: &Path) -> Result<PathBuf> {
    if !path.is_absolute()
        || path
            .components()
            .any(|component| component == std::path::Component::ParentDir)
    {
        return Err(retired_store_unverified());
    }
    let mut ancestor = path;
    let mut missing = Vec::new();
    while !ancestor.exists() {
        match std::fs::symlink_metadata(ancestor) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err(retired_store_unverified()),
        }
        missing.push(
            ancestor
                .file_name()
                .ok_or_else(retired_store_unverified)?
                .to_os_string(),
        );
        ancestor = ancestor.parent().ok_or_else(retired_store_unverified)?;
    }
    let mut resolved = std::fs::canonicalize(ancestor).map_err(|_| retired_store_unverified())?;
    for component in missing.iter().rev() {
        resolved.push(component);
    }
    Ok(resolved)
}

fn path_is_within(root: &Path, path: &Path) -> bool {
    if cfg!(windows) {
        let root = root.to_string_lossy().to_lowercase();
        let path = path.to_string_lossy().to_lowercase();
        path == root
            || path
                .strip_prefix(&root)
                .is_some_and(|tail| tail.starts_with('\\') || tail.starts_with('/'))
    } else {
        path.starts_with(root)
    }
}

fn retired_store_unverified() -> Error {
    Error::new(
        ErrorCode::NativeScopeUnverified,
        "OpenCode retained store or session inventory could not be verified",
    )
}
