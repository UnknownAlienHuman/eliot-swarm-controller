//! Claude adds the supplied server to native settings (inherit), or reads
//! only the supplied config (minimal). Never import a worktree command by name.
use eliot_core::{Error, ErrorCode, Result, workspace_path_key};
use eliot_plugin::{owner_scan as scan, session::is_secret_name};
use serde_json::{Map, Value};
use std::{
    fs::File,
    io::BufReader,
    path::{Path, PathBuf},
};

fn invalid(reason: impl Into<String>) -> Error {
    Error::new(ErrorCode::ProfileError, reason.into())
}

fn roots(config: Option<&str>) -> Result<(PathBuf, PathBuf)> {
    let settings = crate::settings::load()?;
    roots_with(&settings, config)
}

fn roots_with(
    settings: &crate::settings::ClaudeSettings,
    config: Option<&str>,
) -> Result<(PathBuf, PathBuf)> {
    if let Some(dir) = config.filter(|s| !s.is_empty()) {
        let root = PathBuf::from(dir);
        if !root.is_absolute() {
            return Err(invalid(format!(
                "Claude needs an absolute {}",
                settings.files.config_dir_env
            )));
        }
        return Ok((root.clone(), root.join(&settings.files.user_config_file)));
    }
    let home = std::env::var_os(if cfg!(windows) {
        settings.files.home_env_windows.as_str()
    } else {
        settings.files.home_env_unix.as_str()
    })
    .map(PathBuf::from)
    .filter(|p| p.is_absolute())
    .ok_or_else(|| invalid("Claude home unavailable"))?;
    Ok((
        home.join(&settings.files.home_dir),
        home.join(&settings.files.user_config_file),
    ))
}

fn project(workspace: &Path) -> &Path {
    workspace
        .ancestors()
        .find(|dir| dir.join(".git").exists())
        .unwrap_or(workspace)
}

fn managed(root: &Path) -> bool {
    let settings = crate::settings::load_or_defaults();
    let dir = Path::new(if cfg!(windows) {
        settings.files.managed_dir_windows.as_str()
    } else if cfg!(target_os = "macos") {
        settings.files.managed_dir_macos.as_str()
    } else {
        settings.files.managed_dir_linux.as_str()
    });
    root.join(&settings.files.remote_settings_file)
        .try_exists()
        .unwrap_or(true)
        || settings
            .files
            .managed_files
            .iter()
            .any(|file| dir.join(file).try_exists().unwrap_or(true))
}

fn settings(workspace: &Path, root: &Path) -> Vec<PathBuf> {
    let config = crate::settings::load_or_defaults();
    let mut files = vec![root.join(&config.files.settings_file)];
    let repo = project(workspace);
    for dir in [workspace, repo] {
        files.push(
            dir.join(&config.files.project_settings_dir)
                .join(&config.files.settings_file),
        );
        files.push(
            dir.join(&config.files.project_settings_dir)
                .join(&config.files.settings_local_file),
        );
        if repo == workspace {
            break;
        }
    }
    files
}

fn overrides(doc: &Value, names: &[&str]) -> bool {
    doc.get("env").is_some_and(|env| {
        env.as_object().is_none_or(|env| {
            env.keys()
                .any(|key| names.iter().any(|n| key.eq_ignore_ascii_case(n)))
        })
    })
}

pub(crate) fn agent_http_allowed(workspace: &Path, config: Option<&str>) -> bool {
    let Ok((root, _)) = roots(config) else {
        return false;
    };
    !managed(&root)
        && settings(workspace, &root).iter().all(|path| {
            match scan::read_jsonc_document(path, "Claude MCP settings", scan::MAX_SCAN_BYTES) {
                Ok(None) => true,
                Ok(Some(doc)) => {
                    ![
                        "allowedMcpServers",
                        "deniedMcpServers",
                        "allowManagedMcpServersOnly",
                        "managedMcpServers",
                    ]
                    .iter()
                    .any(|key| doc.get(*key).is_some())
                        && !overrides(
                            &doc,
                            &[
                                "HTTP_PROXY",
                                "HTTPS_PROXY",
                                "ALL_PROXY",
                                crate::settings::load_or_defaults()
                                    .files
                                    .config_dir_env
                                    .as_str(),
                            ],
                        )
                }
                Err(_) => false,
            }
        })
}

#[derive(Default)]
pub(crate) struct AllowedMcp {
    pub servers: Map<String, Value>,
    pub environment: Vec<(String, String)>,
    pub secrets: Vec<String>,
}

// Ignore unrelated state caches in .claude.json, which can be much larger
// than the settings files.
#[derive(serde::Deserialize, Default)]
struct UserConfig {
    #[serde(rename = "mcpServers")]
    servers: Option<Map<String, Value>>,
    projects: Option<Map<String, Value>>,
}

pub(crate) fn select(
    workspace: &Path,
    config: Option<&str>,
    connectors: Option<&str>,
    binary: &Path,
    cloud: Option<&str>,
    allow: Option<&[String]>,
) -> Result<AllowedMcp> {
    let mut selected = AllowedMcp::default();
    if allow == Some(&[]) {
        return Ok(selected);
    }
    let cfg = crate::settings::load()?;
    let (root, file) = roots_with(&cfg, config)?;
    let repo = project(workspace);
    let files = if allow.is_some() {
        vec![root.join(&cfg.files.settings_file)]
    } else {
        if connectors != Some("false")
            || managed(&root)
            || root
                .join(&cfg.files.installed_plugins_file)
                .try_exists()
                .unwrap_or(true)
        {
            return Err(invalid(
                "Claude inherit cannot isolate connectors, plugins or managed settings; use minimal MCP",
            ));
        }
        let mut paths = settings(workspace, &root);
        paths.push(repo.join(&cfg.files.project_mcp_file));
        paths
    };
    let mut tables = Vec::new();
    let label = "Claude MCP settings";
    for path in files {
        let Some(doc) = scan::read_jsonc_document(&path, label, scan::MAX_SCAN_BYTES)? else {
            continue;
        };
        if allow.is_none()
            && (overrides(
                &doc,
                &[
                    cfg.files.config_dir_env.as_str(),
                    cfg.models.claudeai_mcp_env.as_str(),
                ],
            ) || doc.get("managedMcpServers").is_some()
                || doc.get("enabledPlugins").is_some_and(|v| {
                    v.as_object()
                        .is_none_or(|obj| obj.values().any(|v| v != false))
                }))
        {
            return Err(invalid(
                "Claude inherit has settings redirects or plugins; use minimal MCP",
            ));
        }
        if let Some(table) = scan::table_object(doc.get("mcpServers"), label)? {
            tables.push(table.clone());
        }
    }
    let user: UserConfig = match File::open(file) {
        Ok(file) => serde_json::from_reader(BufReader::new(file))
            .map_err(|_| invalid("Cannot parse Claude user configuration"))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => UserConfig::default(),
        Err(_) => return Err(invalid("Cannot read Claude user configuration")),
    };
    tables.extend(user.servers);
    for (path, doc) in user.projects.into_iter().flatten() {
        if [repo, workspace].iter().any(|dir| {
            workspace_path_key(&dir.to_string_lossy())
                == workspace_path_key(path.trim_end_matches(['/', '\\']))
        }) && let Some(table) = scan::table_object(doc.get("mcpServers"), label)?
        {
            tables.push(table.clone());
        }
    }
    for (name, entry) in tables.into_iter().flatten() {
        if allow.is_some_and(|names| !names.contains(&name)) {
            continue;
        }
        let (command, args) =
            scan::project_string_command_args(entry.get("command"), entry.get("args"));
        let url = entry["url"].as_str();
        if allow.is_none()
            && command
                .iter()
                .map(String::as_str)
                .chain(url)
                .chain(args.iter().flatten().map(String::as_str))
                .any(|s| s.contains("${"))
        {
            return Err(invalid(
                "Claude inherit uses MCP environment expansion; use minimal MCP",
            ));
        }
        if eliot_core::is_owner_swarm_server(
            command.as_deref(),
            args.as_deref(),
            url,
            binary.to_str(),
            cloud,
        ) {
            return Err(invalid(format!(
                "Claude cannot include owner Swarm MCP server {name:?}"
            )));
        }
        if allow.is_some()
            && (!entry.is_object()
                || selected
                    .servers
                    .insert(name.clone(), entry.clone())
                    .is_some_and(|other| other != entry))
        {
            return Err(invalid(format!(
                "Ambiguous or invalid Claude MCP entry {name:?}"
            )));
        }
    }
    if allow.is_some_and(|names| {
        names
            .iter()
            .any(|name| !selected.servers.contains_key(name))
    }) {
        return Err(invalid("Claude mcp_allow names an unavailable server"));
    }
    for entry in selected.servers.values_mut() {
        let mut hoist = |value: &mut Value, label: &str| {
            let Some(text) = value.as_str().filter(|s| !s.contains("${")) else {
                return;
            };
            if text.len() >= 8 && is_secret_name(&label.replace('-', "_")) {
                selected.secrets.push(text.to_owned());
            }
            let key = format!("ELIOT_CLAUDE_MCP_ALLOW_{}", selected.environment.len());
            selected.environment.push((key.clone(), text.into()));
            *value = Value::String(format!("${{{key}}}"));
        };
        for (field, value) in entry.as_object_mut().unwrap() {
            match field.as_str() {
                "url" => hoist(value, "url"),
                "env" | "headers" => {
                    if let Some(map) = value.as_object_mut() {
                        for (label, v) in map {
                            hoist(v, label);
                        }
                    }
                }
                "args" => {
                    if let Some(args) = value.as_array_mut() {
                        let mut flag = String::new();
                        for arg in args {
                            if let Some(s) = arg.as_str().filter(|s| s.starts_with('-')) {
                                if let Some((key, v)) = s.split_once('=') {
                                    let mut value = Value::String(v.into());
                                    hoist(&mut value, key);
                                    *arg =
                                        Value::String(format!("{key}={}", value.as_str().unwrap()));
                                    flag.clear();
                                } else {
                                    flag = s.into();
                                }
                            } else {
                                hoist(arg, &flag);
                                flag.clear();
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
    Ok(selected)
}
