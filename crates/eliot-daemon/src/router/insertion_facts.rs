use super::Router;
use crate::git_monitor::{canonical_root, normalize_hint, reject_links};
use eliot_core::{ContextEditPath, Event, MAX_CONTEXT_EDIT_PATH_BYTES, Result};
use serde_json::Value;
use std::{collections::BTreeSet, fs, path::Path};

impl Router {
    pub(super) async fn outside_worktree_edits(
        &self,
        event: &Event,
    ) -> Result<Vec<ContextEditPath>> {
        if event.source != "stream"
            || event.native_id.is_none()
            || !matches!(
                event.kind.as_str(),
                "hook.after_tool" | "tool.file.edited" | "tool.completed"
            )
        {
            return Ok(Vec::new());
        }
        let paths = event_edit_paths(event);
        if event.kind == "tool.completed" && paths.is_empty() {
            return Ok(Vec::new());
        }
        let (Some(agent_id), Some(generation)) = (event.agent.as_deref(), event.generation) else {
            return Ok(Vec::new());
        };
        let workspace = self
            .inner
            .store
            .lock()
            .await
            .get_agent(agent_id)?
            .filter(|agent| agent.generation == generation)
            .and_then(|agent| agent.workspace);
        let Some(workspace) = workspace.as_deref() else {
            return Ok(Vec::new());
        };

        let mut outside_worktree = BTreeSet::new();
        let policy = self.secret_policy_snapshot();
        if matches!(event.kind.as_str(), "hook.after_tool" | "tool.file.edited")
            && let Ok(ContextEditPath::OutsideOrUnverifiable {
                sha256,
                canonical_sha256: _,
                basename,
                path,
                path_redacted,
                ..
            }) = serde_json::from_value(event.data["edit_path"].clone())
            && valid_sha256(&sha256)
            && !basename.contains(['/', '\\'])
            && !basename.chars().any(char::is_control)
        {
            let path = path.map(|path| eliot_plugin::edit_path::display_outside(&path));
            let path_redacted = path_redacted
                || path
                    .as_deref()
                    .is_some_and(|path| policy.redact_text(path) != path);
            let path = path.map(|path| policy.redact_text(&path)).filter(|path| {
                !path.is_empty()
                    && path.len() <= MAX_CONTEXT_EDIT_PATH_BYTES
                    && !path.chars().any(char::is_control)
            });
            let canonical_sha256 = if path_redacted {
                None
            } else {
                path.as_deref()
                    .and_then(|path| eliot_plugin::edit_path::resolve_display(workspace, path))
                    .and_then(|path| verified_outside_path_key(workspace, &path.to_string_lossy()))
            };
            outside_worktree.insert(ContextEditPath::OutsideOrUnverifiable {
                sha256,
                canonical_sha256,
                basename: eliot_core::api::truncate_bytes(&policy.redact_text(&basename), 240)
                    .0
                    .to_owned(),
                path,
                path_redacted,
            });
        }
        for raw_path in paths {
            if raw_path.trim().is_empty()
                || (raw_path.len() <= 4096 && normalize_hint(workspace, raw_path).is_ok())
            {
                continue;
            }
            let path = Path::new(workspace).join(raw_path);
            let path_text = path.to_string_lossy();
            let mut edit = eliot_plugin::edit_path::outside_evidence(&path_text, &policy);
            if let ContextEditPath::OutsideOrUnverifiable {
                canonical_sha256,
                path_redacted,
                ..
            } = &mut edit
            {
                *canonical_sha256 = if *path_redacted {
                    None
                } else {
                    verified_outside_path_key(workspace, &path_text)
                };
            }
            outside_worktree.insert(edit);
        }
        Ok(outside_worktree.into_iter().collect())
    }
}

fn event_edit_paths(event: &Event) -> Vec<&str> {
    match event.kind.as_str() {
        "hook.after_tool" | "tool.file.edited" => {
            let path = &event.data["edit_path"];
            path.as_str()
                .or_else(|| {
                    (path["kind"] == "relative")
                        .then(|| path["path"].as_str())
                        .flatten()
                })
                .into_iter()
                .collect()
        }
        "tool.completed"
            if event.data.get("tool").and_then(Value::as_str) == Some("fileChange")
                && event.data.get("status").and_then(Value::as_str) == Some("completed")
                && event.data.get("redacted").and_then(Value::as_bool) != Some(true) =>
        {
            event
                .data
                .get("changed_paths")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect()
        }
        _ => Vec::new(),
    }
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn verified_outside_path_key(workspace: &str, candidate: &str) -> Option<String> {
    let candidate_path = Path::new(candidate);
    if candidate.contains('\0')
        || candidate_path
            .components()
            .any(|component| matches!(component, std::path::Component::ParentDir))
    {
        return None;
    }
    let Ok(root) = canonical_root(workspace) else {
        return None;
    };
    let candidate_path = if candidate_path.is_absolute() {
        candidate_path.to_path_buf()
    } else {
        root.join(candidate_path)
    };
    if reject_links(&candidate_path).is_err() {
        return None;
    }
    let Ok(candidate) = fs::canonicalize(candidate_path) else {
        return None;
    };
    let root = root.to_string_lossy();
    let candidate = candidate.to_string_lossy();
    let root_key = eliot_core::workspace_path_key(root.as_ref());
    let candidate_key = eliot_core::workspace_path_key(candidate.as_ref());
    if path_key_is_within(root_key.as_ref(), candidate_key.as_ref()) {
        None
    } else {
        Some(eliot_core::api::inference::sha256_hex(
            candidate_key.as_bytes(),
        ))
    }
}

fn path_key_is_within(root: &str, candidate: &str) -> bool {
    let root = root.trim_end_matches('/');
    if root.is_empty() {
        return candidate.starts_with('/');
    }
    candidate == root
        || candidate
            .strip_prefix(root)
            .is_some_and(|remainder| remainder.starts_with('/'))
}
