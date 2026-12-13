use super::*;

/// Bound on persisted native file-change hints per completion, mirroring the
/// Codex adapter's bound exactly.
const MAX_CHANGED_PATHS: usize = 1_000;
/// Stored bytes fetched by the single `item/readOutput` patch read. The page
/// carries only patch headers downstream, so 128 KiB covers a large
/// multi-file patch while keeping the transient (never persisted) read small;
/// anything past the first page stays covered by `changed_paths_truncated`.
const PATCH_READ_BYTES: i64 = 128 * 1024;
/// Deadline for that one read. The event actor processes the next item only
/// after this read resolves, so the bound is tighter than the control-plane
/// RPC timeout; expiry keeps today's empty-paths coverage gap instead of
/// stalling the loop behind a hung host.
const PATCH_READ_DEADLINE: Duration = Duration::from_secs(10);

impl EventProcessor {
    /// Commit `tool.started` for a turn-bound tool item, mirroring the Codex
    /// adapter's start DTO (`command_id`, `turn_id`, `item_id`, `tool`).
    /// Tool calls, command execution and edit-family calls all arrive as
    /// `toolCall`; a turn-bound `userShell` normalizes under its kind. Only
    /// the tool identity is persisted: `callId`, `args` and result payloads
    /// never leave the native frame.
    pub(super) async fn start_tool(&mut self, item: &NativeItem) -> Result<()> {
        let Some(tool) = tool_label(item) else {
            if tool_item_kind(&item.kind) {
                return self
                    .record_gap("Muse tool item omitted its tool name")
                    .await;
            }
            return Ok(());
        };
        let Some((command_id, turn_id)) = self.tool_binding(item)? else {
            // Turn-less `userShell` carries no Eliot turn binding and stays
            // unmapped, as before.
            return Ok(());
        };
        if item.item_id.trim().is_empty() {
            return self
                .record_gap("Muse tool start omitted its exact item id")
                .await;
        }
        let mut data = json!({
            "turn_id": turn_id,
            "item_id": item.item_id,
            "tool": tool,
        });
        if let Some(command_id) = command_id {
            data["command_id"] = json!(command_id);
        }
        if serde_json::to_vec(&data).map_or(true, |bytes| bytes.len() > MAX_EVENT_BYTES) {
            return self
                .record_gap("Muse tool start exceeded the persisted-event bound")
                .await;
        }
        let native_id = event_id(
            self.status.session_id.as_deref().unwrap_or_default(),
            &turn_id,
            &item.item_id,
            "tool.started",
        )?;
        self.commit_event("tool.started", native_id, data).await
    }

    /// Commit `tool.completed` for the terminal revision of a turn-bound
    /// tool item, mirroring the Codex adapter's completion DTO (the start
    /// fields plus the verbatim native `status`). Non-terminal revisions
    /// carry no committed fact; their terminal `item/completed` follows.
    /// A completed edit-family `toolCall` normalizes as the shared
    /// completed-file-change payload (`tool` `fileChange`, verbatim
    /// `status`, bounded `changed_paths`/`changed_paths_truncated`) that
    /// native file-change hint attribution accepts, mirroring exactly what
    /// the Codex adapter emits for its `fileChange` items. The inline
    /// target path attaches when present; otherwise one bounded
    /// `item/readOutput` fetch resolves the stored `patchRef` and only the
    /// file paths from the patch headers attach. An unresolvable reference
    /// (absent, unservable, failed or timed-out read) keeps today's
    /// behavior: empty `changed_paths` with the truncation flag set.
    pub(super) async fn complete_tool(&mut self, item: &NativeItem) -> Result<()> {
        let Some(tool) = tool_label(item) else {
            if tool_item_kind(&item.kind) {
                return self
                    .record_gap("Muse tool item omitted its tool name")
                    .await;
            }
            return Ok(());
        };
        if !is_terminal_item_status(&item.status) {
            return Ok(());
        }
        let Some((command_id, turn_id)) = self.tool_binding(item)? else {
            // Turn-less `userShell` carries no Eliot turn binding and stays
            // unmapped, as before.
            return Ok(());
        };
        if item.item_id.trim().is_empty() {
            return self
                .record_gap("Muse tool completion omitted its exact item id")
                .await;
        }
        let completed_file_change = completed_file_change(item);
        let mut data = json!({
            "turn_id": turn_id,
            "item_id": item.item_id,
            "tool": tool,
            "status": item.status,
        });
        if let Some(command_id) = command_id {
            data["command_id"] = json!(command_id);
        }
        if completed_file_change {
            // Installed Codex 0.161 `fileChange` budgeting, mirrored
            // exactly: reserve the complete envelope, then admit inline
            // paths while they fit. `true` is shorter than `false`, so
            // marking truncation cannot exceed this budget.
            data["changed_paths"] = json!([]);
            data["changed_paths_truncated"] = Value::Bool(false);
            let mut metadata_bytes = serde_json::to_vec(&data)
                .map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Muse fileChange metadata could not be encoded",
                    )
                })?
                .len();
            let mut changed_paths = Vec::new();
            let mut truncated = false;
            let admit_hint = |path: String,
                              changed_paths: &mut Vec<String>,
                              metadata_bytes: &mut usize,
                              truncated: &mut bool|
             -> Result<bool> {
                let path_bytes = serde_json::to_vec(&path)
                    .map_err(|_| {
                        Error::new(
                            ErrorCode::Internal,
                            "Muse fileChange path could not be encoded",
                        )
                    })?
                    .len()
                    + usize::from(!changed_paths.is_empty());
                if path.is_empty()
                    || changed_paths.len() >= MAX_CHANGED_PATHS
                    || metadata_bytes.saturating_add(path_bytes) > MAX_EVENT_BYTES
                {
                    *truncated = true;
                    return Ok(false);
                }
                *metadata_bytes += path_bytes;
                changed_paths.push(path);
                Ok(true)
            };
            'paths: for path in edit_hint_paths(item) {
                if !admit_hint(
                    path,
                    &mut changed_paths,
                    &mut metadata_bytes,
                    &mut truncated,
                )? {
                    break 'paths;
                }
            }
            if changed_paths.is_empty() {
                // No inline target: resolve the stored patch reference once,
                // bounded by the single first-page fetch. Only header paths
                // attach; the patch body itself is never persisted. A page
                // that stops short of the stored patch still contributes the
                // paths it covered, with the truncation flag set.
                let (patch_paths, patch_complete) = self.read_patch_hint_paths(item).await;
                if !patch_complete {
                    truncated = true;
                }
                for path in patch_paths {
                    if !admit_hint(
                        path,
                        &mut changed_paths,
                        &mut metadata_bytes,
                        &mut truncated,
                    )? {
                        break;
                    }
                }
            }
            if changed_paths.is_empty() {
                // No inline target and no resolvable patch: the diff, if
                // any, stays behind `patchRef`, so downstream coverage is
                // incomplete by construction.
                truncated = true;
            }
            data["changed_paths"] = json!(changed_paths);
            data["changed_paths_truncated"] = Value::Bool(truncated);
        }
        if serde_json::to_vec(&data).map_or(true, |bytes| bytes.len() > MAX_EVENT_BYTES) {
            return self
                .record_gap("Muse tool completion exceeded the persisted-event bound")
                .await;
        }
        let native_id = event_id(
            self.status.session_id.as_deref().unwrap_or_default(),
            &turn_id,
            &item.item_id,
            "tool.completed",
        )?;
        self.commit_event("tool.completed", native_id, data).await
    }

    /// One bounded `item/readOutput` fetch of the stored patch for a
    /// completed edit-family item with no inline target. The transport
    /// client is cloned up front and the read runs before any commit, so it
    /// holds no actor or Store lock; the tighter read deadline (not the
    /// control-plane timeout) bounds how long the sequential loop waits
    /// before serving other items. Any failure or timeout returns no paths
    /// with the page marked incomplete, and the caller keeps today's
    /// empty-paths coverage gap.
    async fn read_patch_hint_paths(&mut self, item: &NativeItem) -> (Vec<String>, bool) {
        let incomplete: (Vec<String>, bool) = (Vec::new(), false);
        let Some(patch_ref) = item.patch_ref.as_ref() else {
            return incomplete;
        };
        if patch_ref.id.trim().is_empty() {
            return incomplete;
        }
        if patch_ref
            .availability
            .as_deref()
            .is_some_and(|availability| availability != "available")
        {
            return incomplete;
        }
        let Some(session_id) = self.status.session_id.clone() else {
            return incomplete;
        };
        self.inbox
            .await_reply(fetch_patch_page_paths(
                &self.native,
                &session_id,
                &item.item_id,
                patch_ref,
            ))
            .await
    }

    /// The exact Eliot turn/command a tool item binds to, or `None` for a
    /// turn-less `userShell` (the one kind outside any turn), which stays
    /// unmapped. `validate_item_turn` already proved the session and the
    /// exact active turn; anything else here is a binding failure.
    fn tool_binding(&self, item: &NativeItem) -> Result<Option<(Option<String>, String)>> {
        let turn_id = item.turn_id.as_deref().filter(|turn| !turn.is_empty());
        let Some(turn_id) = turn_id else {
            if item.kind == "userShell" {
                return Ok(None);
            }
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse toolCall omitted its turn binding",
            ));
        };
        if self.status.active_turn_id.as_deref() != Some(turn_id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Muse tool item was outside the exact active turn",
            ));
        }
        Ok(Some((
            self.status.active_command_id.clone(),
            turn_id.to_owned(),
        )))
    }
}

/// MSP 1.4 item kinds normalized into the shared tool events, mirroring the
/// Codex adapter's tool-item coverage: `toolCall` (tool calls, including
/// command execution and edit-family calls) and `userShell` (command
/// execution; bound only when it names the exact active turn). Every other
/// kind keeps its existing mapping (`agentMessage` to `message.completed`,
/// `workflow` to the workflow-child observer) or stays unmapped; unknown
/// future kinds never become tool facts.
fn tool_item_kind(kind: &str) -> bool {
    matches!(kind, "toolCall" | "userShell")
}

/// Display tool for a normalized item: the `toolCall` tool name, or the
/// `userShell` kind itself. An edit-family `toolCall` normalizes as
/// `fileChange`, mirroring the Codex adapter's `fileChange` item type, so
/// native file-change hint attribution accepts the completion. A
/// `userShell` `commandText` is a full shell invocation and is never
/// persisted; a blank `toolCall` tool name proves nothing and the caller
/// gaps instead.
fn tool_label(item: &NativeItem) -> Option<String> {
    match item.kind.as_str() {
        "toolCall" => item
            .tool
            .clone()
            .filter(|tool| !tool.trim().is_empty())
            .map(|tool| {
                if is_edit_tool(&tool) {
                    "fileChange".to_owned()
                } else {
                    tool
                }
            }),
        "userShell" => Some("userShell".to_owned()),
        _ => None,
    }
}

/// Muse edit-family tool names: workspace mutators whose terminal revision
/// carries the edit diff. Observed read-only in the installed host binary
/// (`muse-bin-1.4.0-R4161.1.exe` embeds
/// `DIRECT_MUTATORS = { "apply_patch", "delete_file", "edit_file",
/// "write_file" }`); shell tools (`bash`, `exec_command`, `shell`) and
/// readers stay under their raw tool name.
fn is_edit_tool(tool: &str) -> bool {
    matches!(
        tool,
        "apply_patch" | "delete_file" | "edit_file" | "write_file"
    )
}

/// A completed edit-family `toolCall` carries the shared
/// completed-file-change payload exactly when the native status is
/// `completed`, mirroring the Codex adapter's `fileChange` + `completed`
/// gate that hint attribution requires. Other terminal statuses keep the
/// `fileChange` tool name with their verbatim status but no paths.
fn completed_file_change(item: &NativeItem) -> bool {
    item.kind == "toolCall"
        && item.tool.as_deref().is_some_and(is_edit_tool)
        && item.status == "completed"
}

/// Inline file targets carried by an edit-family `toolCall`. The 1.4 schema
/// keeps `args` verbatim for clients to parse; workspace file tools address
/// their target under `path` (observed in the installed host:
/// `tools.workspace.read_file({ path: ... })`, and write tools reject a
/// target that does not resolve to an absolute path). Only those path
/// strings are returned, at most one bound over the adapter limit; `args`
/// itself, file contents, diffs and results are never persisted. An absent,
/// undecodable or almost-JSON `args` yields no paths here: the diff, if any,
/// lives behind `patchRef`, which the caller resolves with one bounded read.
fn edit_hint_paths(item: &NativeItem) -> Vec<String> {
    let Some(args) = item.args.as_deref() else {
        return Vec::new();
    };
    let Ok(parsed) = serde_json::from_str::<Value>(args) else {
        return Vec::new();
    };
    let Some(fields) = parsed.as_object() else {
        return Vec::new();
    };
    let mut paths = Vec::new();
    if let Some(raw) = fields.get("path") {
        if let Some(path) = raw.as_str() {
            if !path.is_empty() {
                paths.push(path.to_owned());
            }
        } else if let Some(items) = raw.as_array() {
            for raw in items {
                if paths.len() > MAX_CHANGED_PATHS {
                    break;
                }
                if let Some(path) = raw.as_str().filter(|path| !path.is_empty()) {
                    paths.push(path.to_owned());
                }
            }
        }
    }
    if paths.len() > MAX_CHANGED_PATHS + 1 {
        paths.truncate(MAX_CHANGED_PATHS + 1);
    }
    paths
}

/// Single bounded page fetch behind a stored patch reference: `offset 0`,
/// `length PATCH_READ_BYTES`, decoded per the served `encoding`. Only file
/// paths from the patch headers return alongside whether the page covered
/// the whole stored patch; the page body is dropped here and never
/// persisted. Any transport, decode or shape failure returns no paths with
/// the page marked incomplete so the caller keeps today's empty-paths
/// coverage gap.
async fn fetch_patch_page_paths(
    client: &NativeClient,
    session_id: &str,
    item_id: &str,
    patch_ref: &NativePatchRef,
) -> (Vec<String>, bool) {
    let incomplete: (Vec<String>, bool) = (Vec::new(), false);
    let Ok(params) = serde_json::to_value(NativeItemReadOutputParams {
        session_id: session_id.to_owned(),
        item_id: item_id.to_owned(),
        output_ref: patch_ref.id.clone(),
        offset_bytes: 0,
        length_bytes: PATCH_READ_BYTES,
    }) else {
        return incomplete;
    };
    let page = match client
        .call(
            "item/readOutput",
            params,
            Instant::now() + PATCH_READ_DEADLINE,
        )
        .await
    {
        Ok(page) => page,
        Err(_) => return incomplete,
    };
    let Ok(page) = serde_json::from_value::<NativeItemReadOutputResult>(page) else {
        return incomplete;
    };
    patch_page_paths(&page)
}

/// File paths from one stored patch page, plus whether the page covered
/// the whole stored patch. Only the `utf8` text encoding is consumed (the
/// `tool_patch` media type is `application/json` text); any other encoding
/// keeps today's gap and counts as incomplete. Paths come only from patch
/// headers — never from bodies, contents or args — in the verbatim
/// relative-or-absolute form the Store hint normalizer accepts (it drops
/// paths outside the workspace, same as for inline hints). A page that stops
/// short of the stored patch still contributes the paths it covered; the
/// caller marks the truncation.
fn patch_page_paths(page: &NativeItemReadOutputResult) -> (Vec<String>, bool) {
    let complete = patch_page_complete(page);
    if page.encoding != "utf8" {
        return (Vec::new(), complete);
    }
    let document = serde_json::from_str::<Value>(&page.content).ok();
    let mut texts = Vec::new();
    if let Some(document) = &document {
        collect_patch_texts(document, &mut texts);
    }
    if texts.is_empty() {
        texts.push(&page.content);
    }
    let mut paths = Vec::new();
    let mut seen = HashSet::new();
    for text in texts {
        for path in patch_text_paths(text) {
            if paths.len() > MAX_CHANGED_PATHS {
                return (paths, complete);
            }
            if seen.insert(path.clone()) {
                paths.push(path);
            }
        }
    }
    (paths, complete)
}

/// Whether one stored patch page covered the whole stored patch. The host
/// reports `eof` once the page reaches the stored end; a nonzero page offset
/// or a stored length running past the fetched bytes also marks the page
/// partial where that shape is present, so downstream attribution never
/// treats a cut-off read as full coverage.
fn patch_page_complete(page: &NativeItemReadOutputResult) -> bool {
    if page.encoding != "utf8" {
        return false;
    }
    if !page.eof {
        return false;
    }
    if page.offset_bytes != 0 {
        return false;
    }
    // `content` is the decoded `utf8` text, so its byte length matches the
    // stored bytes it carries; a stored length past the fetched bytes means
    // the page was cut short even when `eof` claims otherwise.
    if page.byte_len > 0 && (page.content.len() as i64) < page.byte_len {
        return false;
    }
    true
}

/// File paths from the lines of one patch text, in order. The installed
/// host's `apply_patch` patch-text vocabulary (observed read-only in
/// `muse-bin-1.4.0-R4161.1.exe`) marks files as `*** Add File: <path>`,
/// `*** Update File: <path>`, `*** Delete File: <path>` or `*** Move to:
/// <path>` (rename destination). Inside such a `*** ... File:` section every
/// `---`/`+++` line is hunk content (a removed `-- comment` reads
/// `--- comment`, an added `++ x` reads `+++ x`) and never a header.
/// Outside those sections, unified-diff headers count only as an adjacent
/// `--- <path>` / `+++ <path>` pair; both sides are taken and a lone
/// `---`/`+++` line never contributes.
fn patch_text_paths(text: &str) -> Vec<String> {
    let mut paths = Vec::new();
    let lines: Vec<&str> = text.lines().collect();
    let mut index = 0;
    let mut in_host_section = false;
    while index < lines.len() {
        let line = lines[index];
        if let Some(path) = host_patch_header_path(line) {
            in_host_section = true;
            paths.push(path);
            index += 1;
            continue;
        }
        if line.starts_with("***") {
            in_host_section = false;
            index += 1;
            continue;
        }
        if !in_host_section
            && let Some(rest) = line.strip_prefix("--- ")
            && let Some(next) = lines.get(index + 1)
            && let Some(plus) = next.strip_prefix("+++ ")
        {
            if let Some(path) = diff_side_path(rest) {
                paths.push(path);
            }
            if let Some(path) = diff_side_path(plus) {
                paths.push(path);
            }
            index += 2;
            continue;
        }
        index += 1;
    }
    paths
}

/// Borrow every string leaf of a stored patch document in document order.
fn collect_patch_texts<'a>(document: &'a Value, texts: &mut Vec<&'a str>) {
    match document {
        Value::String(text) => texts.push(text),
        Value::Array(items) => {
            for item in items {
                collect_patch_texts(item, texts);
            }
        }
        Value::Object(fields) => {
            for (_, value) in fields {
                collect_patch_texts(value, texts);
            }
        }
        _ => {}
    }
}

/// One host patch header line to its file path: `*** Add File:`,
/// `*** Update File:`, `*** Delete File:` or `*** Move to:` (rename
/// destination). Unified-diff `---`/`+++` sides never count here; they are
/// paired up in `patch_text_paths`, where hunk position decides.
fn host_patch_header_path(line: &str) -> Option<String> {
    for marker in [
        "*** Add File:",
        "*** Update File:",
        "*** Delete File:",
        "*** Move to:",
    ] {
        if let Some(path) = line.strip_prefix(marker) {
            let path = path.trim();
            if path.is_empty() {
                return None;
            }
            return Some(path.to_owned());
        }
    }
    None
}

/// One unified-diff `---`/`+++` side to its file path, with an optional
/// `a/`/`b/` tree prefix. `/dev/null` sides and blank targets are skipped.
fn diff_side_path(rest: &str) -> Option<String> {
    let rest = rest.trim();
    if rest.is_empty() || rest == "/dev/null" {
        return None;
    }
    let path = rest
        .strip_prefix("a/")
        .or_else(|| rest.strip_prefix("b/"))
        .unwrap_or(rest);
    if path.is_empty() || path == "/dev/null" {
        return None;
    }
    Some(path.to_owned())
}

/// Terminal item revisions commit tool facts. The schema folds terminal as
/// anything other than `inProgress`; unknown statuses stay
/// terminal-unknown and still commit under their verbatim status.
fn is_terminal_item_status(status: &str) -> bool {
    status != "inProgress"
}
