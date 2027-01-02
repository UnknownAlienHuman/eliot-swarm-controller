//! Bounded observation helpers: background-wake command splitting and
//! harness version/contract drift.
//!
//! Pure functions only: nothing here performs I/O. Harness versions follow
//! `docs/harnesses/*`.

/// Families transferred to the bound live rollout. Its session grant carries
/// unclassified diagnostics only.
pub const OBSERVED_ROLLOUT_FAMILIES: &[&str] = &["session", "turn", "message", "tool"];
/// Console hosts only frame another process's console (`conhost.exe 0x4`
/// names a console handle, not work).
pub const CONSOLE_HOST_PROGRAMS: &[&str] = &["conhost", "openconsole"];
/// Shell wrappers the harness uses to run a command (`powershell -NoProfile
/// -Command cargo build`). The wrapper is plumbing around the wrapped program.
pub const SHELL_WRAPPER_PROGRAMS: &[&str] = &["powershell", "pwsh", "cmd"];
/// Split a Windows command-line string with `CommandLineToArgvW`-compatible
/// rules (whitespace separates, double quotes group, backslash pairs quote
/// the quote).
pub fn split_windows_command_line(cmdline: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut chars = cmdline.chars().peekable();
    let mut has_content = false;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                let mut slashes = 1;
                while chars.peek() == Some(&'\\') {
                    chars.next();
                    slashes += 1;
                }
                if chars.peek() == Some(&'"') {
                    current.push_str(&"\\".repeat(slashes / 2));
                    if slashes % 2 == 1 {
                        chars.next();
                        current.push('"');
                    }
                    has_content = true;
                } else {
                    current.push_str(&"\\".repeat(slashes));
                    has_content = true;
                }
            }
            '"' => {
                in_quotes = !in_quotes;
                has_content = true;
            }
            c if c.is_whitespace() && !in_quotes => {
                if has_content {
                    args.push(std::mem::take(&mut current));
                    has_content = false;
                }
            }
            c => {
                current.push(c);
                has_content = true;
            }
        }
    }
    if has_content {
        args.push(current);
    }
    args
}

/// The harness doc section with the native sources each adapter translates.
/// `swarm doctor` points here when the Owner needs the harness background.
pub fn harness_doc_section(harness: &str) -> &'static str {
    crate::api::HarnessCapabilities::for_harness(harness)
        .and_then(|capabilities| capabilities.documentation_section)
        .unwrap_or("docs/harnesses/README.md")
}

/// Canonical version text for installed-vs-checked comparison: trimmed,
/// lowercased, with the harness product prefix stripped (`codex-cli 0.167.1`,
/// `codex 0.167.1` and `0.167.1` all fold to `0.167.1`; a lone leading `v`
/// folds too) and spaces folded to dashes so Muse `1.4.0 R4161.1` meets
/// `1.4.0-R4161.1`.
/// A trailing build parenthetical folds too: `Muse Code 1.4.20 (1.4.20-R8619.1)`
/// carries the full version plus build, while `2.1.278 (Claude Code)` drops
/// the product name. Build metadata still counts after folding: `1.4.20`
/// never folds to `1.4.0-r4161.1`, and a bare `1.4.0` never folds to the
/// checked build.
pub fn normalize_harness_version(harness: &str, version: &str) -> String {
    let mut text = version.trim().to_ascii_lowercase().replace(' ', "-");
    let prefixes = crate::api::HarnessCapabilities::of(harness).version_prefixes;
    for prefix in prefixes {
        if let Some(rest) = text.strip_prefix(*prefix)
            && (rest.is_empty()
                || rest.starts_with('-')
                || rest.starts_with(|c: char| c.is_ascii_digit()))
        {
            text = rest.trim_start_matches('-').to_owned();
            break;
        }
    }
    if let Some(stripped) = text.strip_prefix('v')
        && stripped.starts_with(|c: char| c.is_ascii_digit())
    {
        text = stripped.to_owned();
    }
    fold_build_parenthetical(&text)
}

/// Fold a trailing build parenthetical from a `--version` line:
/// `1.4.20-(1.4.20-r8619.1)` carries the full version plus build, while
/// `2.1.278-(claude-code)` is just the product name and drops away. The
/// parenthetical wins only when it starts with the outer leading version.
fn fold_build_parenthetical(text: &str) -> String {
    let Some(open) = text.rfind("-(") else {
        return text.to_owned();
    };
    if !text.ends_with(')') {
        return text.to_owned();
    }
    let outer = &text[..open];
    let inner = &text[open + 2..text.len() - 1];
    if inner.is_empty() {
        return outer.to_owned();
    }
    let core: String = outer
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    if !core.is_empty() && inner.starts_with(&core) {
        return inner.to_owned();
    }
    outer.to_owned()
}

/// True when two version readings name the same installed surface, compared
/// normalized per harness (product prefix stripped, build metadata kept), so
/// `codex-cli 0.167.1` meets `0.167.1` while `1.4.20` differs from
/// `1.4.0-R4161.1`. Empty readings never match.
pub fn same_harness_version(harness: &str, left: &str, right: &str) -> bool {
    let left = left.trim();
    let right = right.trim();
    !left.is_empty()
        && !right.is_empty()
        && normalize_harness_version(harness, left) == normalize_harness_version(harness, right)
}
