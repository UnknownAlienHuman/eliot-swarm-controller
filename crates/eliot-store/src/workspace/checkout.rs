use super::*;

pub(crate) struct NativeBranchCheckout<'a> {
    pub branch: &'a str,
    pub detached: bool,
    pub cwd: std::borrow::Cow<'a, str>,
    pub started_at_ms: i64,
    pub completed_at_ms: i64,
}

pub(crate) fn checkout_target_matches(checkout: &NativeBranchCheckout<'_>, target: &str) -> bool {
    if !checkout.detached {
        return checkout.branch == target;
    }
    matches!(target.len(), 40 | 64)
        && target.bytes().all(|byte| byte.is_ascii_hexdigit())
        && (7..=target.len()).contains(&checkout.branch.len())
        && target
            .get(..checkout.branch.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(checkout.branch))
}

/// Both recovery discovery and the transactional workspace gate use the same
/// retained tool proof. Older events carry the adapter's structured checkout
/// fact. A shell execution receipt carries the native working directory and
/// leaves command interpretation to this shared layer.
pub(crate) fn native_branch_checkout<'a>(
    start: &'a Value,
    terminal: &'a Value,
    start_ts: i64,
) -> Option<NativeBranchCheckout<'a>> {
    let item = start["item_id"].as_str().filter(|id| !id.is_empty())?;
    let turn = start["turn_id"].as_str().filter(|id| !id.is_empty())?;
    let tool = start["tool"].as_str()?;
    if terminal["item_id"].as_str() != Some(item)
        || terminal["turn_id"].as_str() != Some(turn)
        || terminal["tool"].as_str() != Some(tool)
        || terminal["command_id"] != start["command_id"]
        || terminal["status"].as_str() != Some("completed")
        || start["native_background"].as_bool() == Some(true)
    {
        return None;
    }

    let fact = &terminal["git_branch_switch"];
    let (branch, detached, cwd, started_at_ms, completed_at_ms) = if !fact.is_null() {
        let cwd = fact["cwd"].as_str()?;
        if tool != "commandExecution"
            || terminal["exit_code"].as_i64() != Some(0)
            || fact["item_id"].as_str() != Some(item)
            || fact["turn_id"].as_str() != Some(turn)
            || core::workspace_path_key(start["cwd"].as_str()?) != core::workspace_path_key(cwd)
        {
            return None;
        }
        (
            fact["branch"].as_str()?,
            false,
            cwd.into(),
            start["native_at_ms"].as_i64().unwrap_or(start_ts),
            fact["native_at_ms"].as_i64()?,
        )
    } else if tool == "commandExecution" {
        // Codex retained the original shell text, cwd and exit code even when
        // its narrow structured switch mapper could not recognize the command.
        let command = start["command"].as_str()?;
        // Older receipts lack a truncation bit. The UTF-8 cap can round down
        // by up to three bytes when it cuts through a character.
        if terminal["exit_code"].as_i64() != Some(0)
            || command.len() >= core::limits::MAX_TOOL_COMMAND_BYTES - 3
        {
            return None;
        }
        let (branch, cwd, detached) = codex_git_checkout(command, start["cwd"].as_str()?)?;
        (
            branch,
            detached,
            cwd,
            start["native_at_ms"].as_i64().unwrap_or(start_ts),
            terminal["native_at_ms"].as_i64()?,
        )
    } else {
        // The adapter attaches shell_execution_cwd to a successful shell
        // terminal. Claude derives that verdict from the native is_error flag.
        if start["tool_kind"].as_str() != Some("shell")
            || terminal["tool_kind"].as_str() != Some("shell")
            || start["command_truncated"].as_bool() != Some(false)
        {
            return None;
        }
        let (branch, cwd, detached) = direct_git_checkout(
            start["command"].as_str()?,
            terminal["shell_execution_cwd"].as_str()?,
        )?;
        (
            branch,
            detached,
            cwd,
            start["native_at_ms"].as_i64()?,
            terminal["native_at_ms"].as_i64()?,
        )
    };
    (std::path::Path::new(cwd.as_ref()).is_absolute()
        && started_at_ms > 0
        && started_at_ms <= completed_at_ms)
        .then_some(NativeBranchCheckout {
            branch,
            detached,
            cwd,
            started_at_ms,
            completed_at_ms,
        })
}

fn codex_git_checkout<'a>(
    command: &'a str,
    native_cwd: &'a str,
) -> Option<(&'a str, std::borrow::Cow<'a, str>, bool)> {
    if !cfg!(windows) {
        return direct_git_checkout(command, native_cwd);
    }

    // A PowerShell tool can fetch before switching and inspect the result
    // afterward. Recognize a literal top-level command only, with a prefix
    // that cannot change its cwd. Stop at any unrecognized statement instead
    // of searching arbitrary shell text for a Git-looking substring.
    for statement in command.split(';').map(str::trim) {
        if let Some(checkout) = direct_git_checkout(statement, native_cwd) {
            return Some(checkout);
        }
        if statement != "if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }"
            && !literal_checkout_words(statement).is_some_and(|words| {
                matches!(words.as_slice(), ["git" | "git.exe", "fetch", remote, reference]
                    if !remote.starts_with('-') && !reference.starts_with('-'))
            })
        {
            return None;
        }
    }
    None
}

/// Read only a direct Git invocation, with an optional literal directory
/// selected by a leading cd or Git's global -C. Never evaluate shell input.
fn direct_git_checkout<'a>(
    command: &'a str,
    native_cwd: &'a str,
) -> Option<(&'a str, std::borrow::Cow<'a, str>, bool)> {
    let words = literal_checkout_words(command)?;
    let mut cwd = std::borrow::Cow::Borrowed(native_cwd);
    let git = match words.as_slice() {
        ["cd", directory, "&&", git @ ..] => {
            cwd = checkout_directory(&cwd, directory)?.into();
            git
        }
        git => git,
    };
    let ["git" | "git.exe", args @ ..] = git else {
        return None;
    };
    let args = match args {
        ["-C", directory, args @ ..] => {
            cwd = checkout_directory(&cwd, directory)?.into();
            args
        }
        args => args,
    };
    let (branch, detached) = match args {
        ["switch" | "checkout", branch]
        | [
            "switch",
            "-c" | "-C" | "--create" | "--force-create" | "--",
            branch,
        ]
        | ["checkout", "-b" | "-B", branch]
        | ["branch", "-m" | "-M" | "--move" | "--force-move", branch] => (*branch, false),
        [
            "switch",
            "-c" | "-C" | "--create" | "--force-create",
            branch,
            start_point,
        ]
        | ["checkout", "-b" | "-B", branch, start_point]
            if !start_point.starts_with('-') =>
        {
            (*branch, false)
        }
        ["switch" | "checkout", "--detach", oid]
            if (7..=64).contains(&oid.len())
                && oid.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
        {
            (*oid, true)
        }
        _ => return None,
    };
    if !detached
        && (branch
            .chars()
            .any(|ch| !ch.is_alphanumeric() && !matches!(ch, '.' | '-' | '_' | '/'))
            || core::api::validate_integration_branch(branch).is_err())
    {
        return None;
    }
    Some((branch, cwd, detached))
}

fn literal_checkout_words(mut rest: &str) -> Option<Vec<&str>> {
    let mut words = Vec::new();
    loop {
        rest = rest.trim_start_matches([' ', '\t']);
        let Some(first) = rest.chars().next() else {
            return Some(words);
        };
        if words.len() == 9 {
            return None;
        }
        if let Some(after) = rest.strip_prefix("&&") {
            words.push("&&");
            rest = after;
            continue;
        }
        let quoted = matches!(first, '\'' | '"');
        let word;
        if quoted {
            let content = &rest[1..];
            let end = content.find(first)?;
            (word, rest) = (&content[..end], &content[end + 1..]);
            if (!rest.is_empty() && !rest.starts_with([' ', '\t']) && !rest.starts_with("&&"))
                || (first == '"' && (word.ends_with('\\') || word.contains("\\\\")))
            {
                return None;
            }
        } else {
            let end = rest.find([' ', '\t', '&']).unwrap_or(rest.len());
            (word, rest) = rest.split_at(end);
        }
        if word.is_empty()
            || word.chars().any(|ch| {
                !ch.is_alphanumeric()
                    && !matches!(ch, '.' | '-' | '_' | '/' | ':')
                    && !(quoted && matches!(ch, ' ' | '\\'))
            })
        {
            return None;
        }
        words.push(word);
    }
}

fn checkout_directory(base: &str, directory: &str) -> Option<String> {
    use std::path::{Component, Path, PathBuf};

    let directory = Path::new(directory);
    if directory == Path::new("&&")
        || directory
            .components()
            .any(|part| part == Component::ParentDir)
        || (!directory.is_absolute()
            && (directory.has_root()
                || matches!(directory.components().next(), Some(Component::Prefix(_)))))
    {
        return None;
    }
    let path = Path::new(base).join(directory);
    if !path.is_absolute() {
        return None;
    }
    path.components()
        .collect::<PathBuf>()
        .into_os_string()
        .into_string()
        .ok()
}
