//! The Antigravity hook-discovery root: `.agents/hooks.json` and the bundled
//! Swarm skill, staged per generation beside the private instance directory.

use eliot_core::{Error, ErrorCode, Result};
use eliot_plugin::{
    acp::{hooks, vendor::OwnedNativeConfig},
    skill,
};
use std::{
    fs,
    path::{Path, PathBuf},
};

pub(crate) struct OwnedHookConfig {
    pub(crate) path: PathBuf,
    pub(crate) root: PathBuf,
    pub(crate) remove_agents_dir: bool,
    pub(crate) remove_root: bool,
    /// Created skill files, removed first on cleanup.
    pub(crate) skill_files: Vec<PathBuf>,
    /// Created skill directories, innermost first.
    pub(crate) skill_dirs: Vec<PathBuf>,
}

/// Removes the staged root on drop unless released while the native process
/// may still read it.
pub(crate) struct HookConfigGuard(pub(crate) Option<OwnedHookConfig>);

impl Drop for HookConfigGuard {
    fn drop(&mut self) {
        if let Some(config) = &self.0 {
            remove_hook_config(config);
        }
    }
}

impl OwnedNativeConfig for HookConfigGuard {
    fn release(mut self: Box<Self>, process_exit_observed: bool) {
        if !process_exit_observed {
            self.0.take();
        }
    }

    fn root(&self) -> Option<&Path> {
        self.0.as_ref().map(|config| config.root.as_path())
    }
}

/// Stage the hook-discovery root with the current Eliot executable as helper.
pub(crate) fn stage(
    instance_dir: &Path,
    workspace: &Path,
    data_dir: &Path,
) -> Result<Box<dyn OwnedNativeConfig>> {
    let helper = hooks::hook_helper_path()?;
    Ok(Box::new(stage_hook_config(
        instance_dir,
        workspace,
        &helper,
        data_dir,
    )?))
}

/// Stage the dedicated hook-discovery root for one generation: a sibling of
/// the private instance directory holding nothing but `.agents/hooks.json`
/// (no tokens, logs, state, or sockets). The native CLI discovers hooks
/// through `--add-dir`, so this root — never the instance directory — is
/// the only `--add-dir` value. Both fresh starts and resumed sessions stage
/// a new root on this same path; hook delivery itself is unchanged.
///
/// The stored root is a plain absolute path: on Windows, canonicalization
/// adds the verbatim `\\?\` prefix, which the native CLI turns into an
/// invalid `file://` URL escape and rejects, silently dropping the whole
/// discovery root (and its hooks). Stripping the prefix names the identical
/// directory, so staging, containment and cleanup are unaffected.
pub(crate) fn stage_hook_config(
    instance_dir: &Path,
    workspace: &Path,
    helper: &Path,
    data_dir: &Path,
) -> Result<HookConfigGuard> {
    let command = hook_command(helper)?;
    let private_root = fs::canonicalize(instance_dir).map_err(|_| {
        Error::new(
            ErrorCode::Invalid,
            "Antigravity private instance directory is unavailable",
        )
    })?;
    let workspace = fs::canonicalize(workspace).map_err(|_| {
        Error::new(
            ErrorCode::ProfileError,
            "Antigravity workspace is unavailable",
        )
    })?;
    if private_root.starts_with(&workspace) || workspace.starts_with(&private_root) {
        return Err(Error::new(
            ErrorCode::Invalid,
            "Antigravity private instance directory overlaps its workspace",
        ));
    }
    let parent = private_root.parent().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Antigravity private instance directory has no parent",
        )
    })?;
    let basename = private_root.file_name().ok_or_else(|| {
        Error::new(
            ErrorCode::Invalid,
            "Antigravity private instance directory has no name",
        )
    })?;
    let mut root_name = basename.to_owned();
    root_name.push("-hooks");
    let root = parent.join(root_name);
    // Fail closed on a pre-existing directory: never reuse or merge into an
    // unowned root.
    if fs::create_dir(&root).is_err() {
        return Err(Error::new(
            ErrorCode::IoError,
            "Could not create the owned Antigravity hook discovery directory",
        ));
    }
    let root = match fs::canonicalize(&root) {
        Ok(path) if path.is_dir() && path.starts_with(parent) => path,
        _ => {
            let _ = fs::remove_dir(&root);
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity hook discovery directory is not contained by its parent",
            ));
        }
    };
    if root.starts_with(&workspace) || workspace.starts_with(&root) {
        let _ = fs::remove_dir(&root);
        return Err(Error::new(
            ErrorCode::Invalid,
            "Antigravity hook discovery directory overlaps its workspace",
        ));
    }

    let agents_dir = root.join(".agents");
    let remove_agents_dir = match fs::create_dir(&agents_dir) {
        Ok(()) => true,
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => false,
        Err(_) => {
            let _ = fs::remove_dir(&root);
            return Err(Error::new(
                ErrorCode::IoError,
                "Could not create the private Antigravity hooks directory",
            ));
        }
    };
    let agents_dir = match fs::canonicalize(&agents_dir) {
        Ok(path) if path.is_dir() && path.starts_with(&root) => path,
        _ => {
            if remove_agents_dir {
                let _ = fs::remove_dir(&agents_dir);
            }
            let _ = fs::remove_dir(&root);
            return Err(Error::new(
                ErrorCode::Invalid,
                "Antigravity hooks directory is not contained by its hook discovery root",
            ));
        }
    };

    let config = hooks::hooks_json(hooks::DEFAULT_HOOK_NAME, &command);
    let mut bytes = match serde_json::to_vec(&config) {
        Ok(bytes) => bytes,
        Err(_) => {
            if remove_agents_dir {
                let _ = fs::remove_dir(&agents_dir);
            }
            let _ = fs::remove_dir(&root);
            return Err(Error::new(
                ErrorCode::Internal,
                "Could not encode Antigravity hook config",
            ));
        }
    };
    bytes.push(b'\n');
    let path = agents_dir.join("hooks.json");
    if let Err(error) = eliot_plugin::install::write_new_file(
        &path,
        &bytes,
        || {
            Error::new(
                ErrorCode::IoError,
                "Could not create the owned Antigravity hook config",
            )
        },
        || {
            Error::new(
                ErrorCode::IoError,
                "Could not write the owned Antigravity hook config",
            )
        },
    ) {
        if remove_agents_dir {
            let _ = fs::remove_dir(&agents_dir);
        }
        let _ = fs::remove_dir(&root);
        return Err(error);
    }
    // The bundled coordination skill rides the same discovery root:
    // `.agents/skills/eliot-swarm/` beside `hooks.json`, both
    // daemon-authored static files, never instance state. A CLI that
    // discovers skills from its `--add-dir` roots loads it natively; the
    // checkout and the global skill locations stay untouched. A missing
    // canonical copy fails the start rather than starting an Agent that
    // believes it has no skill.
    let skill_source = skill::skill_dir(data_dir);
    let skills_dir = agents_dir.join("skills");
    let skill_dir = skills_dir.join(skill::SKILL_NAME);
    let mut skill_dirs = Vec::new();
    let mut skill_files = Vec::new();
    let skill_result = (|| {
        for dir in [&skills_dir, &skill_dir] {
            if fs::create_dir(dir).is_err() {
                return Err(Error::new(
                    ErrorCode::IoError,
                    "Could not create the owned Antigravity skill directory",
                ));
            }
            skill_dirs.push(dir.clone());
        }
        skill_dirs.reverse();
        for file in [skill::SKILL_FILE, skill::SKILL_REFERENCE_FILE] {
            let text = skill::read_skill_file(&skill_source.join(file)).map_err(|_| {
                Error::new(
                    ErrorCode::SkillUnavailable,
                    "Antigravity skill source is unavailable; the daemon did not materialize it",
                )
            })?;
            let target = skill_dir.join(file);
            eliot_plugin::install::write_new_file(
                &target,
                text.as_bytes(),
                || {
                    Error::new(
                        ErrorCode::IoError,
                        "Could not create the owned Antigravity skill file",
                    )
                },
                || {
                    Error::new(
                        ErrorCode::IoError,
                        "Could not write the owned Antigravity skill file",
                    )
                },
            )?;
            skill_files.push(target);
        }
        Ok(())
    })();
    if let Err(error) = skill_result {
        for file in &skill_files {
            let _ = fs::remove_file(file);
        }
        for dir in &skill_dirs {
            let _ = fs::remove_dir(dir);
        }
        let _ = fs::remove_file(&path);
        if remove_agents_dir {
            let _ = fs::remove_dir(&agents_dir);
        }
        let _ = fs::remove_dir(&root);
        return Err(error);
    }
    // The filesystem work above ran on the canonical (possibly verbatim)
    // paths naming these same files; store the plain spelling so `--add-dir`
    // and diagnostics carry a path the native CLI can load. Deriving both
    // from the stripped root keeps the guard consistent by construction.
    let root = without_verbatim_prefix(&root);
    let agents_dir = root.join(".agents");
    let path = agents_dir.join("hooks.json");
    let skills_dir = agents_dir.join("skills");
    let skill_dir = skills_dir.join(skill::SKILL_NAME);
    let skill_files = [skill::SKILL_FILE, skill::SKILL_REFERENCE_FILE]
        .into_iter()
        .map(|file| skill_dir.join(file))
        .collect();
    Ok(HookConfigGuard(Some(OwnedHookConfig {
        path,
        root,
        remove_agents_dir,
        remove_root: true,
        skill_files,
        skill_dirs: vec![skill_dir, skills_dir],
    })))
}

/// Strip the Windows verbatim path prefix (`\\?\`, including the long-UNC
/// `\\?\UNC\` form) so a canonicalized directory can be handed to native
/// tooling that builds `file://` URLs from its roots: AGY 1.5.3 rejects the
/// escaped `?` and drops the whole root, with its hooks, without firing.
/// The stripped path names the identical directory on Windows; elsewhere,
/// and for non-UTF-8 paths, this is the identity.
pub(crate) fn without_verbatim_prefix(path: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        let Some(text) = path.as_os_str().to_str() else {
            return path.to_owned();
        };
        if let Some(unc) = text.strip_prefix(r"\\?\UNC\") {
            return PathBuf::from(format!(r"\\{unc}"));
        }
        if let Some(plain) = text.strip_prefix(r"\\?\") {
            return PathBuf::from(plain);
        }
        path.to_owned()
    }
    #[cfg(not(windows))]
    {
        path.to_owned()
    }
}

fn hook_command(helper: &Path) -> Result<String> {
    let executable = helper
        .to_str()
        .ok_or_else(|| Error::new(ErrorCode::Invalid, "Eliot hook helper path is not UTF-8"))?;
    // The pinned AGY Windows log shows literal `\"...\"` tokens are not
    // recognized by its command executor. Emit an unquoted bare path only
    // when it has no whitespace or shell metacharacters; other paths stay
    // explicitly unsupported until the vendor's quoting rules are proven.
    let unsafe_token = executable.chars().any(|character| {
        character.is_whitespace()
            || if cfg!(windows) {
                matches!(
                    character,
                    '&' | '|' | '<' | '>' | '^' | '%' | '!' | '(' | ')' | '"'
                )
            } else {
                matches!(
                    character,
                    '&' | '|'
                        | '<'
                        | '>'
                        | ';'
                        | '$'
                        | '`'
                        | '\''
                        | '"'
                        | '*'
                        | '?'
                        | '['
                        | ']'
                        | '#'
                        | '('
                        | ')'
                )
            }
    });
    if unsafe_token {
        return Err(Error::new(
            ErrorCode::Unsupported,
            "Antigravity hook executable path contains unqualified command characters",
        ));
    }
    Ok(format!("{executable} plugin antigravity-hook"))
}

fn remove_hook_config(config: &OwnedHookConfig) {
    for file in &config.skill_files {
        let _ = fs::remove_file(file);
    }
    // `remove_dir` only removes an empty directory, so unexpected content
    // is left in place rather than deleted.
    for dir in &config.skill_dirs {
        let _ = fs::remove_dir(dir);
    }
    let _ = fs::remove_file(&config.path);
    if config.remove_agents_dir
        && let Some(parent) = config.path.parent()
    {
        let _ = fs::remove_dir(parent);
    }
    // `remove_dir` only removes an empty directory, so an unexpected
    // non-empty root is left in place rather than deleted.
    if config.remove_root {
        let _ = fs::remove_dir(&config.root);
    }
}
