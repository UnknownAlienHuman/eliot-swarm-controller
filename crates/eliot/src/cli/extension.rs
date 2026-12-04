//! Foreground process launch from a revision authorized by the local daemon.

use super::{args::ExtensionCommand, support::Failure};
use std::path::Path;
#[cfg(any(target_os = "linux", windows))]
use std::{env, ffi::OsString, fs, io};

#[cfg(any(target_os = "linux", windows))]
pub(crate) fn run(command: ExtensionCommand, data_dir: Option<&Path>) -> Result<i32, Failure> {
    if eliot_client::inherited_non_owner_context() {
        return Err(Failure::new(3, "extension launch requires the local owner"));
    }
    let ExtensionCommand::Run { name, args } = command;
    let data_dir = eliot_client::resolve_data_dir(data_dir).map_err(Failure::for_read)?;
    let profile = {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| Failure::new(1, error.to_string()))?;
        runtime
            .block_on(eliot_client::extension_launch_profile(&data_dir, name))
            .map_err(Failure::for_read)?
    };

    let executable = Path::new(&profile.executable);
    #[cfg(windows)]
    {
        reject_batch(executable)?;
        reject_batch(&fs::canonicalize(executable).map_err(process_error)?)?;
    }
    if !fs::metadata(executable).map_err(process_error)?.is_file() {
        return Err(Failure::new(
            1,
            "extension executable is not a regular file",
        ));
    }

    let arguments = profile.args.into_iter().map(OsString::from).chain(args);
    let environment = profile
        .pass_env
        .into_iter()
        .filter_map(|name| env::var_os(&name).map(|value| (name, value)));
    let cwd = profile.cwd.as_deref().map(Path::new);

    #[cfg(target_os = "linux")]
    {
        use std::{os::unix::process::CommandExt, process::Stdio};
        #[expect(
            clippy::disallowed_methods,
            clippy::disallowed_types,
            reason = "This is the explicit Owner foreground process launcher."
        )]
        let mut child = std::process::Command::new(executable);
        child
            .args(arguments)
            .env_clear()
            .envs(environment)
            .stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        if let Some(cwd) = cwd {
            child.current_dir(cwd);
        }
        Err(process_error(child.exec()))
    }
    #[cfg(windows)]
    {
        let system_root = env::var_os("SystemRoot")
            .filter(|root| Path::new(root).is_absolute())
            .ok_or_else(|| Failure::new(1, "Windows SystemRoot is unavailable"))?;
        let environment = environment
            .chain([(String::from("SystemRoot"), system_root)])
            .collect();
        // A registered console handler keeps the parent waiting. The child
        // receives its own console event from Windows in the same group.
        let _ctrl_c = tokio::signal::windows::ctrl_c().map_err(process_error)?;
        eliot_client::platform::windows::run_foreground_executable(
            executable,
            &arguments.collect::<Vec<_>>(),
            cwd,
            environment,
        )
        .map_err(Failure::for_read)
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
pub(crate) fn run(command: ExtensionCommand, _: Option<&Path>) -> Result<i32, Failure> {
    let ExtensionCommand::Run { name: _, args: _ } = command;
    Err(Failure::new(
        3,
        "extension launch is unsupported on this platform",
    ))
}

#[cfg(any(target_os = "linux", windows))]
fn process_error(error: io::Error) -> Failure {
    Failure::new(1, format!("extension process: {error}"))
}

#[cfg(windows)]
fn reject_batch(executable: &Path) -> Result<(), Failure> {
    let batch = executable
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| {
            let extension = extension.trim_end_matches(['.', ' ']);
            extension.eq_ignore_ascii_case("cmd") || extension.eq_ignore_ascii_case("bat")
        });
    if batch {
        return Err(Failure::new(
            3,
            "Windows batch files are unsupported for extensions",
        ));
    }
    Ok(())
}
