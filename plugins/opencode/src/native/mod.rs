pub(crate) mod login;
pub(crate) mod models;
pub(crate) mod server;
pub(crate) mod usage;

#[expect(
    clippy::disallowed_types,
    reason = "This configures the native child for its selected OpenCode store."
)]
fn apply_store_roots(
    command: &mut tokio::process::Command,
    config_home: Option<&std::path::Path>,
    data_home: Option<&std::path::Path>,
    database: Option<&std::path::Path>,
) {
    let settings = crate::settings::load_or_defaults();
    if let Some(config_home) = config_home {
        command.env(&settings.env.xdg_config_home, config_home);
    }
    if let Some(data_home) = data_home {
        command
            .env_remove(&settings.env.database)
            .env(&settings.env.xdg_data_home, data_home);
    }
    if let Some(database) = database {
        command.env(&settings.env.database, database).env(
            &settings.env.xdg_state_home,
            database.with_extension(&settings.files.store_state_extension),
        );
    }
}

/// Use the same isolated config discovery for ACP and both model readers.
#[expect(
    clippy::disallowed_types,
    reason = "This shared environment helper configures an OpenCode native child command."
)]
pub(crate) fn apply_environment(
    command: &mut tokio::process::Command,
    environment: &[(std::ffi::OsString, std::ffi::OsString)],
    local_provider: bool,
) {
    if local_provider {
        let settings = crate::settings::load_or_defaults();
        let overrides: Vec<&str> = settings
            .env
            .local_provider_overrides
            .iter()
            .map(String::as_str)
            .collect();
        command
            .env_clear()
            .envs(environment.iter().filter_map(|(name, value)| {
                let is_override = overrides.iter().any(|key| name.eq_ignore_ascii_case(key));
                (!is_override).then_some((name, value))
            }));
        command.env(
            &settings.env.project_disable,
            &settings.env.project_disable_value,
        );
    } else {
        command.envs(environment.iter().map(|(name, value)| (name, value)));
    }
}
