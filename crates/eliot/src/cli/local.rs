//! `swarm local models|load|unload|stop`: one `local.run` call; the
//! answer is the local-model program's own JSON.

use super::{
    args::{LocalArgs, LocalCommand},
    support::Failure,
};
use eliot_core::api::{LocalAction, LocalRequest, LocalResponse};
use std::path::Path;

pub(super) async fn run(args: LocalArgs, data_dir: &Path, json: bool) -> Result<u8, Failure> {
    let (action, model) = match args.command {
        LocalCommand::Models => (LocalAction::Models, None),
        LocalCommand::Load { model } => (LocalAction::Load, Some(model)),
        LocalCommand::Unload { model } => (LocalAction::Unload, Some(model)),
        LocalCommand::Stop => (LocalAction::Stop, None),
    };
    let request = LocalRequest { action, model };
    let response: LocalResponse = crate::cli::support::call_typed(data_dir, "local.run", &request)
        .await
        .map_err(Failure::for_read)?;
    if json {
        super::support::print_value(&response.result, true);
    } else if let Some(models) = response.result["models"].as_array() {
        for model in models {
            outln!(
                "{} · {} · {}",
                model["id"].as_str().unwrap_or_default(),
                model["state"].as_str().unwrap_or_default(),
                model["file"].as_str().unwrap_or_default()
            );
        }
    } else {
        outln!("{}", response.result["state"].as_str().unwrap_or_default());
    }
    Ok(0)
}
