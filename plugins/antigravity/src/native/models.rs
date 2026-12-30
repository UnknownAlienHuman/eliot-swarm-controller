//! Read-only Antigravity model catalogue from the frozen native child.
//!
//! The plugin runs its frozen snapshot `cmd` with the exact argv `models`
//! (observed `agy models`, agy 1.5.9): no session, no turn and no inference.
//! The bounded child mechanics (exact argv, stdin null, piped stdout with an
//! output cap, stderr discarded, kill-and-reap under a deadline, static
//! error strings) live in `eliot_plugin::native_cli::run_bounded_utf8`.
//! The child environment overlays the mapped launch variables onto the
//! inherited plugin environment, the same construction as the launch path
//! (see `crate::profile::reader_environment`).

use eliot_core::ErrorCode;
use std::ffi::{OsStr, OsString};

use eliot_core::api::{HarnessModelEntry, harness::native_model_display_name};
use eliot_core::{Error, Result};
use eliot_plugin::native_cli::{BoundedReadLabels, run_bounded_utf8, valid_model_id};
#[expect(
    clippy::disallowed_types,
    reason = "Antigravity model discovery uses an owned native CLI command."
)]
use tokio::process::Command;
use tokio::time::Instant;

/// Run the frozen native exe with exact argv `models` and return its entries
/// in wire order. Bounded by `deadline` and the settings output cap;
/// stderr is discarded like every other helper, so failures are static typed
/// strings naming the `models` surface, never native text.
pub(crate) async fn run_models(
    program: &OsStr,
    environment: &[(OsString, OsString)],
    deadline: Instant,
) -> Result<Vec<HarnessModelEntry>> {
    let settings = crate::settings::load()?;
    #[expect(
        clippy::disallowed_methods,
        reason = "This statement constructs a process owned by this module."
    )]
    #[expect(
        clippy::disallowed_types,
        reason = "This command queries Antigravity's native model catalogue."
    )]
    let mut command = Command::new(program);
    command
        .args(&settings.models.args)
        .envs(environment.iter().map(|(name, value)| (name, value)));
    let text = run_bounded_utf8(
        command,
        settings.models.max_bytes,
        deadline,
        &BoundedReadLabels {
            start: "Antigravity models could not start",
            deadline: "Antigravity models did not finish before its deadline",
            unreadable: "Antigravity models metadata was unreadable",
            status: "Antigravity models did not return a catalogue",
        },
    )
    .await?;
    parse_models_output(&text)
}

/// Parse `agy models` stdout verbatim: one `<id>\t<display name>` line per
/// model. Blank lines and tab-free status lines are skipped. Malformed ids
/// fail the read and unusable display names are omitted.
pub(crate) fn parse_models_output(text: &str) -> Result<Vec<HarnessModelEntry>> {
    let max_models = crate::settings::load_or_defaults().models.max_models;
    let mut models = Vec::new();
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let Some((id, name)) = line.split_once('\t') else {
            continue;
        };
        if !valid_model_id(id) {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                "Antigravity models catalogue is malformed",
            ));
        }
        models.push(HarnessModelEntry {
            id: id.to_owned(),
            display_name: native_model_display_name(name).map(str::to_owned),
            default: false,
            efforts: None,
            default_effort: None,
            source: None,
        });
        if models.len() > max_models {
            return Err(Error::new(
                ErrorCode::SourceIntegrity,
                format!("Antigravity models catalogue exceeds {max_models} entries"),
            ));
        }
    }
    Ok(models)
}
