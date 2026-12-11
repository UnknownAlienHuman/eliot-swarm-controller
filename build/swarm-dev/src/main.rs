mod automata;
mod codemap;
mod ratchet;
mod source;
mod store;
mod target_docs;
mod workspace;

use clap::{Parser, Subcommand};
use std::ffi::OsString;
use std::process::ExitCode;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Mode,
}

#[derive(Subcommand)]
enum Mode {
    /// Run the complete architecture ratchet.
    Ratchet,
    /// Check the code map or report a selected stage.
    Codemap {
        #[arg(long, conflicts_with = "open_stage", value_parser = clap::value_parser!(u8).range(0..=12))]
        stage: Option<u8>,
        #[arg(long, value_parser = clap::value_parser!(u8).range(0..=12))]
        open_stage: Option<u8>,
    },
    /// Check documented state machines and optionally compare the compiled reducer.
    Automata {
        path: std::path::PathBuf,
        #[arg(long)]
        reducer: bool,
    },
    /// Check target architecture documents for current source coupling.
    TargetDocs,
    /// Mint a local Task ULID (does not create a Task).
    TaskId,
    /// Validate current Store SQL ownership against a historical commit.
    StoreOwners {
        #[arg(long)]
        base: String,
    },
    /// Check Cargo workspace dependency boundaries.
    Deps,
    /// Report textual cycles among top-level Rust modules.
    Scc {
        source: String,
        #[arg(default_value_t = usize::MAX)]
        limit: usize,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        revision: Option<String>,
    },
    /// Format and lint changed Cargo packages, optionally compiling and linking them.
    ProjectCheck {
        /// Base commit (defaults to ELIOT_TASK_BASE).
        base: Option<OsString>,
        /// Build all targets of each changed package before linting it.
        #[arg(long)]
        build: bool,
    },
}

fn run() -> Result<()> {
    match Args::parse().command {
        Mode::Ratchet => ratchet::run(),
        Mode::Codemap { stage, open_stage } => codemap::report(match (stage, open_stage) {
            (Some(n), _) => codemap::Mode::Stage(n),
            (_, Some(n)) => codemap::Mode::OpenStage(n),
            _ => codemap::Mode::Default,
        }),
        Mode::Automata { path, reducer } => automata::report(&path, reducer),
        Mode::TargetDocs => target_docs::report(),
        Mode::TaskId => {
            println!("{}", ulid::Ulid::generate());
            Ok(())
        }
        Mode::StoreOwners { base } => store::report(&base),
        Mode::Deps => workspace::dependencies(),
        Mode::Scc {
            source,
            limit,
            json,
            revision,
        } => source::report(&source, limit, json, revision.as_deref()),
        Mode::ProjectCheck { base, build } => workspace::project_check(base, build),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("swarm-dev: {error}");
            ExitCode::FAILURE
        }
    }
}
