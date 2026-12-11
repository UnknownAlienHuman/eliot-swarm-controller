mod source;
mod store;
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
