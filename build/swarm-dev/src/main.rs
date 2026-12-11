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
