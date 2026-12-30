mod ratchet;
mod workspace;

use clap::{Parser, Subcommand};
use std::process::ExitCode;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Mode,
}

#[derive(Subcommand)]
enum Mode {
    /// Check Cargo workspace dependency boundaries.
    Ratchet,
}

fn run() -> Result<()> {
    match Args::parse().command {
        Mode::Ratchet => ratchet::run(),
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
