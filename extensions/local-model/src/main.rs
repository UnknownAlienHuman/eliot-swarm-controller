use clap::{Parser, Subcommand, ValueEnum};
use std::{
    env,
    path::{Path, PathBuf},
    process::ExitCode,
};
use swarm_local_model::{
    config::{Config, Result},
    endpoint::Health,
};

#[derive(Parser)]
#[command(about = "Owner-run local Basalt extension")]
struct Args {
    #[arg(long)]
    config: Option<PathBuf>,
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Status {
        #[arg(long)]
        json: bool,
    },
    Up {
        #[arg(long)]
        no_wait: bool,
    },
    Down,
    Restart,
    Doctor {
        #[arg(long)]
        json: bool,
        #[arg(long, default_value_t = 60)]
        lines: usize,
    },
    Harness {
        target: Target,
        #[arg(long)]
        apply: bool,
        #[arg(long, requires = "apply")]
        dry_run: bool,
    },
    Check,
}

#[derive(Clone, ValueEnum)]
enum Target {
    Opencode,
    Claude,
    QwenCode,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run(Args::parse()).await {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<u8> {
    let file = match args
        .config
        .or_else(|| env::var_os("SWARM_LOCAL_MODEL_CONFIG").map(PathBuf::from))
    {
        Some(file) => file,
        None => env::current_exe()?.with_file_name("local-model.json"),
    };
    let config = Config::load(&file)?;
    let root = args
        .data_dir
        .as_deref()
        .or(config.swarm_data_dir.as_deref());
    match args.command {
        Command::Status { json } => describe(&config, root, json, None).await,
        Command::Doctor { json, lines } => {
            describe(&config, root, json, Some(lines.min(200))).await
        }
        Command::Up { no_wait } => run_lifecycle(&config, root, Action::Up { no_wait }).await,
        Command::Down => run_lifecycle(&config, root, Action::Down).await,
        Command::Restart => run_lifecycle(&config, root, Action::Restart).await,
        Command::Harness {
            target,
            apply,
            dry_run,
        } => {
            let spec = config.profile()?;
            let result = match target {
                Target::Opencode if apply => serde_json::to_value(
                    spec.apply_opencode(&required_root(root)?, dry_run).await?,
                )?,
                Target::Opencode => spec.opencode()?,
                Target::Claude if !apply => spec.claude_env()?,
                Target::QwenCode if !apply => spec.qwen()?,
                Target::Claude | Target::QwenCode => {
                    return Err("--apply is supported only for OpenCode".into());
                }
            };
            println!("{}", serde_json::to_string_pretty(&result)?);
            Ok(0)
        }
        Command::Check => {
            let proof = config.endpoint.check(config.alias()?).await?;
            println!("Direct two-round local tool check passed: {}", proof.reply);
            if let Some(rate) = proof.decode_tokens_per_second {
                println!("decode tokens/s: {rate}");
            }
            Ok(0)
        }
    }
}

fn required_root(root: Option<&Path>) -> Result<PathBuf> {
    root.filter(|path| path.is_absolute())
        .map(Path::to_path_buf)
        .ok_or_else(|| "an explicit absolute --data-dir or swarm_data_dir is required".into())
}

fn health_label(health: &Health) -> (&'static str, u8) {
    match health {
        Health::Loaded(_) => ("model_loaded", 0),
        Health::Loading => ("model_loading", 5),
        Health::Unloaded => ("server_reachable_model_unloaded", 5),
        Health::Unreachable => ("connection_refused", 3),
        Health::Unknown => ("health_unconfirmed", 1),
        Health::OtherResponder => ("unrelated_http_response", 1),
    }
}

async fn describe(
    config: &Config,
    root: Option<&Path>,
    json: bool,
    lines: Option<usize>,
) -> Result<u8> {
    let health = config.endpoint.health().await;
    let (state, exit) = health_label(&health);
    let model = match &health {
        Health::Loaded(model) => model.as_deref(),
        _ => None,
    };
    let endpoint = config.endpoint.base();
    let status = if matches!(
        health,
        Health::Loaded(_) | Health::Loading | Health::Unloaded
    ) {
        config.endpoint.status().await.ok()
    } else {
        None
    };
    let log = lines.zip(root).and_then(|(lines, root)| {
        swarm_local_model::state::owned_log_tail(
            root,
            &config.extension_config,
            &config.log_dir,
            lines,
        )
        .ok()
        .flatten()
    });
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "endpoint": endpoint.as_str(), "state": state, "reported_model": model,
                "endpoint_status": status, "owned_log_tail": log,
            }))?
        );
    } else {
        println!("{state}: {endpoint}");
        if let Some(model) = model {
            println!("model: {model}");
        }
        if let Some(status) = status {
            println!("{}", serde_json::to_string_pretty(&status)?);
        }
        if let Some(log) = log {
            println!("{log}");
        }
    }
    Ok(exit)
}

enum Action {
    Up { no_wait: bool },
    Down,
    Restart,
}

#[cfg(windows)]
async fn run_lifecycle(config: &Config, root: Option<&Path>, action: Action) -> Result<u8> {
    use swarm_local_model::lifecycle::Lifecycle;
    let lifecycle = Lifecycle::lock(config, &required_root(root)?)?;
    let (start, no_wait) = match action {
        Action::Down => {
            lifecycle.down()?;
            println!("Confirmed stop of the owned instance; external listeners unchanged.");
            return Ok(0);
        }
        Action::Up { no_wait } => (lifecycle.up().await?, no_wait),
        Action::Restart => (lifecycle.restart().await?, false),
    };
    println!(
        "Owned process started: pid {}, birth {}, log {}",
        start.identity.pid,
        start.identity.birth,
        start.log.display()
    );
    if no_wait {
        return Ok(5);
    }
    let deadline = tokio::time::Instant::now() + config.load_timeout;
    loop {
        let health = match tokio::time::timeout_at(deadline, config.endpoint.health()).await {
            Ok(health) => health,
            Err(_) => return Ok(5),
        };
        if matches!(
            health,
            Health::Loaded(_) | Health::Unloaded | Health::OtherResponder
        ) {
            let (name, code) = health_label(&health);
            println!("Endpoint observation: {name}; HTTP is not process ownership.");
            return Ok(code);
        }
        tokio::time::sleep_until(
            deadline.min(tokio::time::Instant::now() + std::time::Duration::from_millis(500)),
        )
        .await;
    }
}

#[cfg(not(windows))]
async fn run_lifecycle(_config: &Config, _root: Option<&Path>, action: Action) -> Result<u8> {
    if let Action::Up { no_wait } = action {
        let _ = no_wait;
    }
    Err(
        "managed lifecycle is not supported on this platform; external servers are unchanged"
            .into(),
    )
}
