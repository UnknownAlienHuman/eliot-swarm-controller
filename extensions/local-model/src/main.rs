//! Owner foreground extension for one configured Basalt endpoint.
mod endpoint;
mod instance;
mod profile;

use clap::{Parser, Subcommand};
use serde::Deserialize;
use serde_json::Value;
use std::{env, fs, path::PathBuf, process::ExitCode, time::Duration};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    Status {
        #[arg(long)]
        json: bool,
    },
    Doctor {
        #[arg(long)]
        json: bool,
        #[arg(long, default_value_t = 60)]
        lines: usize,
    },
    Up {
        #[arg(long)]
        no_wait: bool,
    },
    Down,
    Restart,
    Check,
    Harness {
        target: String,
        #[arg(long)]
        apply: bool,
    },
}

#[derive(Deserialize)]
struct Config {
    exe: PathBuf,
    config: PathBuf,
    log_dir: PathBuf,
    swarm_data_dir: Option<PathBuf>,
    #[serde(default)]
    efforts: Vec<String>,
    #[serde(default = "backend")]
    backend: String,
    #[serde(default = "profile_name")]
    swarm_profile: String,
    #[serde(default = "limit")]
    output_limit: u64,
    #[serde(default = "timeout")]
    load_timeout_s: u64,
}
fn backend() -> String {
    "basalt".into()
}
fn profile_name() -> String {
    "opencode-basalt".into()
}
fn limit() -> u64 {
    32768
}
fn timeout() -> u64 {
    300
}

struct Server {
    cfg: Config,
    address: std::net::SocketAddr,
    url: String,
    alias: String,
    context: u64,
    client: reqwest::Client,
}

impl Server {
    fn read(path: PathBuf) -> Result<Self> {
        let mut cfg: Config = serde_json::from_slice(&fs::read(path)?)?;
        cfg.config = cfg.config.canonicalize()?;
        let settings: Value = serde_json::from_slice(&fs::read(&cfg.config)?)?;
        let server = &settings["server"];
        let model = &settings["models"][0];
        let host = server
            .get("host")
            .map_or(Some("127.0.0.1"), Value::as_str)
            .ok_or("invalid host")?;
        let ip = match host {
            "localhost" => std::net::IpAddr::from([127, 0, 0, 1]),
            _ => host.parse()?,
        };
        let port = server
            .get("port")
            .map_or(Some(8080), Value::as_u64)
            .ok_or("invalid port")?;
        let address = std::net::SocketAddr::new(ip, port.try_into()?);
        if port == 0 || !ip.is_loopback() {
            return Err("expected a loopback Basalt address and nonzero port".into());
        }
        Ok(Self {
            cfg,
            address,
            url: format!("http://{address}"),
            alias: model["alias"].as_str().unwrap_or_default().to_owned(),
            context: model["max-context"]
                .as_u64()
                .or_else(|| settings["engine"]["max-context"].as_u64())
                .unwrap_or_default(),
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(3))
                .build()?,
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            eprintln!("swarm-local: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<u8> {
    #[cfg(target_os = "linux")]
    instance::linux_exec()?;
    let args = Args::parse();
    let path = args
        .config
        .or_else(|| env::var_os("SWARM_LOCAL_MODEL_CONFIG").map(PathBuf::from))
        .unwrap_or(env::current_exe()?.with_file_name("local-model.json"));
    let server = Server::read(path)?;
    match args.command {
        Action::Status { json } => return server.report(json, None).await,
        Action::Doctor { json, lines } => return server.report(json, Some(lines)).await,
        Action::Check => server.check().await?,
        Action::Harness { target, apply } => server.harness(&target, apply).await?,
        action => return server.control(action).await,
    }
    Ok(0)
}
